package loadbalancer_test

import (
	"context"
	"net"
	"net/url"
	"testing"

	"github.com/mrshabel/beckdb/loadbalancer"
	beckpb "github.com/mrshabel/beckdb/proto"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/attributes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/resolver"
	"google.golang.org/grpc/serviceconfig"
)

func TestResolver(t *testing.T) {
	// setup grpc server on random port
	l, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	server := grpc.NewServer()
	beckpb.RegisterBeckDBServer(server, &mockServers{})
	go server.Serve(l)
	t.Cleanup(server.Stop)

	conn := &mockClientConn{}
	target := resolver.Target{
		URL: url.URL{
			Scheme: loadbalancer.Name,
			Host:   "",
			Path:   "/" + l.Addr().String(),
		},
	}
	builder := resolver.Get(loadbalancer.Name)
	require.NotNil(t, builder)
	res, err := builder.Build(
		target,
		conn,
		resolver.BuildOptions{
			DialCreds: insecure.NewCredentials(),
		},
	)
	require.NoError(t, err)
	r := res.(*loadbalancer.Resolver)
	t.Cleanup(r.Close)

	// verify that resolver updated client connection with servers
	expectedState := resolver.State{
		Addresses: []resolver.Address{
			{Addr: "localhost:7001", Attributes: attributes.New("is_leader", true)},
			{Addr: "localhost:7002", Attributes: attributes.New("is_leader", false)},
		},
	}
	require.Equal(t, expectedState, conn.state)

	// reset client state and resolve again
	conn.state.Addresses = nil
	r.ResolveNow(resolver.ResolveNowOptions{})
	require.Equal(t, expectedState, conn.state)
}

// TestResolverConcurrentClients ensures Build returns an independent resolver per call
func TestResolverConcurrentClients(t *testing.T) {
	// two independent clusters so each resolver's state is distinguishable
	l1, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	s1 := grpc.NewServer()
	beckpb.RegisterBeckDBServer(s1, &mockServers{servers: []*beckpb.Server{
		{Id: "a0", RpcAddr: "localhost:8001", IsLeader: true},
	}})
	go s1.Serve(l1)
	t.Cleanup(s1.Stop)

	l2, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	s2 := grpc.NewServer()
	beckpb.RegisterBeckDBServer(s2, &mockServers{servers: []*beckpb.Server{
		{Id: "b0", RpcAddr: "localhost:9001", IsLeader: true},
		{Id: "b1", RpcAddr: "localhost:9002", IsLeader: false},
	}})
	go s2.Serve(l2)
	t.Cleanup(s2.Stop)

	builder := resolver.Get(loadbalancer.Name)
	require.NotNil(t, builder)

	conn1 := &mockClientConn{}
	res1, err := builder.Build(
		resolver.Target{URL: url.URL{Scheme: loadbalancer.Name, Path: "/" + l1.Addr().String()}},
		conn1,
		resolver.BuildOptions{DialCreds: insecure.NewCredentials()},
	)
	require.NoError(t, err)
	r1 := res1.(*loadbalancer.Resolver)
	t.Cleanup(r1.Close)

	conn2 := &mockClientConn{}
	res2, err := builder.Build(
		resolver.Target{URL: url.URL{Scheme: loadbalancer.Name, Path: "/" + l2.Addr().String()}},
		conn2,
		resolver.BuildOptions{DialCreds: insecure.NewCredentials()},
	)
	require.NoError(t, err)
	r2 := res2.(*loadbalancer.Resolver)
	t.Cleanup(r2.Close)

	require.NotSame(t, r1, r2, "Build must return a distinct resolver instance per client connection")

	expectedState1 := resolver.State{
		Addresses: []resolver.Address{
			{Addr: "localhost:8001", Attributes: attributes.New("is_leader", true)},
		},
	}
	expectedState2 := resolver.State{
		Addresses: []resolver.Address{
			{Addr: "localhost:9001", Attributes: attributes.New("is_leader", true)},
			{Addr: "localhost:9002", Attributes: attributes.New("is_leader", false)},
		},
	}
	require.Equal(t, expectedState1, conn1.state)
	require.Equal(t, expectedState2, conn2.state)

	// re-resolving one client must not touch the other's state
	conn2.state.Addresses = nil
	r1.ResolveNow(resolver.ResolveNowOptions{})
	require.Equal(t, expectedState1, conn1.state)
	require.Nil(t, conn2.state.Addresses)
}

// mock server that returns server list to resolver
type mockServers struct {
	beckpb.UnimplementedBeckDBServer
	servers []*beckpb.Server
}

func (s *mockServers) GetServers(_ context.Context, _ *beckpb.GetServersRequest) (*beckpb.GetServersResponse, error) {
	if s.servers != nil {
		return &beckpb.GetServersResponse{Servers: s.servers}, nil
	}
	return &beckpb.GetServersResponse{
		Servers: []*beckpb.Server{
			{Id: "node0", RpcAddr: "localhost:7001", IsLeader: true},
			{Id: "node1", RpcAddr: "localhost:7002", IsLeader: false},
		},
	}, nil
}

type mockClientConn struct {
	resolver.ClientConn
	state resolver.State
}

func (c *mockClientConn) UpdateState(state resolver.State) error {
	c.state = state
	return nil
}

func (c *mockClientConn) ReportError(_ error) {}

func (c *mockClientConn) NewAddress(addrs []resolver.Address) {
	c.state.Addresses = addrs
}

func (c *mockClientConn) NewServiceConfig(_ string) {}

func (c *mockClientConn) ParseServiceConfig(_ string) *serviceconfig.ParseResult {
	return nil
}
