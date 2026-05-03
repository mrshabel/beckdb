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

	// setup resolver with client connection
	conn := &mockClientConn{}
	r := loadbalancer.NewResolver()
	target := resolver.Target{
		URL: url.URL{
			Scheme: loadbalancer.Name,
			Host:   "",
			Path:   "/" + l.Addr().String(),
		},
	}
	_, err = r.Build(
		target,
		conn,
		resolver.BuildOptions{
			DialCreds: insecure.NewCredentials(),
		},
	)
	require.NoError(t, err)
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

// mock server that returns server list to resolver
type mockServers struct {
	beckpb.UnimplementedBeckDBServer
}

func (s *mockServers) GetServers(_ context.Context, _ *beckpb.GetServersRequest) (*beckpb.GetServersResponse, error) {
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
