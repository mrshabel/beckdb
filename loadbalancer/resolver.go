package loadbalancer

import (
	"context"
	"fmt"
	"log/slog"
	"sync"
	"time"

	beckpb "github.com/mrshabel/beckdb/proto"
	"google.golang.org/grpc"
	"google.golang.org/grpc/attributes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/resolver"
	"google.golang.org/grpc/serviceconfig"
)

const (
	// url scheme for cluster address
	Name          = "beckdb"
	leaderAttrKey = "is_leader"
	// syncInterval controls how often the resolver re-fetches cluster state due to cluster leadership changes
	syncInterval = 2 * time.Second
)

type Resolver struct {
	// user's connection to be updated with server data
	clientConn resolver.ClientConn
	// resolver's connection to retrieve cluster metadata
	resolverConn  *grpc.ClientConn
	serviceConfig *serviceconfig.ParseResult
	// last resolved address for fallback when target client is unavailable
	endpoints []string
	// initial grpc connection credentials
	dialOpts []grpc.DialOption

	mu     sync.Mutex
	stopCh chan struct{}
	logger *slog.Logger
}

func NewResolver() *Resolver {
	return &Resolver{
		logger: slog.Default().With("component", "load_balancer_resolver"),
	}
}

var _ resolver.Resolver = (*Resolver)(nil)

// resolverBuilder builds a fresh resolver so clients dont share state
type resolverBuilder struct{}

var _ resolver.Builder = (*resolverBuilder)(nil)

// register resolver builder on initialization
func init() {
	resolver.Register(&resolverBuilder{})
}

// identifier for this custom loadbalancer resolver. grpc matches client url against this to determine the loadbalancer to choose
func (b *resolverBuilder) Scheme() string {
	return Name
}

func (b *resolverBuilder) Build(target resolver.Target, clientConn resolver.ClientConn, opts resolver.BuildOptions) (resolver.Resolver, error) {
	r := NewResolver()
	r.clientConn = clientConn

	r.dialOpts = []grpc.DialOption{grpc.WithTransportCredentials(insecure.NewCredentials())}
	// tls enabled
	if opts.DialCreds != nil {
		r.dialOpts = []grpc.DialOption{grpc.WithTransportCredentials(opts.DialCreds)}
	}

	var err error
	r.resolverConn, err = grpc.NewClient(target.Endpoint(), r.dialOpts...)
	if err != nil {
		return nil, err
	}

	// enforce grpc to use custom cluster loadbalancer
	r.serviceConfig = r.clientConn.ParseServiceConfig(fmt.Sprintf(
		`{"loadBalancingConfig": [{"%s": {}}]}`, Name,
	))

	stopCh := make(chan struct{})
	r.stopCh = stopCh

	// resolve server cluster details then start background sync
	r.ResolveNow(resolver.ResolveNowOptions{})
	go r.sync(stopCh)
	return r, nil
}

func (r *Resolver) ResolveNow(resolver.ResolveNowOptions) {
	r.mu.Lock()
	defer r.mu.Unlock()

	// attempt to resolve with primary server, try other known addresses if unavailable
	if r.resolve(r.resolverConn) {
		return
	}

	for _, addr := range r.endpoints {
		conn, err := grpc.NewClient(addr, r.dialOpts...)
		if err != nil {
			continue
		}
		resolved := r.resolve(conn)
		if resolved {
			// swap connections
			old := r.resolverConn
			r.resolverConn = conn
			old.Close()
			return
		}
		conn.Close()
	}

	r.logger.Warn("failed to resolve servers from any known address")
}

func (r *Resolver) Close() {
	r.mu.Lock()
	ch := r.stopCh
	r.stopCh = nil
	r.mu.Unlock()

	if ch != nil {
		close(ch)
	}
	if r.resolverConn != nil {
		_ = r.resolverConn.Close()
	}
}

// sync re-fetches cluster state on a fixed interval
func (r *Resolver) sync(stopCh <-chan struct{}) {
	ticker := time.NewTicker(syncInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ticker.C:
			r.ResolveNow(resolver.ResolveNowOptions{})
		case <-stopCh:
			return
		}
	}
}

// helpers

func (r *Resolver) resolve(conn *grpc.ClientConn) bool {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	client := beckpb.NewBeckDBClient(conn)
	res, err := client.GetServers(ctx, &beckpb.GetServersRequest{})
	if err != nil {
		r.logger.Debug("getServers failed", "error", err)
		return false
	}

	addrs := make([]resolver.Address, 0, len(res.Servers))
	endpoints := make([]string, 0, len(res.Servers))

	hasLeader := false
	for _, server := range res.Servers {
		if server.IsLeader {
			hasLeader = true
		}
		addrs = append(addrs, resolver.Address{
			Addr: server.RpcAddr,
			Attributes: attributes.New(
				leaderAttrKey, server.IsLeader,
			),
		})
		endpoints = append(endpoints, server.RpcAddr)
	}

	// no state update if leader is not found. a possible leader election might be occurring
	if !hasLeader {
		return false
	}

	// update client connection with new cluster state
	r.endpoints = endpoints
	r.clientConn.UpdateState(resolver.State{
		Addresses:     addrs,
		ServiceConfig: r.serviceConfig,
	})
	return true
}
