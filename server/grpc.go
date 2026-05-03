package server

import (
	"context"
	"errors"
	"log/slog"
	"net"

	"github.com/mrshabel/beckdb/cluster"
	beckpb "github.com/mrshabel/beckdb/proto"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

const (
	RPCLeaderKey = "leader-rpc-addr"
)

type grpcServer struct {
	beckpb.UnimplementedBeckDBServer
	node *cluster.Node
}

// NewGRPCServer registers the cluster node on a new grpc server and start serving. The caller is responsible for stopping the server on shutdown
func NewGRPCServer(node *cluster.Node, ln net.Listener, opts ...grpc.ServerOption) *grpc.Server {
	server := grpc.NewServer(opts...)
	beckpb.RegisterBeckDBServer(server, &grpcServer{node: node})

	// listen in background
	go func() {
		if err := server.Serve(ln); err != nil {
			slog.Error("grpc server exited unexpectedly", "err", err)
		}
	}()
	return server
}

// Set parses the grpc request payload and sends it down to the cluster
func (s *grpcServer) Set(ctx context.Context, req *beckpb.SetRequest) (*beckpb.SetResponse, error) {
	if err := s.node.Set(req.Key, req.Value); err != nil {
		return nil, s.parseError(ctx, err)
	}

	return &beckpb.SetResponse{}, nil
}

// Get parses the grpc request payload and sends it down to the cluster to retrieve data with its consistency level
func (s *grpcServer) Get(ctx context.Context, req *beckpb.GetRequest) (*beckpb.GetResponse, error) {
	val, err := s.node.Get(req.Key, req.Level)
	if err != nil {
		return nil, s.parseError(ctx, err)
	}

	return &beckpb.GetResponse{Value: val}, nil
}

// Delete removes an entry from the store
func (s *grpcServer) Delete(ctx context.Context, req *beckpb.DeleteRequest) (*beckpb.DeleteResponse, error) {
	if err := s.node.Delete(req.Key); err != nil {
		return nil, s.parseError(ctx, err)
	}

	return &beckpb.DeleteResponse{}, nil
}

// GetServers returns the internal state of servers in the cluster
func (s *grpcServer) GetServers(_ context.Context, _ *beckpb.GetServersRequest) (*beckpb.GetServersResponse, error) {
	servers, err := s.node.GetServers()
	if err != nil {
		return nil, status.Errorf(codes.Internal, "failed to retrieve servers: %v", err)
	}
	return &beckpb.GetServersResponse{Servers: servers}, nil
}

// parseError translates cluster errors to grpc compatible error.
//
// ErrNotLeader: the current node is not a leader so the leader's address is attached as a trailer metadata for the caller to reconnect immediately.
//
// ErrNoLeader: cluster has not elected a leader yet so caller should retry exponentially.
func (s *grpcServer) parseError(ctx context.Context, err error) error {
	switch {
	case errors.Is(err, cluster.ErrNotLeader):
		leaderAddr, leaderErr := s.node.LeaderAddr()
		// no leader present
		if leaderErr != nil {
			return status.Error(codes.Unavailable, "no leader elected")
		}

		slog.Debug("redirecting to leader", "leader_addr", leaderAddr)
		grpc.SetTrailer(ctx, metadata.Pairs(RPCLeaderKey, leaderAddr))
		return status.Error(codes.FailedPrecondition, "not leader")

	case errors.Is(err, cluster.ErrNoLeader):
		return status.Error(codes.Unavailable, "no leader elected")

	default:
		return status.Errorf(codes.Internal, "%v", err)
	}
}
