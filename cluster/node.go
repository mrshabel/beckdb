package cluster

import (
	"fmt"
	"log/slog"
	"net"
	"os"
	"path/filepath"
	"time"

	"github.com/hashicorp/raft"
	raftboltdb "github.com/hashicorp/raft-boltdb/v2"
	beck "github.com/mrshabel/beckdb"
	beckpb "github.com/mrshabel/beckdb/proto"
	"google.golang.org/protobuf/proto"
)

type NodeConfig struct {
	// unique id of the node in the cluster
	NodeID string
	// address where all underlying tcp connections are multiplexed
	Addr    string
	DataDir string
	// whether or not to start a new cluster for the node
	Bootstrap bool

	// raft configs

	HeartbeatTimeout time.Duration
	ElectionTimeout  time.Duration
	SnapshotInterval time.Duration
	// maximum number of snapshots to keep
	SnapshotThreshold uint64
	// timeout for a cluster based operation from client
	OperationTimeout time.Duration
}

type Node struct {
	raft      *raft.Raft
	boltStore *raftboltdb.BoltStore
	fsm       *FSM
	cfg       *NodeConfig
	logger    *slog.Logger
	// hasExistingState marks a node that already has persisted raft state so it can resume without re-joining
	hasExistingState bool
}

// NewNode starts a raft-based node while setting up the data directories and tcp transport
func NewNode(cfg *NodeConfig, store *beck.BeckDB, ln net.Listener) (*Node, error) {
	// setup finite-state machine
	fsm := newFSM(store)
	r, boltStore, hasState, err := setupRaft(cfg, fsm, ln)
	if err != nil {
		return nil, fmt.Errorf("failed to start new raft node: %w", err)
	}

	return &Node{
		raft:             r,
		boltStore:        boltStore,
		fsm:              fsm,
		cfg:              cfg,
		logger:           slog.Default().With("node_id", cfg.NodeID),
		hasExistingState: hasState,
	}, nil
}

func setupRaft(cfg *NodeConfig, fsm *FSM, ln net.Listener) (*raft.Raft, *raftboltdb.BoltStore, bool, error) {
	// raft store
	raftDir := filepath.Join(cfg.DataDir, "raft")
	if err := os.MkdirAll(raftDir, 0o755); err != nil {
		return nil, nil, false, fmt.Errorf("failed to create raft dir: %w", err)
	}

	boltStore, err := raftboltdb.NewBoltStore(filepath.Join(raftDir, "raft.db"))
	if err != nil {
		return nil, nil, false, fmt.Errorf("failed to start raft bolt store: %w", err)
	}
	snapStore, err := raft.NewFileSnapshotStore(raftDir, 2, os.Stderr)
	if err != nil {
		return nil, nil, false, fmt.Errorf("failed to start raft snapshot store: %w", err)
	}

	// setup raft transport with connection pooling
	transport := raft.NewNetworkTransport(newStreamLayer(ln), 5, 10*time.Second, os.Stderr)

	// raft configurations
	raftConfig := raft.DefaultConfig()
	raftConfig.LocalID = raft.ServerID(cfg.NodeID)
	if cfg.HeartbeatTimeout > 0 {
		raftConfig.HeartbeatTimeout = cfg.HeartbeatTimeout
		raftConfig.LeaderLeaseTimeout = cfg.HeartbeatTimeout
	}
	if cfg.ElectionTimeout > 0 {
		raftConfig.ElectionTimeout = cfg.ElectionTimeout
	}
	if cfg.SnapshotInterval > 0 {
		raftConfig.SnapshotInterval = cfg.SnapshotInterval
	}
	if cfg.SnapshotThreshold > 0 {
		raftConfig.SnapshotThreshold = cfg.SnapshotThreshold
	}

	// log store and stable store uses the same storage
	r, err := raft.NewRaft(raftConfig, fsm, boltStore, boltStore, snapStore, transport)
	if err != nil {
		return nil, nil, false, fmt.Errorf("failed to setup raft: %w", err)
	}

	// verify no existing state is present before bootstrap
	hasState, err := raft.HasExistingState(boltStore, boltStore, snapStore)
	if err != nil {
		return nil, nil, false, fmt.Errorf("failed to verify existing cluster state: %w", err)
	}
	if cfg.Bootstrap && !hasState {
		if err = r.BootstrapCluster(raft.Configuration{
			Servers: []raft.Server{{
				ID:      raftConfig.LocalID,
				Address: transport.LocalAddr(),
			}},
		}).Error(); err != nil {
			return nil, nil, false, fmt.Errorf("failed to bootstrap cluster: %w", err)
		}
	}

	return r, boltStore, hasState, nil
}

// Set replicates a write to the cluster
// ErrNotLeader is returned when node is not the current leader
func (n *Node) Set(key string, val []byte) error {
	return n.apply(&beckpb.Command{
		Type:  beckpb.CommandType_COMMAND_TYPE_SET,
		Key:   key,
		Value: val,
	})
}

// Delete replicates a deletion to the cluster
// ErrNotLeader is returned when node is not the current leader
func (n *Node) Delete(key string) error {
	return n.apply(&beckpb.Command{
		Type: beckpb.CommandType_COMMAND_TYPE_DELETE,
		Key:  key,
	})
}

// Get reads a value from the local store or leader based on the consistency level
func (n *Node) Get(key string, level beckpb.ConsistencyLevel) ([]byte, error) {
	if level == beckpb.ConsistencyLevel_CONSISTENCY_LEVEL_LEADER && !n.IsLeader() {
		return nil, ErrNotLeader
	}

	return n.fsm.store.Get(key)
}

// apply encodes a command and send it to the raft cluster. it is only applied on leader
func (n *Node) apply(cmd *beckpb.Command) error {
	if !n.IsLeader() {
		return ErrNotLeader
	}

	data, err := proto.Marshal(cmd)
	if err != nil {
		return fmt.Errorf("failed to marshal command: %w", err)
	}

	// send command to cluster
	future := n.raft.Apply(data, n.cfg.OperationTimeout)
	if err = future.Error(); err != nil {
		return fmt.Errorf("failed to apply command to cluster: %w", err)
	}

	// fsm error
	if res := future.Response(); res != nil {
		if err, ok := res.(error); ok {
			return err
		}
	}

	return nil
}

// cluster management

// Join registers a node if in a cluster if it does not exist or its address has changed
func (n *Node) Join(id, addr string) error {
	// join request only goes to leader
	if !n.IsLeader() {
		return ErrNotLeader
	}

	serverID := raft.ServerID(id)
	serverAddr := raft.ServerAddress(addr)

	// validate node configuration
	future := n.raft.GetConfiguration()
	if err := future.Error(); err != nil {
		return fmt.Errorf("failed to retrieve cluster config: %w", err)
	}

	for _, srv := range future.Configuration().Servers {
		// node is already a member
		if srv.ID == serverID && srv.Address == serverAddr {
			n.logger.Info("node already a member, skipping join", "peer_id", id, "addr", addr)
			return nil
		}
		// member details changed so stale node is removed before re-adding
		if srv.ID == serverID || srv.Address == serverAddr {
			n.logger.Info("removing stale server before re-join", "peer_id", id, "addr", addr)
			if err := n.raft.RemoveServer(serverID, 0, 0).Error(); err != nil {
				return fmt.Errorf("remove stale server: %w", err)
			}
			break
		}
	}

	n.logger.Info("adding voter", "peer_id", id, "addr", addr)
	if err := n.raft.AddVoter(serverID, serverAddr, 0, 0).Error(); err != nil {
		return fmt.Errorf("add voter: %w", err)
	}
	n.logger.Info("voter added", "peer_id", id, "addr", addr)
	return nil
}

// Leave removes a node from the cluster. An election occurs when leader is removed
func (n *Node) Leave(id string) error {
	if !n.IsLeader() {
		return ErrNotLeader
	}

	n.logger.Info("removing voter", "peer_id", id)
	if err := n.raft.RemoveServer(raft.ServerID(id), 0, 0).Error(); err != nil {
		return fmt.Errorf("remove server: %w", err)
	}
	n.logger.Info("voter removed", "peer_id", id)
	return nil
}

// GetServers retrieves the current servers in the cluster with the leader flag
func (n *Node) GetServers() ([]*beckpb.Server, error) {
	future := n.raft.GetConfiguration()
	if err := future.Error(); err != nil {
		return nil, fmt.Errorf("failed to retrieve cluster config: %w", err)
	}

	leaderAddr, _ := n.raft.LeaderWithID()

	servers := make([]*beckpb.Server, 0, len(future.Configuration().Servers))
	for _, srv := range future.Configuration().Servers {
		servers = append(servers, &beckpb.Server{
			Id:       string(srv.ID),
			RpcAddr:  string(srv.Address),
			IsLeader: srv.Address == leaderAddr,
		})
	}
	return servers, nil
}

// state helpers

func (n *Node) IsLeader() bool {
	return n.raft.State() == raft.Leader
}

func (n *Node) HasExistingState() bool {
	return n.hasExistingState
}

func (n *Node) LeaderAddr() (string, error) {
	addr, _ := n.raft.LeaderWithID()
	if addr == "" {
		return "", ErrNoLeader
	}
	return string(addr), nil
}

// WaitForLeader blocks all events until a leader is elected or timeout elapses
func (n *Node) WaitForLeader(timeout time.Duration) error {
	n.logger.Debug("waiting for leader", "timeout", timeout)

	deadline := time.NewTimer(timeout)
	defer deadline.Stop()

	pollInterval := time.NewTicker(100 * time.Millisecond)
	defer pollInterval.Stop()

	for {
		select {
		case <-pollInterval.C:
			if addr, _ := n.raft.LeaderWithID(); addr != "" {
				n.logger.Info("leader elected", "leader_addr", addr)
				return nil
			}
		case <-deadline.C:
			return fmt.Errorf("timed out while waiting for leader after %s", timeout)
		}
	}
}

// Stats returns raft internal metrics on the cluster
func (n *Node) Stats() map[string]string {
	return n.raft.Stats()
}

// Shutdown gracefully stops the running raft instance and closes the bolt store
func (n *Node) Shutdown() error {
	n.logger.Info("shutting down node")
	if err := n.raft.Shutdown().Error(); err != nil {
		return fmt.Errorf("raft shutdown: %w", err)
	}
	if err := n.boltStore.Close(); err != nil {
		return fmt.Errorf("bolt store close: %w", err)
	}
	n.logger.Info("node shutdown complete")
	return nil
}
