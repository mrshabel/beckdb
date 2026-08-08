package loadbalancer_test

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	beck "github.com/mrshabel/beckdb"
	"github.com/mrshabel/beckdb/cluster"
	"github.com/mrshabel/beckdb/loadbalancer"
	beckpb "github.com/mrshabel/beckdb/proto"
	"github.com/mrshabel/beckdb/server"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

type clusterNode struct {
	node    *cluster.Node
	store   *beck.BeckDB
	addr    string
	dataDir string
}

func TestClientLoadBalancing(t *testing.T) {
	// 3 node cluster
	nodes := setupCluster(t, 2)
	leader := nodes[0]
	follower := nodes[1]
	client := dialCluster(t, nodes[0].addr)

	t.Run("routes writes to leader", func(t *testing.T) {
		for idx := range 5 {
			_, err := client.Set(context.Background(), &beckpb.SetRequest{
				Key:   fmt.Sprintf("key-%d", idx),
				Value: []byte(fmt.Sprintf("val-%d", idx)),
			})
			require.NoError(t, err, "write key-%d should succeed", idx)
		}

		// verify reads have propagated
		for idx := range 5 {
			val, err := leader.node.Get(fmt.Sprintf("key-%d", idx), beckpb.ConsistencyLevel_CONSISTENCY_LEVEL_LEADER)
			require.NoError(t, err)
			require.Equal(t, fmt.Sprintf("val-%d", idx), string(val))
		}
	})

	t.Run("routes reads to followers", func(t *testing.T) {
		require.NoError(t, leader.node.Set("read-test", []byte("value")))

		// wait for replication to all nodes
		require.Eventually(t, func() bool {
			for _, n := range nodes {
				val, err := n.node.Get("read-test", beckpb.ConsistencyLevel_CONSISTENCY_LEVEL_LOCAL)
				if err != nil || string(val) != "value" {
					return false
				}
			}
			return true
		}, 5*time.Second, 50*time.Millisecond)

		// read value from clients
		for range 5 {
			res, err := client.Get(context.Background(), &beckpb.GetRequest{
				Key:   "read-test",
				Level: beckpb.ConsistencyLevel_CONSISTENCY_LEVEL_LOCAL,
			})
			require.NoError(t, err)
			assert.Equal(t, "value", string(res.Value))
		}
	})

	t.Run("get servers return full cluster", func(t *testing.T) {
		res, err := client.GetServers(context.Background(), &beckpb.GetServersRequest{})
		require.NoError(t, err)
		require.Len(t, res.Servers, 3, "expected 3 servers")

		leaderCount := 0
		for _, s := range res.Servers {
			if s.IsLeader {
				leaderCount++
			}
		}
		assert.Equal(t, 1, leaderCount, "expected exactly one leader")
	})

	t.Run("follower rejects writes and returns leader address", func(t *testing.T) {
		// bypass the load balancer and dial the follower directly
		conn, err := grpc.NewClient(
			follower.addr,
			grpc.WithTransportCredentials(insecure.NewCredentials()),
		)
		require.NoError(t, err)
		t.Cleanup(func() { conn.Close() })

		directClient := beckpb.NewBeckDBClient(conn)

		var trailer metadata.MD
		_, err = directClient.Set(
			context.Background(),
			&beckpb.SetRequest{Key: "k", Value: []byte("v")},
			grpc.Trailer(&trailer),
		)
		require.Error(t, err)

		st, ok := status.FromError(err)
		require.True(t, ok)
		assert.Equal(t, codes.FailedPrecondition, st.Code(), "expected failed precondition from follower")

		leaderAddrs := trailer.Get(server.RPCLeaderKey)
		require.NotEmpty(t, leaderAddrs, "expected leader rpc address in trailer metadata")
	})

	t.Run("follower rejects leader read and return leader address", func(t *testing.T) {
		// bypass the load balancer and dial the follower directly
		conn, err := grpc.NewClient(
			follower.addr,
			grpc.WithTransportCredentials(insecure.NewCredentials()),
		)
		require.NoError(t, err)
		t.Cleanup(func() { conn.Close() })

		directClient := beckpb.NewBeckDBClient(conn)

		var trailer metadata.MD
		_, err = directClient.Get(
			context.Background(),
			&beckpb.GetRequest{Key: "k", Level: beckpb.ConsistencyLevel_CONSISTENCY_LEVEL_LEADER},
			grpc.Trailer(&trailer),
		)
		require.Error(t, err)

		st, ok := status.FromError(err)
		require.True(t, ok)
		assert.Equal(t, codes.FailedPrecondition, st.Code(), "expected failed precondition from follower")

		leaderAddrs := trailer.Get(server.RPCLeaderKey)
		require.NotEmpty(t, leaderAddrs, "expected leader rpc address in trailer metadata for leader read on follower")
	})
}

func TestSingleNodeLeaderReads(t *testing.T) {
	nodes := setupCluster(t, 0)
	require.NoError(t, nodes[0].node.Set("k", []byte("v")))

	client := dialCluster(t, nodes[0].addr)
	res, err := client.Get(context.Background(), &beckpb.GetRequest{
		Key:   "k",
		Level: beckpb.ConsistencyLevel_CONSISTENCY_LEVEL_LOCAL,
	})
	require.NoError(t, err)
	assert.Equal(t, "v", string(res.Value))
}

func TestLeaderFailoverAndDurability(t *testing.T) {
	// 3 node cluster
	nodes := setupCluster(t, 2)
	client := dialCluster(t, nodes[0].addr)
	leader := findLeader(t, nodes)

	for i := range 10 {
		_, err := client.Set(context.Background(), &beckpb.SetRequest{
			Key:   fmt.Sprintf("pre%d", i),
			Value: fmt.Appendf(nil, "v%d", i),
		})
		require.NoError(t, err, "pre-failure write pre%d failed", i)
	}

	// kill the leader, triggering a new election
	if err := leader.node.Shutdown(); err != nil {
		t.Logf("leader shutdown: %v", err)
	}

	// new leader in cluster must be elected
	require.Eventually(t, func() bool {
		_, err := client.Set(context.Background(), &beckpb.SetRequest{
			Key:   "post-failover",
			Value: []byte("still-works"),
		})
		return err == nil
	}, 40*time.Second, 100*time.Millisecond, "client did not recover after leader failure")

}

func TestClientRecoversWhenSeedNodeDies(t *testing.T) {
	nodes := setupCluster(t, 2)
	seedNode := nodes[1]
	client := dialCluster(t, seedNode.addr)

	_, err := client.Set(context.Background(), &beckpb.SetRequest{
		Key:   "seed-test",
		Value: []byte("before"),
	})
	require.NoError(t, err)

	if err := seedNode.node.Shutdown(); err != nil {
		t.Logf("seed node shutdown: %v", err)
	}

	// load balancer resolver must refresh its state
	require.Eventually(t, func() bool {
		_, err := client.Set(context.Background(), &beckpb.SetRequest{
			Key:   "after-seed-death",
			Value: []byte("recovered"),
		})
		return err == nil
	}, 10*time.Second, 100*time.Millisecond, "client did not recover after seed node death")
}

// helpers

func (n *clusterNode) close(t *testing.T) {
	t.Helper()
	// node might already been shutdown
	if err := n.node.Shutdown(); err != nil {
		t.Logf("node %s shutdown: %v", n.addr, err)
	}
	require.NoError(t, n.store.Close())
	require.NoError(t, os.RemoveAll(n.dataDir))
}

func newClusterNode(t *testing.T, nodeID string, bootstrap bool) *clusterNode {
	t.Helper()

	// setup db and grpc server
	dataDir := t.TempDir()
	storeDir := filepath.Join(dataDir, "store")
	require.NoError(t, os.MkdirAll(storeDir, 0o755))

	store, err := beck.Open(&beck.Config{DataDir: storeDir})
	require.NoError(t, err)

	// start grpc, http, raft servers on same port
	mux, err := server.NewMux("127.0.0.1:0")
	require.NoError(t, err)
	t.Cleanup(func() { mux.Close() })

	node, err := cluster.NewNode(&cluster.NodeConfig{
		NodeID:            nodeID,
		Addr:              mux.Addr().String(),
		DataDir:           dataDir,
		Bootstrap:         bootstrap,
		HeartbeatTimeout:  50 * time.Millisecond,
		ElectionTimeout:   50 * time.Millisecond,
		SnapshotInterval:  120 * time.Second,
		SnapshotThreshold: 8192,
	}, store, mux.RaftListener())
	require.NoError(t, err)

	grpcSrv := server.NewGRPCServer(node, mux.GRPCListener())
	t.Cleanup(func() { grpcSrv.GracefulStop() })

	// mux dispatch loop
	go mux.Serve()

	n := &clusterNode{
		node:    node,
		store:   store,
		addr:    mux.Addr().String(),
		dataDir: dataDir,
	}
	t.Cleanup(func() { n.close(t) })
	return n
}

// boot a leader and its followers
func setupCluster(t *testing.T, followerCount int) []*clusterNode {
	t.Helper()

	nodes := make([]*clusterNode, followerCount+1)
	leader := newClusterNode(t, "node0", true)
	nodes[0] = leader
	require.NoError(t, leader.node.WaitForLeader(5*time.Second))

	for idx := range followerCount {
		id := fmt.Sprintf("node%d", idx+1)
		node := newClusterNode(t, id, false)
		nodes[idx+1] = node
		require.NoError(t, leader.node.Join(id, node.addr))
	}

	require.Eventually(t, func() bool {
		for _, n := range nodes {
			// wait for all nodes to be discoverable
			s, err := n.node.GetServers()
			if err != nil || len(s) != followerCount+1 {
				return false
			}
		}
		return true
	}, 5*time.Second, 50*time.Millisecond, "cluster did not stabilize")

	return nodes
}

// connect to the cluster via the loadbalancer resolver
func dialCluster(t *testing.T, addr string) beckpb.BeckDBClient {
	t.Helper()

	target := fmt.Sprintf("%s:///%s", loadbalancer.Name, addr)
	conn, err := grpc.NewClient(target, grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, err)
	t.Cleanup(func() { conn.Close() })

	return beckpb.NewBeckDBClient(conn)
}

func findLeader(t *testing.T, nodes []*clusterNode) *clusterNode {
	t.Helper()

	timeout := time.Now().Add(5 * time.Second)
	for time.Now().Before(timeout) {
		for _, node := range nodes {
			if node.node.IsLeader() {
				return node
			}
		}

		time.Sleep(50 * time.Millisecond)
	}

	t.Fatal("no leader found within timeout")
	return nil
}
