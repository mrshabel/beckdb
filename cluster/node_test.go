package cluster_test

import (
	"fmt"
	"net"
	"os"
	"path/filepath"
	"testing"
	"time"

	beck "github.com/mrshabel/beckdb"
	"github.com/mrshabel/beckdb/cluster"
	beckpb "github.com/mrshabel/beckdb/proto"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type testNode struct {
	node    *cluster.Node
	store   *beck.BeckDB
	addr    string
	dataDir string
}

// single node

func TestNodeBootstrap(t *testing.T) {
	n := newTestNode(t, "node0", true)
	require.NoError(t, n.node.WaitForLeader(5*time.Second))
	assert.True(t, n.node.IsLeader(), "bootstrapped node should be leader")
}

func TestNodeGet(t *testing.T) {
	n := newTestNode(t, "node0", true)
	require.NoError(t, n.node.WaitForLeader(5*time.Second))

	const want = "beckdb"
	require.NoError(t, n.node.Set("db", []byte(want)))

	val, err := n.node.Get("db", beckpb.ConsistencyLevel_CONSISTENCY_LEVEL_LEADER)
	require.NoError(t, err)
	assert.Equal(t, want, string(val))
}

func TestNodeDelete(t *testing.T) {
	n := newTestNode(t, "node0", true)
	require.NoError(t, n.node.WaitForLeader(5*time.Second))

	require.NoError(t, n.node.Set("tmp", []byte("v")))
	require.NoError(t, n.node.Delete("tmp"))

	_, err := n.node.Get("tmp", beckpb.ConsistencyLevel_CONSISTENCY_LEVEL_LOCAL)
	assert.Error(t, err, "expected error reading deleted key")
}

func TestNodeFollowerWrite(t *testing.T) {
	nodes := setupCluster(t, 2)

	var follower *testNode
	for _, n := range nodes {
		if !n.node.IsLeader() {
			follower = n
			break
		}
	}
	require.NotNil(t, follower, "expected a follower in cluster")

	err := follower.node.Set("k", []byte("v"))
	assert.ErrorIs(t, err, cluster.ErrNotLeader)
}

// three node cluster

func TestClusterReplication(t *testing.T) {
	nodes := setupCluster(t, 2)
	l := findLeader(t, nodes)

	t.Run("writes replicate to all nodes", func(t *testing.T) {
		for i := range 10 {
			require.NoError(t, l.node.Set(fmt.Sprintf("key-%d", i), []byte(fmt.Sprintf("val-%d", i))))
		}

		time.Sleep(200 * time.Millisecond)

		// verify replication while cluster propagates writes
		require.Eventually(t, func() bool {
			for _, n := range nodes {
				for idx := range 10 {
					val, err := n.node.Get(fmt.Sprintf("key-%d", idx), beckpb.ConsistencyLevel_CONSISTENCY_LEVEL_LOCAL)
					if err != nil || string(val) != fmt.Sprintf("val-%d", idx) {
						return false
					}
				}
			}
			return true
		}, 5*time.Second, 50*time.Millisecond, "writes did not replicate to all nodes")
	})

	t.Run("follower rejects write", func(t *testing.T) {
		var follower *testNode
		for _, n := range nodes {
			if !n.node.IsLeader() {
				follower = n
				break
			}
		}
		require.NotNil(t, follower)
		assert.ErrorIs(t, follower.node.Set("rejected", []byte("x")), cluster.ErrNotLeader)
	})
}

func TestClusterGetServers(t *testing.T) {
	nodes := setupCluster(t, 2)

	servers, err := findLeader(t, nodes).node.GetServers()
	require.NoError(t, err)
	assert.Len(t, servers, 3)

	leaderCount := 0
	for _, s := range servers {
		if s.IsLeader {
			leaderCount++
		}
	}
	assert.Equal(t, 1, leaderCount, "exactly one leader expected")
}

func TestClusterLeaderAddr(t *testing.T) {
	nodes := setupCluster(t, 2)

	for _, n := range nodes {
		addr, err := n.node.LeaderAddr()
		assert.NoError(t, err)
		assert.NotEmpty(t, addr, "expected leader addr")
	}
}

// helpers

func newTestNode(t *testing.T, nodeID string, bootstrap bool) *testNode {
	t.Helper()

	dataDir := t.TempDir()
	storeDir := filepath.Join(dataDir, "store")
	require.NoError(t, os.MkdirAll(storeDir, 0o755))

	store, err := beck.Open(&beck.Config{DataDir: storeDir})
	require.NoError(t, err)

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	t.Cleanup(func() { ln.Close() })

	node, err := cluster.NewNode(&cluster.NodeConfig{
		NodeID:           nodeID,
		Addr:             ln.Addr().String(),
		DataDir:          dataDir,
		Bootstrap:        bootstrap,
		HeartbeatTimeout: 50 * time.Millisecond,
		ElectionTimeout:  50 * time.Millisecond,
		SnapshotInterval: 120 * time.Second,
		// 8kb
		SnapshotThreshold: 8192,
	}, store, ln)
	require.NoError(t, err)

	n := &testNode{node: node, store: store, addr: ln.Addr().String(), dataDir: dataDir}
	t.Cleanup(func() { n.close(t) })
	return n
}

// setupCluster bootstraps a leader and joins followerCount additional nodes
func setupCluster(t *testing.T, followerCount int) []*testNode {
	t.Helper()

	nodes := make([]*testNode, followerCount+1)
	leader := newTestNode(t, "node0", true)
	nodes[0] = leader
	require.NoError(t, leader.node.WaitForLeader(5*time.Second))

	for i := range followerCount {
		nodeID := fmt.Sprintf("node%d", i+1)
		n := newTestNode(t, nodeID, false)
		nodes[i+1] = n
		require.NoError(t, leader.node.Join(nodeID, n.addr))
	}

	// allow raft configuration entries to replicate across cluster
	require.Eventually(t, func() bool {
		for _, n := range nodes {
			servers, err := n.node.GetServers()
			if err != nil || len(servers) != followerCount+1 {
				return false
			}
		}
		return true
	}, 5*time.Second, 50*time.Millisecond, "cluster did not stabilize")
	return nodes
}

func findLeader(t *testing.T, nodes []*testNode) *testNode {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		for _, n := range nodes {
			if n.node.IsLeader() {
				return n
			}
		}
		time.Sleep(50 * time.Millisecond)
	}
	t.Fatal("no leader found within timeout")
	return nil
}

func (n *testNode) close(t *testing.T) {
	t.Helper()
	_ = n.node.Shutdown()
	require.NoError(t, n.store.Close())
	require.NoError(t, os.RemoveAll(n.dataDir))
}
