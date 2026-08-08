package cluster

import "errors"

// cluster-based errors
var (
	// ErrNotLeader denotes when a leader-only action is carried out on a follower.
	ErrNotLeader = errors.New("not a leader")

	// ErrNoLeader denotes that the cluster has yet elected a leader.
	// clients can safely retry
	ErrNoLeader = errors.New("no leader in cluster")
)
