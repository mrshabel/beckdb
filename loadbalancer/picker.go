package loadbalancer

import (
	"sync/atomic"

	"google.golang.org/grpc/balancer"
	"google.golang.org/grpc/balancer/base"
)

const (
	rpcMethodGet    = "/proto.BeckDB/Get"
	rpcMethodSet    = "/proto.BeckDB/Set"
	rpcMethodDelete = "/proto.BeckDB/Delete"
)

var _ base.PickerBuilder = (*Picker)(nil)
var _ balancer.Picker = (*Picker)(nil)

// Picker handles the rpc loadbalancing. with reads going to followers by default
type Picker struct {
	leader    balancer.SubConn
	followers []balancer.SubConn
	current   atomic.Uint64
}

func init() {
	balancer.Register(base.NewBalancerBuilder(Name, newPicker(), base.Config{}))
}

func newPicker() *Picker {
	p := &Picker{}
	// initialize to max value so round robin starts at 0
	p.current.Store(^uint64(0))
	return p
}

// Build is called whenever the state of subconnections changes. the nodes are then classified
func (p *Picker) Build(buildInfo base.PickerBuildInfo) balancer.Picker {
	np := newPicker()

	// build connections based on information received from resolver
	for conn, connInfo := range buildInfo.ReadySCs {
		isLeader, _ := connInfo.Address.Attributes.Value(leaderAttrKey).(bool)
		if isLeader {
			np.leader = conn
			continue
		}

		np.followers = append(np.followers, conn)
	}
	return np
}

// Pick returns a subconnection to a node that is a candidate for serving the current request
func (p *Picker) Pick(info balancer.PickInfo) (balancer.PickResult, error) {
	// route to appropriate node based on rpc method
	var candidateConn balancer.SubConn

	switch info.FullMethodName {
	case rpcMethodSet, rpcMethodDelete:
		candidateConn = p.leader
	case rpcMethodGet:
		// default to leader if no follower exist, 1 node cluster
		if len(p.followers) == 0 {
			candidateConn = p.leader
			break
		}

		candidateConn = p.nextFollower()
	default:
		if len(p.followers) > 0 {
			candidateConn = p.followers[0]
			break
		}
		candidateConn = p.leader
	}

	// no available connection. will trigger a resolution in the grpc resolver again
	if candidateConn == nil {
		return balancer.PickResult{}, balancer.ErrNoSubConnAvailable
	}

	return balancer.PickResult{SubConn: candidateConn}, nil
}

// nextFollower returns the next candidate node in the round robin
func (p *Picker) nextFollower() balancer.SubConn {
	cur := p.current.Add(1)
	idx := int(cur % uint64(len(p.followers)))
	return p.followers[idx]
}
