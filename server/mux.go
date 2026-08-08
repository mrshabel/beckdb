package server

import (
	"fmt"
	"net"

	"github.com/soheilhy/cmux"
)

// Mux is a connection multiplexer that routes all traffic on a single tcp port for http, grpc, and raft tcp listeners
type Mux struct {
	mux  cmux.CMux
	ln   net.Listener
	grpc net.Listener
	http net.Listener
	raft net.Listener
}

func NewMux(addr string) (*Mux, error) {
	// main listener
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		return nil, fmt.Errorf("failed to setup multiplexer listener: %w", err)
	}

	//connection type matching
	mux := cmux.New(ln)
	grpcLn := mux.MatchWithWriters(cmux.HTTP2MatchHeaderFieldSendSettings("content-type", "application/grpc"))
	httpLn := mux.Match(cmux.HTTP1Fast())
	raftLn := mux.Match(cmux.Any())

	return &Mux{
		mux:  mux,
		ln:   ln,
		grpc: grpcLn,
		http: httpLn,
		raft: raftLn,
	}, nil
}

func (m *Mux) GRPCListener() net.Listener {
	return m.grpc
}
func (m *Mux) HTTPListener() net.Listener {
	return m.http
}
func (m *Mux) RaftListener() net.Listener {
	return m.raft
}
func (m *Mux) Addr() net.Addr {
	return m.ln.Addr()
}

// Server starts the multiplexer dispatch loop in a blocking manner
func (m *Mux) Serve() error {
	return m.mux.Serve()
}

// Close stops the cmux dispatch loop and releases the TCP port.
func (m *Mux) Close() error {
	m.mux.Close()
	return m.ln.Close()
}
