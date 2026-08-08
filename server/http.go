package server

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"time"

	"github.com/mrshabel/beckdb/cluster"
)

// HTTPServer is the cluster management router
type HTTPServer struct {
	*http.Server
	node *cluster.Node
}

type joinRequest struct {
	ID   string `json:"id"`
	Addr string `json:"addr"`
}

// NewHTTPServer registers cluster management routes and starts serving on ln.
// Routes:
//
//	POST /cluster/join    — add a node to the cluster (proxies to leader if needed)
//	GET  /cluster/status  — retrieve raft stats
func NewHTTPServer(node *cluster.Node, ln net.Listener) *HTTPServer {
	s := &HTTPServer{Server: &http.Server{}, node: node}

	mux := http.NewServeMux()
	mux.HandleFunc("POST /cluster/join", s.join)
	mux.HandleFunc("GET /cluster/status", s.status)
	s.Handler = mux

	go func() {
		if err := s.Serve(ln); err != nil && !errors.Is(err, http.ErrServerClosed) {
			slog.Error("http server exited unexpectedly", "err", err)
		}
	}()
	return s
}

func (s *HTTPServer) join(w http.ResponseWriter, r *http.Request) {
	var req joinRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, fmt.Sprintf("bad request: %v", err), http.StatusBadRequest)
		return
	}
	if req.ID == "" || req.Addr == "" {
		http.Error(w, "id and addr are required", http.StatusBadRequest)
		return
	}

	err := s.node.Join(req.ID, req.Addr)
	if err == nil {
		w.WriteHeader(http.StatusOK)
		return
	}

	if errors.Is(err, cluster.ErrNotLeader) {
		leaderAddr, leaderErr := s.node.LeaderAddr()
		if leaderErr != nil {
			http.Error(w, "no leader available", http.StatusServiceUnavailable)
			return
		}
		// proxy to leader transparently
		slog.Debug("forwarding join request to leader", "leader_addr", leaderAddr, "peer_id", req.ID)
		if err := s.JoinCluster(leaderAddr, req.ID, req.Addr); err != nil {
			http.Error(w, fmt.Sprintf("forward join failed: %v", err), http.StatusBadGateway)
			return
		}
		w.WriteHeader(http.StatusOK)
		return
	}

	http.Error(w, fmt.Sprintf("join failed: %v", err), http.StatusInternalServerError)
}

func (s *HTTPServer) status(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(s.node.Stats())
}

// JoinCluster sends a join request to the node at joinAddr or proxy to the leader
func (s *HTTPServer) JoinCluster(joinAddr, nodeID, rpcAddr string) error {
	body, err := json.Marshal(joinRequest{ID: nodeID, Addr: rpcAddr})
	if err != nil {
		return fmt.Errorf("marshal join request: %w", err)
	}

	client := &http.Client{
		Timeout: 10 * time.Second,
		// no redirect following
		CheckRedirect: func(*http.Request, []*http.Request) error {
			return http.ErrUseLastResponse
		},
	}

	resp, err := client.Post(
		fmt.Sprintf("http://%s/cluster/join", joinAddr),
		"application/json",
		bytes.NewReader(body),
	)
	if err != nil {
		return fmt.Errorf("post join: %w", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		b, _ := io.ReadAll(resp.Body)
		return fmt.Errorf("unexpected status %d: %s", resp.StatusCode, b)
	}
	return nil
}
