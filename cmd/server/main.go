package main

import (
	"context"
	"flag"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"path/filepath"
	"syscall"
	"time"

	beck "github.com/mrshabel/beckdb"
	"github.com/mrshabel/beckdb/cluster"
	"github.com/mrshabel/beckdb/server"
)

func main() {
	nodeID := flag.String("node-id", "", "unique node identifier (required)")
	addr := flag.String("addr", "", "listen address for gRPC, HTTP, and Raft in format host:port (required)")
	dataDir := flag.String("data-dir", "", "data directory (required)")
	bootstrap := flag.Bool("bootstrap", false, "bootstrap a new cluster (first node only)")
	joinAddr := flag.String("join", "", "address of any existing cluster node to join")
	logLevel := flag.String("log-level", "info", "log level: debug|info|warn|error")
	flag.Parse()

	if *nodeID == "" {
		fatalf("-node-id is required")
	}
	if *dataDir == "" {
		fatalf("-data-dir is required")
	}
	if !*bootstrap && *joinAddr == "" {
		fatalf("either -bootstrap or -join must be set")
	}

	slog.SetDefault(beck.NewLogger(*logLevel))

	// setup db store
	storeDir := filepath.Join(*dataDir, "store")
	if err := os.MkdirAll(storeDir, 0o755); err != nil {
		slog.Error("create store dir", "err", err)
		os.Exit(1)
	}

	store, err := beck.Open(&beck.Config{DataDir: storeDir})
	if err != nil {
		slog.Error("open store", "err", err)
		os.Exit(1)
	}

	// setup connection multiplexer
	mux, err := server.NewMux(*addr)
	if err != nil {
		slog.Error("new mux", "err", err)
		os.Exit(1)
	}
	go mux.Serve()

	// setup cluster
	node, err := cluster.NewNode(&cluster.NodeConfig{
		NodeID:    *nodeID,
		Addr:      mux.Addr().String(),
		DataDir:   *dataDir,
		Bootstrap: *bootstrap,
	}, store, mux.RaftListener())
	if err != nil {
		slog.Error("new node", "err", err)
		os.Exit(1)
	}

	grpcSrv := server.NewGRPCServer(node, mux.GRPCListener())
	httpSrv := server.NewHTTPServer(node, mux.HTTPListener())

	slog.Info("node started", "node_id", *nodeID, "addr", mux.Addr())

	// for nodes with existing raft state, once leader is online, node is ready to go
	if *bootstrap || node.HasExistingState() {
		if err := node.WaitForLeader(5 * time.Second); err != nil {
			slog.Error("wait for leader", "err", err)
			os.Exit(1)
		}
		slog.Info("cluster ready", "node_id", *nodeID, "bootstrap", *bootstrap)
	} else {
		if err := httpSrv.JoinCluster(*joinAddr, *nodeID, mux.Addr().String()); err != nil {
			slog.Error("join cluster failed", "addr", *joinAddr, "err", err)
			os.Exit(1)
		}
		slog.Info("joined cluster", "via", *joinAddr)
	}

	// graceful shutdown
	quit := make(chan os.Signal, 1)
	signal.Notify(quit, syscall.SIGINT, syscall.SIGTERM)
	<-quit

	slog.Info("shutting down", "node_id", *nodeID)

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	// stop accepting new connections
	if err := mux.Close(); err != nil {
		slog.Error("mux close", "err", err)
	}

	grpcSrv.GracefulStop()

	if err := httpSrv.Shutdown(ctx); err != nil {
		slog.Error("http shutdown error", "err", err)
	}
	if err := node.Shutdown(); err != nil {
		slog.Error("node shutdown error", "err", err)
	}
	if err := store.Close(); err != nil {
		slog.Error("store close error", "err", err)
	}

	slog.Info("shutdown complete", "node_id", *nodeID)
}

func fatalf(message string) {
	fmt.Fprintln(os.Stderr, message)
	flag.Usage()
	os.Exit(1)
}
