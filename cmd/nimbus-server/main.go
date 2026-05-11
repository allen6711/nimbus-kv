package main

import (
	"flag"
	"fmt"
	"log"
	"os"
	"os/signal"
	"strings"
	"syscall"

	"github.com/elanhuang/nimbus-kv/internal/cluster"
	"github.com/elanhuang/nimbus-kv/internal/server"
	"github.com/elanhuang/nimbus-kv/internal/storage"
)

func main() {
	var (
		dataDir = flag.String("data-dir", "./data", "directory for WAL + SSTables")
		port    = flag.Int("port", 7070, "HTTP listen port")
		nodeID  = flag.String("node-id", "", "unique node identifier (defaults to hostname)")
		peers   = flag.String("peers", "", "comma-separated peer addresses for cluster membership")
	)
	flag.Parse()

	id := *nodeID
	if id == "" {
		h, _ := os.Hostname()
		id = h
	}

	eng, err := storage.NewEngine(*dataDir)
	if err != nil {
		log.Fatalf("engine: %v", err)
	}
	defer eng.Close()

	mem := cluster.NewMembership(id)
	mem.Add(id, fmt.Sprintf("localhost:%d", *port))
	if *peers != "" {
		for _, p := range strings.Split(*peers, ",") {
			p = strings.TrimSpace(p)
			if p == "" {
				continue
			}
			mem.Add(p, p)
		}
	}

	srv := server.New(eng, mem)

	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)
	go func() {
		<-sigCh
		log.Println("shutting down…")
		// Engine.Close in the defer above handles fsync + worker shutdown.
		os.Exit(0)
	}()

	addr := fmt.Sprintf(":%d", *port)
	log.Printf("nimbus-kv node=%s listening on %s data=%s", id, addr, *dataDir)
	if err := srv.Start(addr); err != nil {
		log.Fatalf("server: %v", err)
	}
}
