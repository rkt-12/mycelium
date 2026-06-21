// Command mycelium-node runs one cache node.
package main

import (
	"flag"
	"log"
	"net"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/rkt-12/mycelium/internal/cluster"
	"github.com/rkt-12/mycelium/internal/membership"
	"github.com/rkt-12/mycelium/internal/ring"
	"github.com/rkt-12/mycelium/internal/rpc"
	"github.com/rkt-12/mycelium/internal/server"
	"github.com/rkt-12/mycelium/internal/store"
)

func main() {
	addr := flag.String("addr", "127.0.0.1:6380", "client address; also this node's id in -peers. The node bus listens on port+10000")
	peers := flag.String("peers", "", "comma-separated addresses of all cluster nodes, including this one")
	vnodes := flag.Int("vnodes", ring.DefaultVNodes, "virtual nodes per member on the hash ring")
	replicas := flag.Int("replicas", 2, "copies of every key, including the owner's")
	timeout := flag.Duration("peer-timeout", 500*time.Millisecond, "timeout for calls to other nodes")
	probe := flag.Duration("probe-interval", 200*time.Millisecond, "how often peers are probed for liveness")
	suspectFor := flag.Duration("suspect-timeout", time.Second, "how long a suspected peer has to refute before it is declared dead")
	handoff := flag.Duration("handoff-window", 10*time.Second, "after a ring change, how long reads also ask the previous replicas")
	cleanup := flag.Duration("cleanup-interval", 5*time.Second, "how often keys this node no longer replicates are handed off")
	hintEvery := flag.Duration("hint-interval", 500*time.Millisecond, "how often writes missed by unreachable replicas are replayed")
	maxMB := flag.Int64("max-memory-mb", 0, "approximate memory cap for keys and values in MB; 0 = none")
	eviction := flag.String("eviction", "lru", "what to evict over the cap: lru, lfu or none")
	consistency := flag.String("consistency", "eventual", "eventual (any replica serves) or quorum (majority reads and writes)")
	sweep := flag.Duration("sweep", time.Second, "how often to purge expired keys")
	flag.Parse()

	cfg, err := cluster.ParseConfig(*addr, *peers, *vnodes)
	if err != nil {
		log.Fatalf("config: %v", err)
	}
	if *consistency != "eventual" && *consistency != "quorum" {
		log.Fatalf("config: -consistency must be eventual or quorum, got %q", *consistency)
	}
	if *replicas < 1 {
		log.Fatalf("config: replicas must be at least 1, got %d", *replicas)
	}

	st := store.New()
	st.MaxBytes = *maxMB << 20
	switch *eviction {
	case "lru":
		st.Policy = store.LRU
	case "lfu":
		st.Policy = store.LFU
	case "none":
	default:
		log.Fatalf("config: -eviction must be lru, lfu or none, got %q", *eviction)
	}
	if *maxMB < 0 {
		log.Fatalf("config: -max-memory-mb must not be negative")
	}
	st.StartSweeper(*sweep)
	defer st.Close()

	// Bus first: once the client port accepts connections, the node is fully up.
	busLn, err := net.Listen("tcp", cluster.BusAddr(cfg.Self))
	if err != nil {
		log.Fatalf("listen bus: %v", err)
	}
	ln, err := net.Listen("tcp", cfg.Self)
	if err != nil {
		log.Fatalf("listen %s: %v", cfg.Self, err)
	}
	clients := rpc.NewClients(*timeout)
	defer clients.Close()
	members := membership.New(cfg.Self, cfg.Peers,
		rpc.Transport{Clients: clients, BusAddr: cluster.BusAddr},
		membership.Config{Interval: *probe, SuspectTimeout: *suspectFor})

	srv := server.New(st, &server.Cluster{
		Self:     cfg.Self,
		Ring:     ring.New(cfg.Peers, cfg.VNodes),
		VNodes:   cfg.VNodes,
		Replicas: *replicas,
		Bus:      clients,
		BusAddr:  cluster.BusAddr,

		HandoffWindow:   *handoff,
		HintInterval:    *hintEvery,
		Members:         members.Members,
		CleanupInterval: *cleanup,
		Quorum:          *consistency == "quorum",
	})
	members.OnChange(func(alive []string) {
		log.Printf("membership changed, ring now: %v", alive)
		srv.SetMembers(alive)
	})

	bus := rpc.NewServer(st, members)
	go bus.Serve(busLn)
	defer bus.Stop()
	members.Start()
	defer members.Stop()

	sig := make(chan os.Signal, 1)
	signal.Notify(sig, os.Interrupt, syscall.SIGTERM)
	go func() {
		<-sig
		log.Print("shutting down")
		srv.Close()
	}()

	log.Printf("mycelium-node %s serving, %d replicas, cluster of %d: %v", cfg.Self, *replicas, len(cfg.Peers), cfg.Peers)
	if err := srv.Serve(ln); err != nil {
		log.Fatal(err)
	}
}
