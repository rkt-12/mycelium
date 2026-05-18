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
	"github.com/rkt-12/mycelium/internal/ring"
	"github.com/rkt-12/mycelium/internal/rpc"
	"github.com/rkt-12/mycelium/internal/server"
	"github.com/rkt-12/mycelium/internal/store"
)

func main() {
	addr := flag.String("addr", "127.0.0.1:6380", "address to serve on; also this node's id in -peers")
	peers := flag.String("peers", "", "comma-separated addresses of all cluster nodes, including this one")
	vnodes := flag.Int("vnodes", ring.DefaultVNodes, "virtual nodes per member on the hash ring")
	timeout := flag.Duration("peer-timeout", 500*time.Millisecond, "dial and reply timeout for forwarded requests")
	sweep := flag.Duration("sweep", time.Second, "how often to purge expired keys")
	flag.Parse()

	cfg, err := cluster.ParseConfig(*addr, *peers, *vnodes)
	if err != nil {
		log.Fatalf("config: %v", err)
	}

	st := store.New()
	st.StartSweeper(*sweep)
	defer st.Close()

	ln, err := net.Listen("tcp", cfg.Self)
	if err != nil {
		log.Fatalf("listen %s: %v", cfg.Self, err)
	}
	busLn, err := net.Listen("tcp", cluster.BusAddr(cfg.Self))
	if err != nil {
		log.Fatalf("listen bus: %v", err)
	}
	bus := rpc.NewServer(st)
	go bus.Serve(busLn)
	defer bus.Stop()

	peerPool := cluster.NewPeers(*timeout)
	defer peerPool.Close()
	srv := server.New(st, &server.Cluster{
		Self:  cfg.Self,
		Ring:  ring.New(cfg.Peers, cfg.VNodes),
		Peers: peerPool,
	})

	sig := make(chan os.Signal, 1)
	signal.Notify(sig, os.Interrupt, syscall.SIGTERM)
	go func() {
		<-sig
		log.Print("shutting down")
		srv.Close()
	}()

	log.Printf("mycelium-node %s serving, cluster of %d: %v", cfg.Self, len(cfg.Peers), cfg.Peers)
	if err := srv.Serve(ln); err != nil {
		log.Fatal(err)
	}
}
