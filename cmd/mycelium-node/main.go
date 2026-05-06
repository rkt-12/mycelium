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

	"github.com/rkt-12/mycelium/internal/server"
	"github.com/rkt-12/mycelium/internal/store"
)

func main() {
	addr := flag.String("addr", "127.0.0.1:6380", "address to serve RESP clients on")
	sweep := flag.Duration("sweep", time.Second, "how often to purge expired keys")
	flag.Parse()

	st := store.New()
	st.StartSweeper(*sweep)
	defer st.Close()

	ln, err := net.Listen("tcp", *addr)
	if err != nil {
		log.Fatalf("listen %s: %v", *addr, err)
	}
	srv := server.New(st)

	sig := make(chan os.Signal, 1)
	signal.Notify(sig, os.Interrupt, syscall.SIGTERM)
	go func() {
		<-sig
		log.Print("shutting down")
		srv.Close()
	}()

	log.Printf("mycelium-node serving on %s", ln.Addr())
	if err := srv.Serve(ln); err != nil {
		log.Fatal(err)
	}
}
