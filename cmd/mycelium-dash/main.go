// Command mycelium-dash serves a live view of the cluster: the hash ring,
// each node's state and load, and a log of membership changes.
package main

import (
	_ "embed"
	"encoding/json"
	"flag"
	"log"
	"net/http"
	"strings"
	"time"

	"github.com/rkt-12/mycelium/internal/ring"
)

//go:embed index.html
var indexHTML []byte

func main() {
	seeds := flag.String("seeds", "127.0.0.1:6380", "comma-separated node addresses")
	listen := flag.String("listen", ":8080", "HTTP address to serve the dashboard on")
	every := flag.Duration("poll", 500*time.Millisecond, "how often nodes are polled")
	vnodes := flag.Int("vnodes", ring.DefaultVNodes, "must match the nodes' -vnodes")
	flag.Parse()

	p := NewPoller(strings.Split(*seeds, ","), *vnodes, dialCall(*every))
	go func() {
		for {
			p.Poll(time.Now())
			time.Sleep(*every)
		}
	}()

	log.Printf("dashboard on http://localhost%s", *listen)
	log.Fatal(http.ListenAndServe(*listen, handler(p)))
}

func handler(p *Poller) http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /{$}", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		w.Write(indexHTML)
	})
	mux.HandleFunc("GET /api/state", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(p.State())
	})
	return mux
}
