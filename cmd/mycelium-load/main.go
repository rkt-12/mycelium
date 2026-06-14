// Command mycelium-load runs a verified read/write workload against a
// cluster and exits non-zero if any request failed after retries.
package main

import (
	"flag"
	"fmt"
	"log"
	"os"
	"strings"
	"time"

	"github.com/rkt-12/mycelium/client"
	"github.com/rkt-12/mycelium/internal/loadgen"
	"github.com/rkt-12/mycelium/internal/ring"
)

func main() {
	seeds := flag.String("seeds", "127.0.0.1:6380", "comma-separated node addresses to discover the cluster from")
	retries := flag.Int("retries", 1, "retries per request on another node")
	timeout := flag.Duration("timeout", time.Second, "per-request timeout")
	workers := flag.Int("workers", 32, "concurrent workers")
	keys := flag.Int("keys", 10000, "distinct keys")
	readRatio := flag.Float64("read-ratio", 0.8, "fraction of operations that are reads")
	duration := flag.Duration("duration", 30*time.Second, "how long to run")
	report := flag.Duration("report", time.Second, "progress line interval")
	vnodes := flag.Int("vnodes", ring.DefaultVNodes, "must match the nodes' -vnodes")
	flag.Parse()

	var c *client.Client
	var err error
	for attempt := 0; attempt < 30; attempt++ { // nodes may still be booting
		c, err = client.New(strings.Split(*seeds, ","), client.Options{
			Retries: *retries, Timeout: *timeout, RefreshInterval: 500 * time.Millisecond, VNodes: *vnodes,
		})
		if err == nil {
			break
		}
		time.Sleep(time.Second)
	}
	if err != nil {
		log.Fatalf("connect: %v", err)
	}
	defer c.Close()

	sum, err := loadgen.Run(c, loadgen.Config{
		Workers: *workers, Keys: *keys, ReadRatio: *readRatio,
		Duration: *duration, Report: *report, Out: os.Stdout,
	})
	if err != nil {
		log.Fatal(err)
	}
	fmt.Println(sum)
	if sum.Errors > 0 {
		fmt.Println("FAILED: first error:", sum.FirstError)
		os.Exit(1)
	}
}
