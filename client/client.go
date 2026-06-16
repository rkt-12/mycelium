// Package client is a cluster-aware Mycelium client.
//
// It learns the membership with CLUSTER NODES, builds the same hash ring the
// nodes use, and sends each request straight to the key's owner. If that
// node is unreachable (or reports that no replica is), it retries on the
// key's next replica, up to Options.Retries times, and refreshes its view of
// the cluster. Any node can coordinate any key, so the retry needs no
// redirect.
package client

import (
	"bufio"
	"errors"
	"fmt"
	"io"
	"net"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/rkt-12/mycelium/internal/resp"
	"github.com/rkt-12/mycelium/internal/ring"
)

type Options struct {
	// Retries is how many more nodes a failed request is tried on. The
	// zero-failure guarantee assumes 1.
	Retries int
	// Timeout bounds dialing and each request (default 1s).
	Timeout time.Duration
	// RefreshInterval is how often topology is re-read (default 1s).
	RefreshInterval time.Duration
	// VNodes must match the nodes' -vnodes (default ring.DefaultVNodes).
	VNodes int
	// PoolSize caps idle connections kept per node (default 16).
	PoolSize int
}

// ServerError is an error reply from a node, e.g. a syntax error. It is
// returned as is, never retried.
type ServerError string

func (e ServerError) Error() string { return string(e) }

// errUnavailable marks failures worth retrying elsewhere.
var errUnavailable = errors.New("node unavailable")

type conn struct {
	net.Conn
	r *bufio.Reader
}

type Client struct {
	opts  Options
	seeds []string

	mu    sync.RWMutex
	nodes []string
	ring  *ring.Ring
	pools map[string]chan *conn

	retries atomic.Int64
	stop    chan struct{}
	once    sync.Once
}

// New connects to the cluster through any of seeds.
func New(seeds []string, opts Options) (*Client, error) {
	if len(seeds) == 0 {
		return nil, errors.New("client: no seed nodes")
	}
	if opts.Timeout <= 0 {
		opts.Timeout = time.Second
	}
	if opts.RefreshInterval <= 0 {
		opts.RefreshInterval = time.Second
	}
	if opts.VNodes <= 0 {
		opts.VNodes = ring.DefaultVNodes
	}
	if opts.PoolSize <= 0 {
		opts.PoolSize = 16
	}
	c := &Client{opts: opts, seeds: seeds, pools: map[string]chan *conn{}, stop: make(chan struct{})}
	if err := c.Refresh(); err != nil {
		return nil, err
	}
	go c.refreshLoop()
	return c, nil
}

func (c *Client) refreshLoop() {
	t := time.NewTicker(c.opts.RefreshInterval)
	defer t.Stop()
	for {
		select {
		case <-t.C:
			c.Refresh()
		case <-c.stop:
			return
		}
	}
}

// Refresh re-reads the topology from the first node that answers.
func (c *Client) Refresh() error {
	c.mu.RLock()
	candidates := append(slices.Clone(c.nodes), c.seeds...)
	c.mu.RUnlock()
	var lastErr error
	for _, n := range candidates {
		reply, err := c.call(n, "CLUSTER", "NODES")
		if err != nil {
			lastErr = err
			continue
		}
		alive, err := parseNodes(reply)
		if err != nil || len(alive) == 0 {
			lastErr = fmt.Errorf("bad CLUSTER NODES from %s: %v", n, err)
			continue
		}
		c.mu.Lock()
		if !slices.Equal(alive, c.nodes) {
			c.nodes, c.ring = alive, ring.New(alive, c.opts.VNodes)
		}
		c.mu.Unlock()
		return nil
	}
	return fmt.Errorf("client: no seed reachable: %w", lastErr)
}

// NodeInfo is one line of CLUSTER NODES: a node as its peer sees it.
type NodeInfo struct {
	Addr        string
	State       string // alive, suspect or dead
	Incarnation uint64
}

// ParseClusterNodes decodes a raw CLUSTER NODES reply.
func ParseClusterNodes(reply []byte) ([]NodeInfo, error) {
	r := bufio.NewReader(strings.NewReader(string(reply)))
	head, err := r.ReadString('\n')
	if err != nil || !strings.HasPrefix(head, "*") {
		return nil, fmt.Errorf("unexpected reply %q", reply)
	}
	n, err := strconv.Atoi(strings.TrimSpace(head[1:]))
	if err != nil {
		return nil, err
	}
	out := make([]NodeInfo, 0, n)
	for i := 0; i < n; i++ {
		line, err := readBulk(r)
		if err != nil {
			return nil, err
		}
		f := strings.Fields(line)
		if len(f) != 3 {
			return nil, fmt.Errorf("bad CLUSTER NODES line %q", line)
		}
		inc, err := strconv.ParseUint(f[2], 10, 64)
		if err != nil {
			return nil, fmt.Errorf("bad incarnation in %q", line)
		}
		out = append(out, NodeInfo{f[0], f[1], inc})
	}
	return out, nil
}

// parseNodes returns the non-dead nodes of a CLUSTER NODES reply, sorted.
func parseNodes(reply []byte) ([]string, error) {
	infos, err := ParseClusterNodes(reply)
	if err != nil {
		return nil, err
	}
	var alive []string
	for _, ni := range infos {
		if ni.State != "dead" {
			alive = append(alive, ni.Addr)
		}
	}
	slices.Sort(alive)
	return alive, nil
}

// Nodes returns the live nodes the client currently routes to.
func (c *Client) Nodes() []string {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return slices.Clone(c.nodes)
}

// Retries returns how many requests needed a retry so far.
func (c *Client) Retries() int64 { return c.retries.Load() }

// Get returns key's value and whether it exists.
func (c *Client) Get(key string) (string, bool, error) {
	reply, err := c.do(key, "GET", key)
	if err != nil {
		return "", false, err
	}
	if string(reply) == "$-1\r\n" {
		return "", false, nil
	}
	v, err := readBulk(bufio.NewReader(strings.NewReader(string(reply))))
	return v, err == nil, err
}

// Set stores key; ttl <= 0 means no expiry.
func (c *Client) Set(key, val string, ttl time.Duration) error {
	args := []string{"SET", key, val}
	if ttl > 0 {
		args = append(args, "PX", strconv.FormatInt(max(ttl.Milliseconds(), 1), 10))
	}
	reply, err := c.do(key, args...)
	if err == nil && string(reply) != "+OK\r\n" {
		err = fmt.Errorf("unexpected reply %q", reply)
	}
	return err
}

// Del deletes key and reports whether it existed. A retried DEL may report
// false for a key the first attempt deleted.
func (c *Client) Del(key string) (bool, error) {
	reply, err := c.do(key, "DEL", key)
	if err != nil {
		return false, err
	}
	return string(reply) == ":1\r\n", nil
}

// Do sends one command to a specific node, without routing or retries, and
// returns the raw RESP reply. For admin tools such as the dashboard.
func (c *Client) Do(node string, args ...string) ([]byte, error) {
	return c.call(node, args...)
}

// do sends a single-key command to the key's owner, then to its next
// replicas, until one answers or the retry budget is spent.
func (c *Client) do(key string, args ...string) ([]byte, error) {
	targets := c.targets(key, 1+c.opts.Retries)
	var lastErr error
	for i, node := range targets {
		if i > 0 {
			c.retries.Add(1)
			go c.Refresh()
		}
		reply, err := c.call(node, args...)
		if err == nil {
			return reply, nil
		}
		lastErr = err
		if !errors.Is(err, errUnavailable) {
			return nil, err
		}
	}
	return nil, lastErr
}

// targets lists up to n distinct nodes to try for key, owner first.
func (c *Client) targets(key string, n int) []string {
	c.mu.RLock()
	defer c.mu.RUnlock()
	if c.ring == nil {
		return c.seeds[:min(n, len(c.seeds))]
	}
	return c.ring.Replicas(key, n)
}

// call sends one command to node and returns the raw reply. Network
// failures and "no replica reachable" replies wrap errUnavailable.
func (c *Client) call(node string, args ...string) ([]byte, error) {
	cn, err := c.get(node)
	if err != nil {
		return nil, fmt.Errorf("%w: %s: %v", errUnavailable, node, err)
	}
	bargs := make([][]byte, len(args))
	for i, a := range args {
		bargs[i] = []byte(a)
	}
	cn.SetDeadline(time.Now().Add(c.opts.Timeout))
	if err := resp.WriteCommand(cn, bargs); err != nil {
		cn.Close()
		return nil, fmt.Errorf("%w: %s: %v", errUnavailable, node, err)
	}
	reply, err := resp.ReadReply(cn.r)
	if err != nil {
		cn.Close() // stream may be half-read
		return nil, fmt.Errorf("%w: %s: %v", errUnavailable, node, err)
	}
	c.put(node, cn)
	if len(reply) > 0 && reply[0] == '-' {
		msg := strings.TrimSpace(string(reply[1:]))
		if strings.Contains(msg, "no replica of the key is reachable") {
			return nil, fmt.Errorf("%w: %s: %s", errUnavailable, node, msg)
		}
		return nil, ServerError(msg)
	}
	return reply, nil
}

func (c *Client) get(node string) (*conn, error) {
	c.mu.Lock()
	p := c.pools[node]
	if p == nil {
		p = make(chan *conn, c.opts.PoolSize)
		c.pools[node] = p
	}
	c.mu.Unlock()
	select {
	case cn := <-p:
		return cn, nil
	default:
	}
	nc, err := net.DialTimeout("tcp", node, c.opts.Timeout)
	if err != nil {
		return nil, err
	}
	return &conn{nc, bufio.NewReader(nc)}, nil
}

func (c *Client) put(node string, cn *conn) {
	c.mu.RLock()
	p := c.pools[node]
	c.mu.RUnlock()
	select {
	case p <- cn:
	default:
		cn.Close()
	}
}

// Close stops topology refresh and closes idle connections.
func (c *Client) Close() {
	c.once.Do(func() { close(c.stop) })
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, p := range c.pools {
	drain:
		for {
			select {
			case cn := <-p:
				cn.Close()
			default:
				break drain
			}
		}
	}
}

func readBulk(r *bufio.Reader) (string, error) {
	head, err := r.ReadString('\n')
	if err != nil || !strings.HasPrefix(head, "$") {
		return "", fmt.Errorf("expected bulk string, got %q", head)
	}
	n, err := strconv.Atoi(strings.TrimSpace(head[1:]))
	if err != nil || n < 0 {
		return "", fmt.Errorf("bad bulk length %q", head)
	}
	buf := make([]byte, n+2)
	if _, err := io.ReadFull(r, buf); err != nil {
		return "", err
	}
	return string(buf[:n]), nil
}
