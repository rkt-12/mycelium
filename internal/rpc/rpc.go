// Package rpc is the internal node-to-node gRPC API: one node reading and
// writing replicas held by another.
package rpc

import (
	"context"
	"sync"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	pb "github.com/rkt-12/mycelium/internal/rpc/pb/mycelium/v1"
	"github.com/rkt-12/mycelium/internal/store"
)

// Service serves a node's store to its peers.
type Service struct {
	pb.UnimplementedNodeServiceServer
	St *store.Store
}

// NewServer returns a gRPC server exposing st.
func NewServer(st *store.Store) *grpc.Server {
	g := grpc.NewServer()
	pb.RegisterNodeServiceServer(g, &Service{St: st})
	return g
}

func (s *Service) Get(_ context.Context, r *pb.GetRequest) (*pb.GetResponse, error) {
	e, ok := s.St.Raw(r.Key) // tombstones too: the caller compares versions
	if !ok {
		return &pb.GetResponse{}, nil
	}
	return &pb.GetResponse{Found: true, Entry: ToPB(e)}, nil
}

func (s *Service) Apply(_ context.Context, r *pb.ApplyRequest) (*pb.ApplyResponse, error) {
	applied, had := s.St.Apply(r.Key, FromPB(r.Entry))
	return &pb.ApplyResponse{Applied: applied, HadLive: had}, nil
}

func (s *Service) Ping(context.Context, *pb.PingRequest) (*pb.PingResponse, error) {
	return &pb.PingResponse{}, nil
}

func ToPB(e store.Entry) *pb.Entry {
	return &pb.Entry{Value: e.Val, ExpireAtMs: e.ExpireAt, Version: e.Version, Deleted: e.Deleted}
}

func FromPB(e *pb.Entry) store.Entry {
	if e == nil {
		return store.Entry{}
	}
	return store.Entry{Val: e.Value, ExpireAt: e.ExpireAtMs, Version: e.Version, Deleted: e.Deleted}
}

// Clients keeps one gRPC connection per peer. gRPC multiplexes concurrent
// calls over it and reconnects on its own after a peer restarts.
type Clients struct {
	Timeout time.Duration

	mu    sync.Mutex
	conns map[string]*grpc.ClientConn
}

func NewClients(timeout time.Duration) *Clients {
	return &Clients{Timeout: timeout, conns: make(map[string]*grpc.ClientConn)}
}

func (c *Clients) client(addr string) (pb.NodeServiceClient, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	cc, ok := c.conns[addr]
	if !ok {
		var err error
		cc, err = grpc.NewClient(addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
		if err != nil {
			return nil, err
		}
		c.conns[addr] = cc
	}
	return pb.NewNodeServiceClient(cc), nil
}

// Get fetches key's raw entry, tombstone or expired entry included, from
// the node whose bus listens on addr.
func (c *Clients) Get(addr, key string) (store.Entry, bool, error) {
	cl, err := c.client(addr)
	if err != nil {
		return store.Entry{}, false, err
	}
	ctx, cancel := context.WithTimeout(context.Background(), c.Timeout)
	defer cancel()
	r, err := cl.Get(ctx, &pb.GetRequest{Key: key})
	if err != nil {
		return store.Entry{}, false, err
	}
	return FromPB(r.Entry), r.Found, nil
}

// Apply writes key's entry to the node whose bus listens on addr.
func (c *Clients) Apply(addr, key string, e store.Entry) (hadLive bool, err error) {
	cl, err := c.client(addr)
	if err != nil {
		return false, err
	}
	ctx, cancel := context.WithTimeout(context.Background(), c.Timeout)
	defer cancel()
	r, err := cl.Apply(ctx, &pb.ApplyRequest{Key: key, Entry: ToPB(e)})
	if err != nil {
		return false, err
	}
	return r.HadLive, nil
}

// Ping probes the node whose bus listens on addr.
func (c *Clients) Ping(addr string) error {
	cl, err := c.client(addr)
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(context.Background(), c.Timeout)
	defer cancel()
	_, err = cl.Ping(ctx, &pb.PingRequest{})
	return err
}

// Transport lets the failure detector probe nodes by id over the bus.
type Transport struct {
	Clients *Clients
	BusAddr func(node string) string
}

func (t Transport) Ping(node string) error { return t.Clients.Ping(t.BusAddr(node)) }

func (c *Clients) Close() {
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, cc := range c.conns {
		cc.Close()
	}
	c.conns = nil
}
