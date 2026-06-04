// Package rpc is the internal node-to-node gRPC API: one node reading and
// writing replicas held by another.
package rpc

import (
	"context"
	"io"
	"sync"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/backoff"
	"google.golang.org/grpc/credentials/insecure"

	"github.com/rkt-12/mycelium/internal/membership"
	pb "github.com/rkt-12/mycelium/internal/rpc/pb/mycelium/v1"
	"github.com/rkt-12/mycelium/internal/store"
)

// Gossiper is the failure detector's side of the Ping and PingReq RPCs.
type Gossiper interface {
	HandlePing(gossip []membership.Member) []membership.Member
	HandlePingReq(target string, gossip []membership.Member) (bool, []membership.Member)
}

// Service serves a node's store and failure detector to its peers.
type Service struct {
	pb.UnimplementedNodeServiceServer
	St     *store.Store
	Gossip Gossiper
}

// NewServer returns a gRPC server exposing st and g.
func NewServer(st *store.Store, g Gossiper) *grpc.Server {
	srv := grpc.NewServer()
	pb.RegisterNodeServiceServer(srv, &Service{St: st, Gossip: g})
	return srv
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

func (s *Service) Transfer(stream grpc.ClientStreamingServer[pb.TransferRequest, pb.TransferResponse]) error {
	var applied int64
	for {
		r, err := stream.Recv()
		if err == io.EOF {
			return stream.SendAndClose(&pb.TransferResponse{Applied: applied})
		}
		if err != nil {
			return err
		}
		if ok, _ := s.St.Apply(r.Key, FromPB(r.Entry)); ok {
			applied++
		}
	}
}

func (s *Service) Ping(_ context.Context, r *pb.PingRequest) (*pb.PingResponse, error) {
	return &pb.PingResponse{Gossip: membersToPB(s.Gossip.HandlePing(membersFromPB(r.Gossip)))}, nil
}

func (s *Service) PingReq(_ context.Context, r *pb.PingReqRequest) (*pb.PingReqResponse, error) {
	ack, g := s.Gossip.HandlePingReq(r.Target, membersFromPB(r.Gossip))
	return &pb.PingReqResponse{Ack: ack, Gossip: membersToPB(g)}, nil
}

func membersToPB(ms []membership.Member) []*pb.Member {
	out := make([]*pb.Member, len(ms))
	for i, m := range ms {
		// MemberState shifts by one: proto reserves 0 for UNSPECIFIED.
		out[i] = &pb.Member{Addr: m.Addr, State: pb.MemberState(m.State + 1), Incarnation: m.Incarnation}
	}
	return out
}

// membersFromPB drops entries with an unknown state rather than guess.
func membersFromPB(ms []*pb.Member) []membership.Member {
	out := make([]membership.Member, 0, len(ms))
	for _, m := range ms {
		if m.State < pb.MemberState_MEMBER_STATE_ALIVE || m.State > pb.MemberState_MEMBER_STATE_DEAD || m.Addr == "" {
			continue
		}
		out = append(out, membership.Member{Addr: m.Addr, State: membership.State(m.State - 1), Incarnation: m.Incarnation})
	}
	return out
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
		cc, err = grpc.NewClient(addr,
			grpc.WithTransportCredentials(insecure.NewCredentials()),
			// gRPC's default reconnect backoff (1s growing to 2m) fails every
			// call fast with a stale error while it waits, so a peer that was
			// briefly down, or not yet up at boot, looks dead long after it is
			// back. Keep retries tight.
			grpc.WithConnectParams(grpc.ConnectParams{
				Backoff:           backoff.Config{BaseDelay: 20 * time.Millisecond, Multiplier: 1.6, Jitter: 0.2, MaxDelay: 200 * time.Millisecond},
				MinConnectTimeout: c.Timeout,
			}))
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

// Item is one key and its entry, as streamed by Transfer.
type Item struct {
	Key   string
	Entry store.Entry
}

// Transfer streams items to the node whose bus listens on addr and returns
// how many it stored. The deadline grows with the batch.
func (c *Clients) Transfer(addr string, items []Item) (int64, error) {
	cl, err := c.client(addr)
	if err != nil {
		return 0, err
	}
	ctx, cancel := context.WithTimeout(context.Background(), c.Timeout*time.Duration(1+len(items)/1000))
	defer cancel()
	stream, err := cl.Transfer(ctx)
	if err != nil {
		return 0, err
	}
	for _, it := range items {
		if err := stream.Send(&pb.TransferRequest{Key: it.Key, Entry: ToPB(it.Entry)}); err != nil {
			return 0, err
		}
	}
	r, err := stream.CloseAndRecv()
	if err != nil {
		return 0, err
	}
	return r.Applied, nil
}

// Ping probes the node whose bus listens on addr, exchanging gossip.
func (c *Clients) Ping(addr string, gossip []membership.Member) ([]membership.Member, error) {
	cl, err := c.client(addr)
	if err != nil {
		return nil, err
	}
	ctx, cancel := context.WithTimeout(context.Background(), c.Timeout)
	defer cancel()
	r, err := cl.Ping(ctx, &pb.PingRequest{Gossip: membersToPB(gossip)})
	if err != nil {
		return nil, err
	}
	return membersFromPB(r.Gossip), nil
}

// PingReq asks the node at addr to probe target for us.
func (c *Clients) PingReq(addr, target string, gossip []membership.Member) (bool, []membership.Member, error) {
	cl, err := c.client(addr)
	if err != nil {
		return false, nil, err
	}
	// The helper needs time for its own ping to target.
	ctx, cancel := context.WithTimeout(context.Background(), 2*c.Timeout)
	defer cancel()
	r, err := cl.PingReq(ctx, &pb.PingReqRequest{Target: target, Gossip: membersToPB(gossip)})
	if err != nil {
		return false, nil, err
	}
	return r.Ack, membersFromPB(r.Gossip), nil
}

// Transport lets the failure detector reach nodes by id over the bus.
type Transport struct {
	Clients *Clients
	BusAddr func(node string) string
}

func (t Transport) Ping(node string, g []membership.Member) ([]membership.Member, error) {
	return t.Clients.Ping(t.BusAddr(node), g)
}

func (t Transport) PingReq(via, target string, g []membership.Member) (bool, []membership.Member, error) {
	return t.Clients.PingReq(t.BusAddr(via), target, g)
}

func (c *Clients) Close() {
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, cc := range c.conns {
		cc.Close()
	}
	c.conns = nil
}
