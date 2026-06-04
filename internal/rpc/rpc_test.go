package rpc

import (
	"fmt"
	"net"
	"testing"
	"time"

	"github.com/rkt-12/mycelium/internal/membership"
	"github.com/rkt-12/mycelium/internal/store"
)

func serve(t *testing.T) (string, *store.Store) {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	st := store.New()
	g := NewServer(st, fixedGossip{})
	go g.Serve(ln)
	t.Cleanup(g.Stop)
	return ln.Addr().String(), st
}

func TestApplyAndGet(t *testing.T) {
	addr, st := serve(t)
	c := NewClients(time.Second)
	defer c.Close()

	in := store.Entry{Val: []byte("v"), ExpireAt: st.Now() + 60_000, Version: 7}
	if had, err := c.Apply(addr, "k", in); err != nil || had {
		t.Fatalf("Apply = %v, %v", had, err)
	}
	got, found, err := c.Get(addr, "k")
	if err != nil || !found {
		t.Fatalf("Get = %v, %v", found, err)
	}
	if string(got.Val) != "v" || got.ExpireAt != in.ExpireAt || got.Version != 7 {
		t.Fatalf("Get returned %+v, want %+v", got, in)
	}
	// The write landed in the remote node's store.
	if e, ok := st.Lookup("k"); !ok || e.Version != 7 {
		t.Fatalf("store holds %+v, %v", e, ok)
	}
	if had, _ := c.Apply(addr, "k", store.Entry{Deleted: true, Version: 8}); !had {
		t.Fatal("delete did not report the live value")
	}
	// Get returns the tombstone so callers can compare versions.
	if e, found, _ := c.Get(addr, "k"); !found || !e.Deleted || e.Version != 8 {
		t.Fatalf("Get after delete = %+v, %v; want tombstone v8", e, found)
	}
}

func TestUnreachablePeerFailsFast(t *testing.T) {
	ln, _ := net.Listen("tcp", "127.0.0.1:0")
	addr := ln.Addr().String()
	ln.Close()
	c := NewClients(200 * time.Millisecond)
	defer c.Close()
	start := time.Now()
	if _, _, err := c.Get(addr, "k"); err == nil {
		t.Fatal("Get from dead peer succeeded")
	}
	if time.Since(start) > 2*time.Second {
		t.Fatal("timeout not enforced")
	}
}

func TestEntryConversion(t *testing.T) {
	e := store.Entry{Val: []byte("x"), ExpireAt: 5, Version: 9, Deleted: true}
	got := FromPB(ToPB(e))
	if string(got.Val) != "x" || got.ExpireAt != 5 || got.Version != 9 || !got.Deleted {
		t.Fatalf("round trip = %+v", got)
	}
	if z := FromPB(nil); z.Val != nil || z.Version != 0 || z.Deleted {
		t.Fatal("nil entry should convert to zero value")
	}
}

// fixedGossip answers every probe with one known member.
type fixedGossip struct{}

var peerB = membership.Member{Addr: "b:1", State: membership.Suspect, Incarnation: 42}

func (fixedGossip) HandlePing([]membership.Member) []membership.Member {
	return []membership.Member{peerB}
}

func (fixedGossip) HandlePingReq(target string, _ []membership.Member) (bool, []membership.Member) {
	return target == "b:1", []membership.Member{peerB}
}

func TestPingAndPingReqCarryGossip(t *testing.T) {
	addr, _ := serve(t)
	c := NewClients(time.Second)
	defer c.Close()
	tr := Transport{Clients: c, BusAddr: func(string) string { return addr }}

	reply, err := tr.Ping("node-a", []membership.Member{{Addr: "a:1", State: membership.Dead, Incarnation: 7}})
	if err != nil || len(reply) != 1 || reply[0] != peerB {
		t.Fatalf("Ping = %+v, %v", reply, err)
	}
	ack, reply, err := tr.PingReq("node-a", "b:1", nil)
	if err != nil || !ack || reply[0] != peerB {
		t.Fatalf("PingReq = %v, %+v, %v", ack, reply, err)
	}
	if ack, _, _ := tr.PingReq("node-a", "c:1", nil); ack {
		t.Fatal("PingReq acked an unreachable target")
	}
}

func TestMemberConversionRoundTrip(t *testing.T) {
	in := []membership.Member{
		{Addr: "a:1", State: membership.Alive, Incarnation: 1},
		{Addr: "b:1", State: membership.Suspect, Incarnation: 2},
		{Addr: "c:1", State: membership.Dead, Incarnation: 3},
	}
	out := membersFromPB(membersToPB(in))
	if len(out) != 3 || out[0] != in[0] || out[1] != in[1] || out[2] != in[2] {
		t.Fatalf("round trip = %+v", out)
	}
}

func TestTransferStreamsWithLastWriteWins(t *testing.T) {
	addr, st := serve(t)
	c := NewClients(time.Second)
	defer c.Close()
	st.Apply("held", store.Entry{Val: []byte("newer"), Version: 100})

	items := []Item{{Key: "held", Entry: store.Entry{Val: []byte("older"), Version: 1}}}
	for i := 0; i < 2500; i++ {
		items = append(items, Item{Key: fmt.Sprint("k", i), Entry: store.Entry{Val: []byte("v"), Version: 1}})
	}
	applied, err := c.Transfer(addr, items)
	if err != nil || applied != 2500 {
		t.Fatalf("Transfer = %d, %v; want 2500 applied", applied, err)
	}
	if e, _ := st.Lookup("held"); string(e.Val) != "newer" {
		t.Fatal("transfer overwrote a newer local write")
	}
	if st.Len() != 2501 {
		t.Fatalf("store has %d keys", st.Len())
	}
}
