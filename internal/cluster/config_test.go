package cluster

import (
	"slices"
	"testing"
)

func TestParseConfig(t *testing.T) {
	c, err := ParseConfig("b:2", " c:3, a:1 ,b:2,", 64)
	if err != nil {
		t.Fatal(err)
	}
	if c.Self != "b:2" || !slices.Equal(c.Peers, []string{"a:1", "b:2", "c:3"}) || c.VNodes != 64 {
		t.Fatalf("got %+v", c)
	}
}

func TestParseConfigStandalone(t *testing.T) {
	c, err := ParseConfig("127.0.0.1:6380", "", 8)
	if err != nil || !slices.Equal(c.Peers, []string{"127.0.0.1:6380"}) {
		t.Fatalf("got %+v, %v", c, err)
	}
}

func TestBusAddr(t *testing.T) {
	if got := BusAddr("10.0.0.1:6380"); got != "10.0.0.1:16380" {
		t.Fatalf("BusAddr = %q", got)
	}
	if got := BusAddr("[::1]:7000"); got != "[::1]:17000" {
		t.Fatalf("BusAddr = %q", got)
	}
}

func TestParseConfigRejects(t *testing.T) {
	cases := []struct{ self, peers string }{
		{"nohost", ""},
		{":6380", ""},      // other nodes cannot dial an empty host
		{"a:1", "b:2,c:3"}, // self missing
		{"a:1", "a:1,a:1"}, // duplicate
		{"a:1", "a:1,bad"}, // malformed peer
		{"a:60000", ""},    // no room for bus port
	}
	for _, tc := range cases {
		if _, err := ParseConfig(tc.self, tc.peers, 8); err == nil {
			t.Errorf("ParseConfig(%q, %q) = nil error", tc.self, tc.peers)
		}
	}
	if _, err := ParseConfig("a:1", "", 0); err == nil {
		t.Error("vnodes=0 accepted")
	}
}
