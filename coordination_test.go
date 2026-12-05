package torx

import (
	"errors"
	"testing"
)

func TestPortAllocatorHost(t *testing.T) {
	if got := NewPortAllocator("").Host(); got != "127.0.0.1" {
		t.Errorf("empty host = %q, want 127.0.0.1", got)
	}
	if got := NewPortAllocator("10.0.0.5").Host(); got != "10.0.0.5" {
		t.Errorf("host = %q, want 10.0.0.5", got)
	}
	if got := (&PortAllocator{}).Host(); got != "127.0.0.1" {
		t.Errorf("zero-value host = %q, want 127.0.0.1", got)
	}
}

func TestPortAllocatorDistinctAndRelease(t *testing.T) {
	isolatePortLeases(t)
	a := NewPortAllocator("")
	seen := map[int]bool{}
	var ports []int
	for range 5 {
		p, err := a.Allocate()
		if err != nil {
			t.Fatalf("Allocate: %v", err)
		}
		if p <= 0 {
			t.Errorf("port = %d, want > 0", p)
		}
		if seen[p] {
			t.Errorf("port %d handed out twice", p)
		}
		seen[p] = true
		ports = append(ports, p)
	}
	if len(a.leased) != 5 {
		t.Errorf("leased = %d, want 5", len(a.leased))
	}

	a.Release(ports[0])
	if len(a.leased) != 4 {
		t.Errorf("after release, leased = %d, want 4", len(a.leased))
	}

	a.Release(999999) // not leased: no-op
	if len(a.leased) != 4 {
		t.Errorf("after no-op release, leased = %d, want 4", len(a.leased))
	}
}

func TestPortAllocatorExhaustion(t *testing.T) {
	isolatePortLeases(t)
	pinProbe(t, 5000)

	a := NewPortAllocator("")
	if _, err := a.Allocate(); err != nil {
		t.Fatalf("first Allocate: %v", err)
	}
	// The only port the probe ever offers is now leased, so the next
	// allocation cannot find a fresh one.
	_, err := a.Allocate()
	if !errors.Is(err, ErrAllocation) {
		t.Errorf("exhausted Allocate err = %v, want ErrAllocation", err)
	}
}

func TestPortAllocatorProbeError(t *testing.T) {
	orig := probeFreePort
	defer func() { probeFreePort = orig }()
	boom := errors.New("listen failed")
	probeFreePort = func(string) (int, error) { return 0, boom }

	_, err := NewPortAllocator("").Allocate()
	if !errors.Is(err, ErrAllocation) {
		t.Errorf("Allocate err = %v, want wraps ErrAllocation", err)
	}
	if !errors.Is(err, boom) {
		t.Errorf("Allocate err = %v, want wraps the probe error", err)
	}
}

func TestPortAllocatorBoundedProbes(t *testing.T) {
	isolatePortLeases(t)
	orig := probeFreePort
	defer func() { probeFreePort = orig }()
	var probes int
	probeFreePort = func(host string) (int, error) {
		probes++
		return orig(host)
	}

	const n = 300
	a := NewPortAllocator("")
	seen := make(map[int]struct{}, n)
	for i := range n {
		p, err := a.Allocate()
		if err != nil {
			t.Fatalf("Allocate %d: %v", i, err)
		}
		if _, dup := seen[p]; dup {
			t.Fatalf("port %d handed out twice", p)
		}
		seen[p] = struct{}{}
	}

	// OS ephemeral rotation should make each allocation cost ~1 probe, so the
	// total stays near n. A quadratic scan past every leased port would need
	// roughly n*n/2 probes; the generous bound below still catches that.
	if probes > 3*n {
		t.Errorf("used %d probes for %d ports, want <= %d (O(1) per allocation)", probes, n, 3*n)
	}
}

func TestScratch(t *testing.T) {
	s := MakeScratch("/var/lib/torx", "node-0")
	if s.Root != "/var/lib/torx/node-0" {
		t.Errorf("Root = %q, want /var/lib/torx/node-0", s.Root)
	}
	if got := s.Sub("data", "redpanda.log"); got != "/var/lib/torx/node-0/data/redpanda.log" {
		t.Errorf("Sub = %q, want /var/lib/torx/node-0/data/redpanda.log", got)
	}
	if got := s.Sub(); got != "/var/lib/torx/node-0" {
		t.Errorf("Sub() = %q, want the root", got)
	}
}

func TestMakeScratchDisjoint(t *testing.T) {
	a := MakeScratch("/scratch", "node-0")
	b := MakeScratch("/scratch", "node-1")
	if a.Root == b.Root {
		t.Errorf("distinct keys produced the same root %q", a.Root)
	}
}

func TestMakeScratchInvalidKeyPanics(t *testing.T) {
	for _, key := range []string{"", "a/b", "/abs", "trailing/", ".", ".."} {
		t.Run(key, func(t *testing.T) {
			defer func() {
				if recover() == nil {
					t.Errorf("MakeScratch(base, %q) did not panic", key)
				}
			}()
			MakeScratch("/base", key)
		})
	}
}

func TestRangePortAllocator(t *testing.T) {
	// Range mode hands out ascending, distinct ports without probing.
	a := NewRangePortAllocator(30000, 30003)
	for _, want := range []int{30000, 30001, 30002} {
		if got, err := a.Allocate(); err != nil || got != want {
			t.Fatalf("Allocate = (%d, %v), want (%d, nil)", got, err, want)
		}
	}
	// The range is exhausted.
	if _, err := a.Allocate(); err == nil {
		t.Error("expected an exhaustion error when the range is used up")
	}
	// A released port is handed out again.
	a.Release(30001)
	if got, err := a.Allocate(); err != nil || got != 30001 {
		t.Errorf("after release, Allocate = (%d, %v), want (30001, nil)", got, err)
	}
	// Range reports the interval; a probe allocator does not.
	if lo, hi, ranged := a.Range(); !ranged || lo != 30000 || hi != 30003 {
		t.Errorf("Range = (%d, %d, %v), want (30000, 30003, true)", lo, hi, ranged)
	}
	if _, _, ranged := NewPortAllocator("").Range(); ranged {
		t.Error("a probe allocator should not report a range")
	}
}

// TestRangePortAllocatorTakesTurns releases a port and leases again: the
// port released is not the next one handed out, as it was when the lowest
// free port was, but comes round once the ports after it have.
func TestRangePortAllocatorTakesTurns(t *testing.T) {
	a := NewRangePortAllocator(30000, 30003)
	p, err := a.Allocate()
	if err != nil || p != 30000 {
		t.Fatalf("Allocate = (%d, %v), want (30000, nil)", p, err)
	}
	a.Release(p)
	for _, want := range []int{30001, 30002, 30000} {
		if got, err := a.Allocate(); err != nil || got != want {
			t.Fatalf("Allocate = (%d, %v), want (%d, nil)", got, err, want)
		}
	}
}

// TestRangePortAllocatorWithNoPort builds range allocators whose ranges hold
// no port: each reports its range, as descriptorOf sends it, and fails
// every Allocate, where it used to probe the loopback as if it had no range
// at all. So does a worker's node given such a range on the wire.
func TestRangePortAllocatorWithNoPort(t *testing.T) {
	isolatePortLeases(t)
	orig := probeFreePort
	t.Cleanup(func() { probeFreePort = orig })
	probeFreePort = func(host string) (int, error) {
		t.Errorf("probed %s for a range allocator", host)
		return orig(host)
	}
	for _, r := range []PortRange{{Min: 5000, Max: 5000}, {Min: 6000, Max: 5000}, {}} {
		a := NewRangePortAllocator(r.Min, r.Max)
		if lo, hi, ranged := a.Range(); !ranged || lo != r.Min || hi != r.Max {
			t.Errorf("Range = (%d, %d, %v), want (%d, %d, true)", lo, hi, ranged, r.Min, r.Max)
		}
		if p, err := a.Allocate(); !errors.Is(err, ErrAllocation) {
			t.Errorf("[%d,%d): Allocate = (%d, %v), want ErrAllocation", r.Min, r.Max, p, err)
		}
	}
	nodes, err := buildNodes([]NodeDescriptor{{Name: "n", Scratch: "/x", Backend: BackendDescriptor{Kind: "local"}, Ports: &PortRange{Min: 5000, Max: 5000}}})
	if err != nil {
		t.Fatal(err)
	}
	if p, err := nodes[0].AllocatePort(); !errors.Is(err, ErrAllocation) {
		t.Errorf("node with range [5000,5000): AllocatePort = (%d, %v), want ErrAllocation", p, err)
	}
}
