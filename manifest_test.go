package torx

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func init() {
	// A registered non-local backend kind, so remote-node manifests can be
	// exercised without linking a real remote backend.
	RegisterBackend("manifest-remote", func(BackendDescriptor) (Backend, error) { return LocalBackend{}, nil })
}

func TestLoadManifest(t *testing.T) {
	path := filepath.Join(t.TempDir(), "pool.json")
	doc := `{
	  "nodes": [
	    {"name": "n0", "scratch": "/var/tmp/torx/n0",
	     "resources": {"cpus": 4, "memory_mb": 8192, "labels": ["ssd"]},
	     "backend": {"kind": "local"}},
	    {"name": "n1", "role": "client", "address": "10.0.0.9", "scratch": "/var/tmp/torx/n1",
	     "backend": {"kind": "manifest-remote", "host": "10.0.0.9"}}
	  ]
	}`
	if err := os.WriteFile(path, []byte(doc), 0o644); err != nil {
		t.Fatal(err)
	}
	m, err := LoadManifest(path)
	if err != nil {
		t.Fatalf("LoadManifest: %v", err)
	}
	if len(m.Nodes) != 2 {
		t.Fatalf("nodes = %d, want 2", len(m.Nodes))
	}
	if m.Nodes[0].Name != "n0" || m.Nodes[1].Address != "10.0.0.9" || m.Nodes[1].Backend.Kind != "manifest-remote" {
		t.Errorf("parsed manifest = %+v", m.Nodes)
	}
}

func TestManifestResourcesConversion(t *testing.T) {
	cpus := 4.0
	mem := int64(8192)
	got := ManifestResources{CPUs: &cpus, MemoryMB: &mem, Labels: []string{"ssd", "bare-metal"}}.resources()
	if c, ok := got.CPUs.Get(); !ok || c != 4 {
		t.Errorf("CPUs = (%v, %v), want (4, true)", c, ok)
	}
	if mmb, ok := got.MemoryMB.Get(); !ok || mmb != 8192 {
		t.Errorf("MemoryMB = (%v, %v), want (8192, true)", mmb, ok)
	}
	if !got.Labels.Has("ssd") || !got.Labels.Has("bare-metal") {
		t.Errorf("labels = %v, want ssd + bare-metal", got.Labels)
	}
	// An omitted quantity stays unspecified rather than becoming zero.
	if _, ok := (ManifestResources{}).resources().CPUs.Get(); ok {
		t.Errorf("omitted CPUs should be unset")
	}
}

func manifestNode(name, kind string, labels ...string) ManifestNode {
	return ManifestNode{
		Name:      name,
		Scratch:   "/var/tmp/torx/" + name,
		Resources: ManifestResources{Labels: labels},
		Backend:   BackendDescriptor{Kind: kind},
	}
}

func TestPoolFromManifest(t *testing.T) {
	pool, err := PoolFromManifest(Manifest{Nodes: []ManifestNode{
		manifestNode("n0", "local"),
		manifestNode("n1", "local"),
	}})
	if err != nil {
		t.Fatalf("PoolFromManifest: %v", err)
	}
	if pool.Size() != 2 {
		t.Errorf("pool size = %d, want 2", pool.Size())
	}
}

func TestPoolFromManifestHeterogeneous(t *testing.T) {
	pool, err := PoolFromManifest(Manifest{Nodes: []ManifestNode{
		manifestNode("plain", "local"),
		manifestNode("fast", "local", "ssd"),
	}})
	if err != nil {
		t.Fatalf("PoolFromManifest: %v", err)
	}
	// A spec requiring the ssd label must land on the labeled node.
	sub, err := pool.Allocate(Homogeneous(1, NodeSpec{Required: Resources{Labels: NewLabels("ssd")}}))
	if err != nil {
		t.Fatalf("allocate ssd: %v", err)
	}
	if sub.Nodes()[0].Name() != "fast" {
		t.Errorf("ssd spec matched %q, want fast", sub.Nodes()[0].Name())
	}
}

func TestPoolFromManifestRemoteKind(t *testing.T) {
	pool, err := PoolFromManifest(Manifest{Nodes: []ManifestNode{{
		Name:    "r0",
		Address: "10.0.0.9",
		Scratch: "/var/tmp/torx/r0",
		Backend: BackendDescriptor{Kind: "manifest-remote", Host: "10.0.0.9"},
		Ports:   &PortRange{Min: 30000, Max: 31000},
	}}})
	if err != nil {
		t.Fatalf("PoolFromManifest: %v", err)
	}
	sub, err := pool.Allocate(Homogeneous(1, NodeSpec{}))
	if err != nil {
		t.Fatalf("allocate: %v", err)
	}
	// The remote recipe, reachable address, and port range round-trip through
	// the node.
	d := descriptorOf(sub.Nodes()[0])
	if d.Backend.Kind != "manifest-remote" || d.Backend.Host != "10.0.0.9" || d.Address != "10.0.0.9" {
		t.Errorf("descriptor = %+v, want the remote recipe and address", d)
	}
	if d.Ports == nil || *d.Ports != (PortRange{Min: 30000, Max: 31000}) {
		t.Errorf("descriptor ports = %+v, want the node's range [30000,31000)", d.Ports)
	}
}

// TestPoolFromManifestNeedsPortsWhereItCannotProbe loads nodes without a
// port range: a local node on the host's network is probed for its ports,
// and a remote node or a local one in a network namespace of its own, whose
// ports a probe on this host says nothing about, is refused.
func TestPoolFromManifestNeedsPortsWhereItCannotProbe(t *testing.T) {
	netns := BackendDescriptor{Kind: "local", Config: json.RawMessage(`{"netns": "/proc/1/ns/net"}`)}
	for _, mn := range []ManifestNode{
		{Name: "remote", Address: "203.0.113.7", Scratch: "/s", Backend: BackendDescriptor{Kind: "manifest-remote", Host: "203.0.113.7"}},
		{Name: "netns", Scratch: "/s", Backend: netns},
	} {
		_, err := PoolFromManifest(Manifest{Nodes: []ManifestNode{mn}})
		if err == nil || !strings.Contains(err.Error(), `needs "ports"`) {
			t.Errorf("node %s without ports: err = %v, want it refused for want of ports", mn.Name, err)
		}
		mn.Ports = &PortRange{Min: 30000, Max: 31000}
		if _, err := PoolFromManifest(Manifest{Nodes: []ManifestNode{mn}}); err != nil {
			t.Errorf("node %s with ports: %v", mn.Name, err)
		}
	}

	pool, err := PoolFromManifest(Manifest{Nodes: []ManifestNode{manifestNode("local", "local"), manifestNode("plain", "")}})
	if err != nil {
		t.Fatalf("local nodes without ports: %v", err)
	}
	sub, err := pool.Allocate(Homogeneous(2, NodeSpec{}))
	if err != nil {
		t.Fatal(err)
	}
	for _, n := range sub.Nodes() {
		if d := descriptorOf(n); d.Ports != nil {
			t.Errorf("local node %s went on the wire with ports %+v, want none, for the worker to probe", n.Name(), d.Ports)
		}
	}
}

func TestPoolFromManifestUnknownKind(t *testing.T) {
	_, err := PoolFromManifest(Manifest{Nodes: []ManifestNode{{
		Name: "x", Scratch: "/s", Backend: BackendDescriptor{Kind: "nope"},
	}}})
	if err == nil {
		t.Fatal("expected an error for an unregistered backend kind")
	}
}

func TestPoolFromManifestErrors(t *testing.T) {
	cases := map[string]Manifest{
		"no nodes":        {},
		"missing name":    {Nodes: []ManifestNode{{Scratch: "/s", Backend: BackendDescriptor{Kind: "local"}}}},
		"traversal name":  {Nodes: []ManifestNode{{Name: "../escape", Scratch: "/s", Backend: BackendDescriptor{Kind: "local"}}}},
		"separator name":  {Nodes: []ManifestNode{{Name: "a/b", Scratch: "/s", Backend: BackendDescriptor{Kind: "local"}}}},
		"missing scratch": {Nodes: []ManifestNode{{Name: "n", Backend: BackendDescriptor{Kind: "local"}}}},
		"duplicate name": {Nodes: []ManifestNode{
			{Name: "dup", Scratch: "/a", Backend: BackendDescriptor{Kind: "local"}},
			{Name: "dup", Scratch: "/b", Backend: BackendDescriptor{Kind: "local"}},
		}},
	}
	for name, m := range cases {
		if _, err := PoolFromManifest(m); err == nil {
			t.Errorf("%s: expected an error", name)
		}
	}
}

func TestPoolFromManifestPorts(t *testing.T) {
	pool, err := PoolFromManifest(Manifest{Nodes: []ManifestNode{{
		Name:    "r0",
		Scratch: "/var/tmp/torx/r0",
		Backend: BackendDescriptor{Kind: "local"},
		Ports:   &PortRange{Min: 45000, Max: 45010},
	}}})
	if err != nil {
		t.Fatalf("PoolFromManifest: %v", err)
	}
	sub, err := pool.Allocate(Homogeneous(1, NodeSpec{}))
	if err != nil {
		t.Fatalf("allocate: %v", err)
	}
	if p, err := sub.Nodes()[0].AllocatePort(); err != nil || p < 45000 || p >= 45010 {
		t.Errorf("allocated port = (%d, %v), want it in [45000,45010)", p, err)
	}
}

func TestPoolFromManifestBadPortRange(t *testing.T) {
	for _, r := range []PortRange{
		{Min: 50000, Max: 40000}, // max <= min
		{Min: 40000, Max: 40000}, // empty
		{Min: 0, Max: 10},        // port 0 is no port
		{Min: 65535, Max: 70000}, // runs past the last port, 65535
	} {
		_, err := PoolFromManifest(Manifest{Nodes: []ManifestNode{{
			Name: "r0", Scratch: "/s", Backend: BackendDescriptor{Kind: "local"}, Ports: &r,
		}}})
		if err == nil {
			t.Errorf("port range [%d,%d) was accepted", r.Min, r.Max)
		}
	}
	// The range may end at the last port.
	if _, err := PoolFromManifest(Manifest{Nodes: []ManifestNode{{
		Name: "r0", Scratch: "/s", Backend: BackendDescriptor{Kind: "local"}, Ports: &PortRange{Min: 65000, Max: 65536},
	}}}); err != nil {
		t.Errorf("port range [65000,65536): %v", err)
	}
}

// TestPoolFromManifestOverlappingRangesAtOneAddress loads nodes with port
// ranges: nodes at one address share its port space, and a worker leases
// each node's ports from a range allocator of its own, so ranges that
// overlap there would hand two nodes one port and are refused. The same
// range at different addresses, as in the tutorial's container nodes, is
// fine.
func TestPoolFromManifestOverlappingRangesAtOneAddress(t *testing.T) {
	node := func(name, address, host string, lo, hi int) ManifestNode {
		return ManifestNode{Name: name, Address: address, Scratch: "/s", Ports: &PortRange{Min: lo, Max: hi},
			Backend: BackendDescriptor{Kind: "manifest-remote", Host: host}}
	}
	for name, c := range map[string]struct {
		nodes []ManifestNode
		ok    bool
	}{
		"one range at one address": {[]ManifestNode{
			node("a", "10.0.0.5", "", 30000, 31000), node("b", "10.0.0.5", "", 30000, 31000)}, false},
		"ranges that overlap at one address": {[]ManifestNode{
			node("a", "10.0.0.5", "", 30000, 31000), node("b", "10.0.0.5", "", 30999, 32000)}, false},
		"one address, one by the backend's host": {[]ManifestNode{
			node("a", "10.0.0.5", "", 30000, 31000), node("b", "", "10.0.0.5", 30500, 30600)}, false},
		"ranges that meet at one address": {[]ManifestNode{
			node("a", "10.0.0.5", "", 30000, 31000), node("b", "10.0.0.5", "", 31000, 32000)}, true},
		"one range at different addresses": {[]ManifestNode{
			node("a", "10.0.0.5", "", 30000, 31000), node("b", "10.0.0.6", "", 30000, 31000)}, true},
	} {
		_, err := PoolFromManifest(Manifest{Nodes: c.nodes})
		switch {
		case c.ok && err != nil:
			t.Errorf("%s: %v", name, err)
		case !c.ok && (err == nil || !strings.Contains(err.Error(), "overlap")):
			t.Errorf("%s: err = %v, want the ranges refused as overlapping", name, err)
		}
	}
}
