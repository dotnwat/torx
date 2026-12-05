//go:build unix

// The node manifest: the boundary between provisioning and torx.
//
// A manifest describes the nodes a run executes against -- nodes an out-of-band
// provisioner (a static inventory, docker compose, a cloud API) has already
// prepared. torx only consumes a manifest; producing one is outside the
// framework. LoadManifest reads a manifest from a JSON file, and PoolFromManifest
// turns it into a Pool the scheduler allocates from. This is the general form of
// the localhost-only pool the driver builds when no manifest is given.

package torx

import (
	"encoding/json"
	"fmt"
	"os"
)

// Manifest is a set of provisioned nodes for a run.
type Manifest struct {
	Nodes []ManifestNode `json:"nodes"`
}

// ManifestNode describes one node: its identity and role, the address clients
// reach it at, the resources it offers, a working-directory root, and the
// backend that reaches it.
type ManifestNode struct {
	Name      string            `json:"name"`
	Role      string            `json:"role,omitempty"`
	Address   string            `json:"address,omitempty"`
	Resources ManifestResources `json:"resources"`
	Scratch   string            `json:"scratch"`
	Backend   BackendDescriptor `json:"backend"`
	Ports     *PortRange        `json:"ports,omitempty"`
}

// ManifestResources is the JSON form of a node's Resources. Optional quantities
// are pointers so an omitted field stays unspecified rather than becoming zero.
type ManifestResources struct {
	CPUs     *float64 `json:"cpus,omitempty"`
	MemoryMB *int64   `json:"memory_mb,omitempty"`
	Labels   []string `json:"labels,omitempty"`
}

// resources converts the manifest form to the internal Resources.
func (r ManifestResources) resources() Resources {
	res := Resources{Labels: NewLabels(r.Labels...)}
	if r.CPUs != nil {
		res.CPUs = Some(*r.CPUs)
	}
	if r.MemoryMB != nil {
		res.MemoryMB = Some(int(*r.MemoryMB))
	}
	return res
}

// LoadManifest reads and parses a manifest from a JSON file.
func LoadManifest(path string) (Manifest, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return Manifest{}, fmt.Errorf("manifest: read %s: %w", path, err)
	}
	var m Manifest
	if err := json.Unmarshal(data, &m); err != nil {
		return Manifest{}, fmt.Errorf("manifest: parse %s: %w", path, err)
	}
	return m, nil
}

// PoolFromManifest builds a Pool from a manifest. It rejects an empty manifest,
// a node without a name or scratch root, a duplicate name, a backend kind that
// is neither the built-in "local" nor a registered remote kind (a likely
// missing blank import), a node without a port range whose ports cannot be
// found by probing from here (one that is remote, or in a network namespace of
// its own), a port range outside 1 to 65535, and two nodes at one address
// whose port ranges overlap. A node's live backend is built only for the local
// kind: the driver never dials a remote node, so its backend stays nil here
// and the worker rebuilds it from the descriptor.
func PoolFromManifest(m Manifest) (*Pool, error) {
	if len(m.Nodes) == 0 {
		return nil, fmt.Errorf("manifest: no nodes")
	}
	seen := make(map[string]struct{}, len(m.Nodes))
	// The nodes without a range are local ones on the host's network. They
	// share this probe allocator, as localPool's nodes share one: a worker
	// probes for their ports with an allocator of its own, and this one only
	// tells descriptorOf that they have no range.
	probe := NewPortAllocator("")
	// The ranges of the nodes at each address. Nodes at one address share
	// its port space, and a job's worker builds each node a range allocator
	// of its own, so only ranges that do not overlap keep two nodes there
	// from being handed one port.
	type namedRange struct {
		node string
		r    PortRange
	}
	ranges := make(map[string][]namedRange)
	nodes := make([]*Node, len(m.Nodes))
	for i, mn := range m.Nodes {
		if !validComponent(mn.Name) {
			// The name becomes a directory component in the results tree, so a value
			// with a separator or ".."/"." could steer collection outside the run
			// directory. Reject it at load, where the manifest is external input.
			return nil, fmt.Errorf("manifest: node %d has an invalid name %q (must be a single path component)", i, mn.Name)
		}
		if _, dup := seen[mn.Name]; dup {
			return nil, fmt.Errorf("manifest: duplicate node name %q", mn.Name)
		}
		seen[mn.Name] = struct{}{}
		if mn.Scratch == "" {
			return nil, fmt.Errorf("manifest: node %q has no scratch", mn.Name)
		}

		var backend Backend
		switch mn.Backend.Kind {
		case "", "local":
			lb, err := localBackendFrom(mn.Backend)
			if err != nil {
				return nil, fmt.Errorf("manifest: node %q: %w", mn.Name, err)
			}
			backend = lb
		default:
			if _, ok := lookupBackend(mn.Backend.Kind); !ok {
				return nil, fmt.Errorf("manifest: node %q has unknown backend kind %q (is its package blank-imported?)", mn.Name, mn.Backend.Kind)
			}
		}

		if mn.Ports == nil && !probeable(mn.Backend, backend) {
			return nil, fmt.Errorf("manifest: node %q needs \"ports\": only a local node on this host's network can be probed for free ports", mn.Name)
		}
		ports, err := nodeAllocator(probe, mn)
		if err != nil {
			return nil, err
		}
		nodes[i] = NewNode(NodeConfig{
			Name:       mn.Name,
			Role:       mn.Role,
			Addr:       mn.Address,
			Resources:  mn.Resources.resources(),
			Backend:    backend,
			Descriptor: mn.Backend,
			Scratch:    Scratch{Root: mn.Scratch},
			Ports:      ports,
		})
		if r := mn.Ports; r != nil {
			at := nodes[i].Addr()
			for _, o := range ranges[at] {
				if r.Min < o.r.Max && o.r.Min < r.Max {
					return nil, fmt.Errorf("manifest: nodes %q and %q are both at %s, and their port ranges [%d,%d) and [%d,%d) overlap",
						o.node, mn.Name, at, o.r.Min, o.r.Max, r.Min, r.Max)
				}
			}
			ranges[at] = append(ranges[at], namedRange{mn.Name, *r})
		}
	}
	return NewPool(nodes), nil
}

// nodeAllocator returns the port allocator for a node: a range allocator of
// its own when it has a range, and otherwise probe, the allocator of the
// nodes whose ports are found by probing.
func nodeAllocator(probe *PortAllocator, mn ManifestNode) (*PortAllocator, error) {
	if r := mn.Ports; r != nil {
		if r.Min <= 0 || r.Max <= r.Min || r.Max > 65536 {
			return nil, fmt.Errorf("manifest: node %q has an invalid port range [%d,%d): it must hold a port, and ports run from 1 to 65535", mn.Name, r.Min, r.Max)
		}
		return NewRangePortAllocator(r.Min, r.Max), nil
	}
	return probe, nil
}
