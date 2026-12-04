//go:build unix

// Node: a logical execution target.
//
// A Node bundles a Backend (the transport that runs commands and moves files)
// with the per-node coordination a service needs: a scratch directory, a port
// allocator that keeps clear of the ports other nodes on the same host hold,
// the node's resource capacity and labels, a role, and a logical name.
// Services bind to Nodes and drive them through the promoted Backend methods,
// never touching the transport directly. On a single host, nodes stay
// disjoint through their separate scratch roots and the host's port leases.

package torx

import (
	"fmt"
	"net"
)

// Node is a logical execution target: a Backend plus per-node coordination. Its
// identity and resources are fixed at construction, so a Node is safe for the
// concurrent use that fanning out across nodes implies.
type Node struct {
	// Backend is embedded so a Node exposes the transport's methods (Exec,
	// WriteFile, Signal, ...) directly.
	Backend

	name       string
	role       string
	addr       string
	resources  Resources
	scratch    Scratch
	ports      *PortAllocator
	descriptor BackendDescriptor
}

// NodeConfig describes how to build a Node. Backend is the live transport for
// in-process use; Descriptor is the serializable recipe the driver hands a
// worker so it can rebuild that transport (see descriptorOf). Addr is the node's
// reachable address, defaulting to the backend host and then the loopback. Ports
// hands out the node's ports; nodes co-located on one host may share one, and
// a probe allocator's leases keep its ports apart from every other's on the
// host either way.
type NodeConfig struct {
	Name       string
	Role       string
	Addr       string
	Resources  Resources
	Backend    Backend
	Descriptor BackendDescriptor
	Scratch    Scratch
	Ports      *PortAllocator
}

// NewNode builds a Node from cfg.
func NewNode(cfg NodeConfig) *Node {
	return &Node{
		Backend:    cfg.Backend,
		name:       cfg.Name,
		role:       cfg.Role,
		addr:       cfg.Addr,
		resources:  cfg.Resources,
		scratch:    cfg.Scratch,
		ports:      cfg.Ports,
		descriptor: cfg.Descriptor,
	}
}

// Name is the node's logical identity.
func (n *Node) Name() string { return n.name }

// Role is the node's human-facing role, or "" if unset.
func (n *Node) Role() string { return n.role }

// defaultNodeAddr is the reachable address assumed when a node specifies none,
// matching the single-host case where everything runs on the loopback.
const defaultNodeAddr = "127.0.0.1"

// Addr is the address at which the node is reachable -- what a service binds and
// advertises to clients. It falls back to the backend's host and finally to the
// loopback, so a single-host run needs no explicit address.
func (n *Node) Addr() string {
	switch {
	case n.addr != "":
		return n.addr
	case n.descriptor.Host != "":
		return n.descriptor.Host
	default:
		return defaultNodeAddr
	}
}

// CallerAddr is the address of the calling process on its route to the
// node: where the node reaches a server the job runs itself, in the worker
// -- an object store the system under test keeps its data in, or a stand-in
// for a service it calls out to. On the loopback that is the loopback; in
// the -netns lab it is the lab's bridge; for a remote node it is the
// address of whichever of this host's interfaces faces the node. The
// address is the kernel's choice of route, and nothing is sent to find it.
func (n *Node) CallerAddr() (string, error) {
	conn, err := net.Dial("udp", net.JoinHostPort(n.Addr(), "9"))
	if err != nil {
		return "", fmt.Errorf("torx: no route to %s at %s: %w", n.name, n.Addr(), err)
	}
	defer func() { _ = conn.Close() }()
	return conn.LocalAddr().(*net.UDPAddr).IP.String(), nil
}

// Resources is the node's capacity.
func (n *Node) Resources() Resources { return n.resources }

// Scratch is the node's working-directory root.
func (n *Node) Scratch() Scratch { return n.scratch }

// ServiceScratch derives a disjoint working-directory root for a service on this
// node. key must be a single path component (see MakeScratch).
func (n *Node) ServiceScratch(key string) Scratch {
	return MakeScratch(n.scratch.Root, key)
}

// AllocatePort leases a free TCP port from the node's allocator. A port found
// by probing is leased across the host, so no other node there is handed it
// until it is released. A node built without an allocator -- one with no
// port range whose ports cannot be probed from here -- has no port to give,
// and AllocatePort fails with ErrAllocation.
func (n *Node) AllocatePort() (int, error) {
	if n.ports == nil {
		return 0, Wrap(ErrAllocation, "coordination: allocate port",
			fmt.Errorf("node %s has no port range, and its ports cannot be found by probing from here", n.name))
	}
	return n.ports.Allocate()
}

// ReleasePort returns a previously leased port to the node's allocator, which
// ends its lease. On a node without an allocator it does nothing.
func (n *Node) ReleasePort(port int) {
	if n.ports != nil {
		n.ports.Release(port)
	}
}
