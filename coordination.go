//go:build unix

// Coordination primitives for work co-located on a single host.
//
// PortAllocator hands out distinct free TCP ports and remembers them, so
// multiple services or nodes sharing a host never pick the same one; a port
// it finds by probing is leased across the host as well (see portlease.go),
// so that the allocators of other workers and other runs there do not hand
// it out either. Scratch computes per-node / per-service working-directory
// paths in process; creating the directories happens on the node through its
// backend.

package torx

import (
	"errors"
	"fmt"
	"net"
	"path"
	"strings"
	"sync"
)

const (
	maxPortAttempts = 100
	defaultPortHost = "127.0.0.1"
)

// PortAllocator hands out distinct free TCP ports and tracks them so a port is
// never handed out twice. It is safe for concurrent use. It works one of two
// ways: by probing (a bind to port 0 on its host) or by leasing from a fixed
// range.
//
// A port found by probing is leased across the host until it is released: no
// other probe allocator hands it out meanwhile, whether in this process or in
// another torx process on the host that shares this one's temporary
// directory, such as another worker of a run with -parallel, or another run.
// The lease is a lock on a file under $TMPDIR/torx/ports, which the kernel
// drops when the process ends. An allocator that becomes unreachable with
// ports still leased may lose them sooner, when the garbage collector closes
// their files. A port leased from a range takes no host lease: a range is the
// port space of a node of its own, in a network namespace of its own or on
// another host, and a node belongs to one job at a time.
//
// Either way there is an unavoidable race between returning a port and a
// service binding it -- a process that takes no lease, such as one binding
// port 0 itself, could claim it first -- so callers confirm the service came
// up with a readiness check.
//
// Probing suits local work on the host's own network, where torx can bind on
// the host. Range leasing suits a node whose port space torx neither shares
// nor can probe from here: a remote node, or one in a network namespace of
// its own.
type PortAllocator struct {
	host     string
	ranged   bool // leases from [rangeMin, rangeMax) rather than probing
	rangeMin int
	rangeMax int
	mu       sync.Mutex
	next     int                // where the next scan of the range starts
	leased   map[int]*portLease // nil for a port leased from a range
}

// NewPortAllocator returns an allocator that finds free ports on host by probing
// a bind to port 0. An empty host defaults to 127.0.0.1.
func NewPortAllocator(host string) *PortAllocator {
	return &PortAllocator{host: host}
}

// NewRangePortAllocator returns an allocator that hands out ports from the
// half-open range [lo, hi) without probing, for a node whose port space torx
// cannot probe from here. A range with no port in it fails every Allocate.
// The caller's readiness check closes the bind race exactly as for the probe
// allocator.
func NewRangePortAllocator(lo, hi int) *PortAllocator {
	return &PortAllocator{ranged: true, rangeMin: lo, rangeMax: hi, next: lo}
}

// PortRange bounds the TCP ports a node's allocator hands out, as the half-open
// interval [Min, Max). It is how a manifest and the wire describe the port
// space of a node whose free ports cannot be found by probing from here: a
// remote node's, or that of a local node in a network namespace of its own.
// Such a node must have one. An absent range means probe for free ports
// instead, which only a local node on the host's own network can be.
type PortRange struct {
	Min int `json:"min"`
	Max int `json:"max"`
}

// probeable reports whether a node's free ports can be found by probing from
// this host, which is so only of a local node on the host's own network: a
// remote node's ports are its host's, and a local node in a network namespace
// of its own has a port space of its own. d is the node's backend descriptor
// and b its backend, which is nil for a remote node in the driver, since the
// driver never builds one.
func probeable(d BackendDescriptor, b Backend) bool {
	if d.Kind != "" && d.Kind != "local" {
		return false
	}
	lb, ok := b.(LocalBackend)
	return ok && lb.NetNS == ""
}

// Host returns the host this allocator probes.
func (a *PortAllocator) Host() string {
	if a.host == "" {
		return defaultPortHost
	}
	return a.host
}

// Allocate returns a free TCP port this allocator has not already handed out,
// and, when it probes, one no other allocator on the host holds the lease on.
// It returns an error wrapping ErrAllocation if it cannot find one within
// maxPortAttempts probes -- a fail-safe (such as an exhausted ephemeral range)
// rather than an unbounded loop -- or cannot take the lease, because the
// directory of the host's leases cannot be made or written.
func (a *PortAllocator) Allocate() (int, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.ranged {
		return a.allocateFromRange()
	}
	return a.allocateByProbe()
}

// allocateByProbe finds a free port by binding to port 0 on the host, skipping
// any it has already handed out and any another allocator on the host holds,
// and leases it across the host. The caller holds a.mu.
func (a *PortAllocator) allocateByProbe() (int, error) {
	refused := 0
	for range maxPortAttempts {
		port, err := probeFreePort(a.Host())
		if err != nil {
			return 0, Wrap(ErrAllocation, "coordination: allocate port", err)
		}
		// A handed-out port stays free at the OS level until its service binds
		// it, so a probe can legitimately return one that is still leased, by
		// this allocator or another; skip it so the port is never handed out
		// twice. Port rotation makes this rare, so the loop almost always exits
		// on its first iteration.
		if _, taken := a.leased[port]; taken {
			continue
		}
		l, err := acquirePortLease(port)
		if errors.Is(err, errPortLeased) {
			refused++
			continue
		}
		if err != nil {
			return 0, Wrap(ErrAllocation, "coordination: allocate port", err)
		}
		a.lease(port, l)
		return port, nil
	}
	err := fmt.Errorf("no free port on %s after %d attempts", a.Host(), maxPortAttempts)
	if refused > 0 {
		err = fmt.Errorf("%w, %d of them on ports leased by another allocator", err, refused)
	}
	return 0, Wrap(ErrAllocation, "coordination: allocate port", err)
}

// allocateFromRange hands out the range in turn: the first free port from the
// one after the last it handed out, going round to rangeMin past the end. A
// port just released is so not the next one handed out, as it would be if
// the lowest free port were, but comes round again only after the ports
// after it, which gives a connection its service left in TIME_WAIT time to
// clear: a server that binds without SO_REUSEADDR cannot bind a port with
// one. The caller holds a.mu.
func (a *PortAllocator) allocateFromRange() (int, error) {
	n := a.rangeMax - a.rangeMin
	if n <= 0 {
		return 0, Wrap(ErrAllocation, "coordination: allocate port",
			fmt.Errorf("port range [%d,%d) holds no port", a.rangeMin, a.rangeMax))
	}
	for i := range n {
		p := a.rangeMin + (a.next-a.rangeMin+i)%n
		if _, taken := a.leased[p]; !taken {
			a.lease(p, nil)
			a.next = p + 1
			if a.next == a.rangeMax {
				a.next = a.rangeMin
			}
			return p, nil
		}
	}
	return 0, Wrap(ErrAllocation, "coordination: allocate port",
		fmt.Errorf("no free port in range [%d,%d)", a.rangeMin, a.rangeMax))
}

// lease records port as handed out, with its lease on the host, which is nil
// for a port from a range. The caller holds a.mu.
func (a *PortAllocator) lease(port int, l *portLease) {
	if a.leased == nil {
		a.leased = make(map[int]*portLease)
	}
	a.leased[port] = l
}

// Range returns the allocator's lease range and whether it is in range mode.
func (a *PortAllocator) Range() (lo, hi int, ranged bool) {
	if a.ranged {
		return a.rangeMin, a.rangeMax, true
	}
	return 0, 0, false
}

// Release returns a port to the allocator so it may be handed out again, and
// gives up its lease on the host. Releasing a port that was not leased is a
// no-op.
func (a *PortAllocator) Release(port int) {
	a.mu.Lock()
	defer a.mu.Unlock()
	if l := a.leased[port]; l != nil {
		l.release()
	}
	delete(a.leased, port)
}

// releaseAll gives up every port the allocator still holds, as a worker does
// once its job is over.
func (a *PortAllocator) releaseAll() {
	a.mu.Lock()
	defer a.mu.Unlock()
	for port, l := range a.leased {
		if l != nil {
			l.release()
		}
		delete(a.leased, port)
	}
}

// probeFreePort asks the OS for an unused TCP port on host via a bind to port
// 0. Closing the listener frees the port immediately -- an unconnected listener
// does not enter TIME_WAIT -- yet the next bind(0) returns a different port,
// because the kernel selects from ip_local_port_range at a rotating, randomized
// offset rather than re-offering the one just freed. That rotation is why
// Allocate almost always succeeds on its first probe, making n allocations cost
// O(n) probes rather than O(n^2). It is a variable so tests can exercise the
// exhaustion and error paths without real network access.
var probeFreePort = func(host string) (int, error) {
	l, err := net.Listen("tcp", net.JoinHostPort(host, "0"))
	if err != nil {
		return 0, err
	}
	defer l.Close()
	return l.Addr().(*net.TCPAddr).Port, nil
}

// Scratch is a working-directory root on a node, with a helper to derive paths
// beneath it. Paths use forward slashes (the node is treated as POSIX) and are
// computed in process; nothing is created on the local filesystem.
type Scratch struct {
	Root string
}

// Sub returns the path to a file or directory beneath this scratch root.
func (s Scratch) Sub(parts ...string) string {
	return path.Join(append([]string{s.Root}, parts...)...)
}

// validComponent reports whether s is safe to use as a single path component: a
// non-empty name that is neither "." nor ".." and contains no separator, so
// joining it beneath a root cannot escape that root. It is the shared check for
// every framework identifier that becomes a directory name -- scratch keys, node
// and service names, artifact names -- since all of them are eventually joined
// into a scratch or results path.
func validComponent(s string) bool {
	return s != "" && s != "." && s != ".." && !strings.Contains(s, "/")
}

// MakeScratch mints a scratch root base/key for a node or service. key must be a
// single, non-traversal path component (see validComponent) so that co-located
// work lands in disjoint, predictable directories beneath base. MakeScratch
// panics otherwise: keys are framework-generated identifiers, so a bad one is a
// programming error. The traversal check matters because the resulting root is
// later handed to a recursive remove during cleanup -- MakeScratch(base, "..")
// returning base's parent must never happen.
func MakeScratch(base, key string) Scratch {
	if !validComponent(key) {
		panic(fmt.Sprintf("torx: scratch key must be a single non-traversal path component: %q", key))
	}
	return Scratch{Root: path.Join(base, key)}
}
