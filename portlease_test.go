package torx

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"
)

// isolatePortLeases gives the test a lease directory of its own, under a
// temporary directory of its own, so that the ports it leases, pinned ones
// above all, do not clash with those of another torx process on the host,
// such as a run of these tests in another checkout, and leave no file
// behind there.
func isolatePortLeases(t *testing.T) {
	t.Helper()
	t.Setenv("TMPDIR", t.TempDir())
}

// pinProbe has every probe for a free port offer port until the test ends,
// as the kernel may while a port it offered before has not been bound.
func pinProbe(t *testing.T, port int) {
	t.Helper()
	orig := probeFreePort
	t.Cleanup(func() { probeFreePort = orig })
	probeFreePort = func(string) (int, error) { return port, nil }
}

// leaseFiles returns the names of the files in the host's lease directory.
func leaseFiles(t *testing.T) []string {
	t.Helper()
	entries, err := os.ReadDir(portLeasesDir())
	if errors.Is(err, fs.ErrNotExist) {
		return nil
	}
	if err != nil {
		t.Fatal(err)
	}
	names := make([]string, len(entries))
	for i, e := range entries {
		names[i] = e.Name()
	}
	return names
}

// TestPortLeaseKeepsAllocatorsApart has the kernel offer two allocators
// the same port, as it may while the first one's service has not bound it
// yet: the second is refused the port until the first lets it go.
func TestPortLeaseKeepsAllocatorsApart(t *testing.T) {
	isolatePortLeases(t)
	const port = 40123
	pinProbe(t, port)

	a, b := NewPortAllocator(""), NewPortAllocator("")
	if p, err := a.Allocate(); err != nil || p != port {
		t.Fatalf("first allocator: Allocate = (%d, %v), want (%d, nil)", p, err, port)
	}
	p, err := b.Allocate()
	if err == nil {
		t.Fatalf("the second allocator was handed port %d, which the first holds", p)
	}
	if !errors.Is(err, ErrAllocation) || !strings.Contains(err.Error(), "leased by another allocator") {
		t.Fatalf("second allocator: err = %v, want ErrAllocation saying the port is leased", err)
	}

	a.Release(port)
	if p, err := b.Allocate(); err != nil || p != port {
		t.Fatalf("once the first released it, Allocate = (%d, %v), want (%d, nil)", p, err, port)
	}
	b.Release(port)
}

// TestPortLeaseFileLastsAsLongAsTheLease checks that a lease's file is there
// while the port is held and gone once it is released, by Release or by
// releaseAll.
func TestPortLeaseFileLastsAsLongAsTheLease(t *testing.T) {
	isolatePortLeases(t)
	a := NewPortAllocator("")
	var ports []string
	for range 3 {
		p, err := a.Allocate()
		if err != nil {
			t.Fatal(err)
		}
		ports = append(ports, strconv.Itoa(p))
	}
	slices.Sort(ports)
	if got := leaseFiles(t); !slices.Equal(got, ports) {
		t.Fatalf("lease files %v, want one for each port held, %v", got, ports)
	}

	p, _ := strconv.Atoi(ports[0])
	a.Release(p)
	if got := leaseFiles(t); !slices.Equal(got, ports[1:]) {
		t.Fatalf("after releasing %d, lease files %v, want %v", p, got, ports[1:])
	}
	a.releaseAll()
	if got := leaseFiles(t); len(got) != 0 {
		t.Fatalf("after releaseAll, lease files %v are left", got)
	}
	if len(a.leased) != 0 {
		t.Fatalf("after releaseAll, the allocator still holds %d ports", len(a.leased))
	}
}

// leaseHolderEnv, set to a port, has the test binary lease that port, say
// so on its standard output, and wait to be killed (see TestMain).
const leaseHolderEnv = "TORX_TEST_LEASE_HOLDER"

// holdPortLease is the test binary run with leaseHolderEnv set.
func holdPortLease(port string) int {
	p, err := strconv.Atoi(port)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 2
	}
	l, err := acquirePortLease(p)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 1
	}
	fmt.Println("leased")
	time.Sleep(time.Minute)
	l.release()
	return 1
}

// TestPortLeaseOfAKilledProcessIsTakenOver leases a port in another process
// and kills it with SIGKILL, so that it cannot let the port go: the kernel
// drops its lock with it, and the next allocator offered the port takes
// over the file it left.
func TestPortLeaseOfAKilledProcessIsTakenOver(t *testing.T) {
	isolatePortLeases(t)
	const port = 40124
	pinProbe(t, port)

	holder := exec.Command(os.Args[0])
	holder.Env = append(os.Environ(), leaseHolderEnv+"="+strconv.Itoa(port))
	holder.Stderr = os.Stderr
	out, err := holder.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err := holder.Start(); err != nil {
		t.Fatal(err)
	}
	defer func() { _ = holder.Process.Kill(); _ = holder.Wait() }()
	if line, err := bufio.NewReader(out).ReadString('\n'); line != "leased\n" {
		t.Fatalf("the holder said %q (%v), want it to have leased port %d", line, err, port)
	}

	if p, err := NewPortAllocator("").Allocate(); err == nil {
		t.Fatalf("handed port %d, which another process holds", p)
	}

	if err := holder.Process.Kill(); err != nil {
		t.Fatal(err)
	}
	_ = holder.Wait()
	if got := leaseFiles(t); !slices.Equal(got, []string{strconv.Itoa(port)}) {
		t.Fatalf("lease files %v, want the killed holder's, %d, left behind", got, port)
	}
	a := NewPortAllocator("")
	if p, err := a.Allocate(); err != nil || p != port {
		t.Fatalf("after the holder was killed, Allocate = (%d, %v), want (%d, nil)", p, err, port)
	}
	a.Release(port)
	if got := leaseFiles(t); len(got) != 0 {
		t.Fatalf("lease files %v left once the port taken over was released", got)
	}
}

// TestReapPortLeasesRemovesOnlyFilesNoOneHolds reaps a directory with a
// lease that is held, the file of one no one holds, and a file that is not
// a lease: only the second goes.
func TestReapPortLeasesRemovesOnlyFilesNoOneHolds(t *testing.T) {
	isolatePortLeases(t)
	held, err := acquirePortLease(40125)
	if err != nil {
		t.Fatal(err)
	}
	defer held.release()
	dir := portLeasesDir()
	stale := filepath.Join(dir, "40126")
	other := filepath.Join(dir, "notes")
	for _, f := range []string{stale, other} {
		if err := os.WriteFile(f, nil, 0o644); err != nil {
			t.Fatal(err)
		}
	}

	reapPortLeases()
	if got, want := leaseFiles(t), []string{"40125", "notes"}; !slices.Equal(got, want) {
		t.Fatalf("after the reap, files %v, want %v", got, want)
	}
	if _, err := acquirePortLease(40125); !errors.Is(err, errPortLeased) {
		t.Fatalf("after the reap, taking the held lease gave %v, want errPortLeased", err)
	}
}

// TestPortLeaseWithNoDirectoryFailsTheAllocation points the temporary
// directory at a file, where no lease can be made: the allocation fails,
// rather than hand out a port no other allocator would know was taken.
func TestPortLeaseWithNoDirectoryFailsTheAllocation(t *testing.T) {
	notDir := filepath.Join(t.TempDir(), "file")
	if err := os.WriteFile(notDir, nil, 0o644); err != nil {
		t.Fatal(err)
	}
	t.Setenv("TMPDIR", notDir)
	_, err := NewPortAllocator("").Allocate()
	if !errors.Is(err, ErrAllocation) || !strings.Contains(err.Error(), notDir) {
		t.Fatalf("Allocate err = %v, want ErrAllocation naming %s", err, notDir)
	}
}

// TestPortLeasesKeepConcurrentAllocatorsApart has allocators probe the real
// kernel all at once, each standing for a worker and holding ports it has
// not bound, as starting services do, and checks that no port is ever held
// by two. Without leases, the kernel offered one allocator a port another
// held in about one trial in eight at this size.
func TestPortLeasesKeepConcurrentAllocatorsApart(t *testing.T) {
	isolatePortLeases(t)
	const workers, ports, trials = 8, 6, 200
	for trial := range trials {
		allocs := make([]*PortAllocator, workers)
		held := make([][]int, workers)
		errs := make([]error, workers)
		var wg sync.WaitGroup
		for w := range allocs {
			allocs[w] = NewPortAllocator("")
			wg.Go(func() {
				for range ports {
					p, err := allocs[w].Allocate()
					if err != nil {
						errs[w] = err
						return
					}
					held[w] = append(held[w], p)
				}
			})
		}
		wg.Wait()
		if err := errors.Join(errs...); err != nil {
			t.Fatal(err)
		}
		holder := map[int]int{}
		for w, ps := range held {
			for _, p := range ps {
				if other, ok := holder[p]; ok {
					t.Fatalf("trial %d: port %d was held by allocators %d and %d at once", trial, p, other, w)
				}
				holder[p] = w
			}
		}
		for _, a := range allocs {
			a.releaseAll()
		}
	}
	if got := leaseFiles(t); len(got) != 0 {
		t.Fatalf("%d lease files left once every allocator released, among them %v", len(got), got[:min(len(got), 5)])
	}
}

func init() {
	Register("ptest.hold", func() Job { return &pHoldJob{} })
}

// pHoldJob leases ports on its node and holds them, unbound, for a while,
// as a service does between choosing its ports and its server binding them.
// It records the ports and the time it held them over.
type pHoldJob struct {
	JobBase
	svc *fakeService
}

// pHeld is what pHoldJob records: the ports it held, from FromNS to ToNS,
// in nanoseconds of the host's clock, which its worker shares with every
// other.
type pHeld struct {
	Ports  []int `json:"ports"`
	FromNS int64 `json:"from_ns"`
	ToNS   int64 `json:"to_ns"`
}

func (j *pHoldJob) Declare(jc *JobContext) {
	j.svc = newFakeServiceSpec("s", new([]string), 1)
	jc.Register(j.svc)
}

func (j *pHoldJob) Run(_ context.Context, jc *JobContext) error {
	n := j.svc.Nodes()[0]
	var h pHeld
	for range jc.Params.Int("k", 1) {
		p, err := n.AllocatePort()
		if err != nil {
			return err
		}
		h.Ports = append(h.Ports, p)
	}
	h.FromNS = time.Now().UnixNano()
	time.Sleep(time.Duration(jc.Params.Int("hold_ms", 40)) * time.Millisecond)
	h.ToNS = time.Now().UnixNano()
	return jc.Record(h)
}

// TestParallelWorkersHoldDistinctPorts runs jobs in parallel worker
// processes on the local pool, each holding ports it leased by probing, and
// checks that no two of them held one port at once. Before leases, a worker
// probed apart from every other, and at this size the kernel handed a job a
// port another held some 20 times a run. The jobs do not bind their ports,
// so that a listener of another test binding port 0 meanwhile cannot fail
// them.
func TestParallelWorkersHoldDistinctPorts(t *testing.T) {
	if testing.Short() {
		t.Skip("runs 32 jobs in worker processes")
	}
	isolatePortLeases(t)
	const parallel, jobs, k, holdMS = 16, 32, 24, 100
	pool, err := localPool(parallel, "", t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	reqs := make([]JobRequest, jobs)
	for i := range reqs {
		reqs[i] = JobRequest{ID: "ptest.hold", Params: Params{"i": i, "k": k, "hold_ms": holdMS}}
	}
	launcher := SelfExecLauncher{Env: []string{"TORX_TEST_WORKER=1"}}
	res := Run(context.Background(), pool, launcher, reqs, RunOptions{MaxParallel: parallel})
	if !res.Ok() {
		t.Fatalf("not every job passed:\n%s", res.Render())
	}

	type hold struct {
		id       string
		from, to int64
	}
	holds := map[int][]hold{}
	collisions := 0
	for _, r := range res.Jobs {
		var h pHeld
		if err := json.Unmarshal(r.Data, &h); err != nil || len(h.Ports) != k {
			t.Fatalf("%s recorded %s (%v), want %d ports", r.ID, r.Data, err, k)
		}
		for _, p := range h.Ports {
			for _, o := range holds[p] {
				if o.from < h.ToNS && h.FromNS < o.to {
					if collisions++; collisions <= 3 {
						t.Errorf("port %d was held by %s and %s at once", p, o.id, r.ID)
					}
				}
			}
			holds[p] = append(holds[p], hold{r.ID, h.FromNS, h.ToNS})
		}
	}
	if collisions > 0 {
		t.Fatalf("%d times a port was held by two jobs at once (parallel %d, %d ports a job)", collisions, parallel, k)
	}
	if got := leaseFiles(t); len(got) != 0 {
		t.Fatalf("%d lease files left once every worker was done, among them %v", len(got), got[:min(len(got), 5)])
	}
}
