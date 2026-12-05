package torx

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"
)

func init() {
	Register("wtest.pass", func() Job { return &wPassJob{} })
	Register("wtest.fail", func() Job { return &wFailJob{} })
	Register("wtest.panic", func() Job { return &wPanicJob{} })
	Register("wtest.declarepanic", func() Job { return &wDeclarePanicJob{} })
	Register("wtest.block", func() Job { return &wBlockJob{} })
	Register("wtest.nodes", func() Job { return &wNodeJob{} })
	Register("wtest.dirtyteardown", func() Job { return &wDirtyTeardownJob{} })
	Register("wtest.artifact", func() Job { return &wArtifactJob{} })
	Register("wtest.leaseports", func() Job { return &wLeasePortsJob{} })
}

// wLeasePortsJob leases ports on its node and leaves them leased, as a
// service that fails before it can release them does. It records the
// ports, and fails if one has no lease on the host while it holds it.
type wLeasePortsJob struct {
	JobBase
	svc *fakeService
}

func (j *wLeasePortsJob) Declare(jc *JobContext) {
	j.svc = newFakeServiceSpec("s", new([]string), 1)
	jc.Register(j.svc)
}

func (j *wLeasePortsJob) Run(_ context.Context, jc *JobContext) error {
	var ports []int
	for range 3 {
		p, err := j.svc.Nodes()[0].AllocatePort()
		if err != nil {
			return err
		}
		if _, err := os.Stat(filepath.Join(portLeasesDir(), strconv.Itoa(p))); err != nil {
			return fmt.Errorf("port %d is held with no lease on the host: %w", p, err)
		}
		ports = append(ports, p)
	}
	return jc.Record(ports)
}

type wPassJob struct{ JobBase }

func (*wPassJob) Declare(*JobContext) {}
func (*wPassJob) Run(_ context.Context, jc *JobContext) error {
	jc.Log("info", "ran")
	jc.SetSummary("ok")
	return nil
}

type wFailJob struct{ JobBase }

func (*wFailJob) Declare(*JobContext)                    {}
func (*wFailJob) Run(context.Context, *JobContext) error { return errors.New("boom") }

type wPanicJob struct{ JobBase }

func (*wPanicJob) Declare(*JobContext)                    {}
func (*wPanicJob) Run(context.Context, *JobContext) error { panic("kaboom") }

type wDeclarePanicJob struct{ JobBase }

func (*wDeclarePanicJob) Declare(*JobContext)                    { panic("declare-boom") }
func (*wDeclarePanicJob) Run(context.Context, *JobContext) error { return nil }

type wBlockJob struct{ JobBase }

func (*wBlockJob) Declare(*JobContext) {}
func (*wBlockJob) Run(ctx context.Context, _ *JobContext) error {
	<-ctx.Done()
	return ctx.Err()
}
func (*wBlockJob) Teardown(_ context.Context, jc *JobContext) error {
	jc.Log("info", "teardown-ran")
	return nil
}

type wNodeJob struct {
	JobBase
	svc *fakeService
}

func (j *wNodeJob) Declare(jc *JobContext) {
	j.svc = newFakeServiceSpec("s", new([]string), 2)
	jc.Register(j.svc)
}
func (j *wNodeJob) Run(_ context.Context, jc *JobContext) error {
	jc.SetSummary(fmt.Sprintf("nodes=%d", len(j.svc.Nodes())))
	return nil
}

// wArtifactJob writes one file of its own, report.txt, from its body.
type wArtifactJob struct{ JobBase }

func (*wArtifactJob) Declare(*JobContext) {}
func (*wArtifactJob) Run(_ context.Context, jc *JobContext) error {
	jc.WriteArtifact("report.txt", []byte("report"))
	return nil
}

// wDirtyTeardownJob passes its body but arranges for teardown's stop to fail, so
// the node cannot be confirmed clean.
type wDirtyTeardownJob struct {
	JobBase
	svc *fakeService
}

func (j *wDirtyTeardownJob) Declare(jc *JobContext) {
	j.svc = newFakeServiceSpec("s", new([]string), 1)
	jc.Register(j.svc)
}
func (j *wDirtyTeardownJob) Run(_ context.Context, _ *JobContext) error {
	// Set the failure after Setup has started the service, so the failure lands in
	// teardown's stop rather than in the pre-start preparation.
	for _, n := range j.svc.Nodes() {
		j.svc.failStop[n.Name()] = true
	}
	return nil
}

func runWorker(t *testing.T, a Assignment) []Message {
	t.Helper()
	var in bytes.Buffer
	if err := EncodeAssignment(&in, a); err != nil {
		t.Fatalf("encode assignment: %v", err)
	}
	var out bytes.Buffer
	if err := RunWorker(context.Background(), &in, &out); err != nil {
		t.Fatalf("RunWorker: %v", err)
	}
	return readMessages(t, &out)
}

func readMessages(t *testing.T, r io.Reader) []Message {
	t.Helper()
	var msgs []Message
	mr := NewMessageReader(r)
	for {
		m, err := mr.Read()
		if errors.Is(err, io.EOF) {
			return msgs
		}
		if err != nil {
			t.Fatalf("read message: %v", err)
		}
		msgs = append(msgs, m)
	}
}

func resultOf(msgs []Message) *JobResult {
	for _, m := range msgs {
		if m.Result != nil {
			return m.Result
		}
	}
	return nil
}

func hasEvent(msgs []Message, kind EventKind) bool {
	for _, m := range msgs {
		if m.Event != nil && m.Event.Kind == kind {
			return true
		}
	}
	return false
}

func hasLog(msgs []Message, substr string) bool {
	for _, m := range msgs {
		if m.Event != nil && m.Event.Kind == EventLog && strings.Contains(m.Event.Message, substr) {
			return true
		}
	}
	return false
}

func TestRunWorkerPass(t *testing.T) {
	msgs := runWorker(t, Assignment{JobID: "wtest.pass"})

	if !hasEvent(msgs, EventRunning) {
		t.Errorf("missing RUNNING event")
	}
	if !hasLog(msgs, "ran") {
		t.Errorf("missing 'ran' log event")
	}
	r := resultOf(msgs)
	if r == nil || r.Status != StatusPass {
		t.Fatalf("result = %+v, want PASS", r)
	}
	if r.Summary != "ok" {
		t.Errorf("summary = %q, want ok", r.Summary)
	}
}

func TestRunWorkerFail(t *testing.T) {
	r := resultOf(runWorker(t, Assignment{JobID: "wtest.fail"}))
	if r == nil || r.Status != StatusFail {
		t.Fatalf("result = %+v, want FAIL", r)
	}
	if r.Error == nil || !strings.Contains(r.Error.Message, "boom") {
		t.Errorf("error = %+v, want it to mention boom", r.Error)
	}
}

func TestRunWorkerResultCarriesParams(t *testing.T) {
	r := resultOf(runWorker(t, Assignment{JobID: "wtest.pass", Params: Params{"n": 1, "mode": "fast"}}))
	if r == nil || r.Status != StatusPass {
		t.Fatalf("result = %+v, want PASS", r)
	}
	// Params cross the wire as JSON, so numbers arrive as float64; the typed
	// getters absorb that.
	if r.Params.Int("n", 0) != 1 || r.Params.String("mode", "") != "fast" {
		t.Errorf("result params = %+v, want n=1 mode=fast", r.Params)
	}
}

func TestRunWorkerEarlyFailureCarriesParams(t *testing.T) {
	// Even a variant that fails before its job is constructed records its
	// configuration, so the result is attributable without decoding the id.
	r := resultOf(runWorker(t, Assignment{JobID: "wtest.does-not-exist", Params: Params{"n": 2}}))
	if r == nil || r.Status != StatusFail {
		t.Fatalf("result = %+v, want FAIL", r)
	}
	if r.Params.Int("n", 0) != 2 {
		t.Errorf("failed result params = %+v, want n=2", r.Params)
	}
}

func TestRunWorkerUnknownJob(t *testing.T) {
	r := resultOf(runWorker(t, Assignment{JobID: "wtest.does-not-exist"}))
	if r == nil || r.Status != StatusFail {
		t.Fatalf("result = %+v, want FAIL", r)
	}
	if r.Error == nil || !strings.Contains(r.Error.Message, "unknown job") {
		t.Errorf("error = %+v, want it to mention unknown job", r.Error)
	}
}

func TestRunWorkerPanicBecomesFailure(t *testing.T) {
	r := resultOf(runWorker(t, Assignment{JobID: "wtest.panic"}))
	if r == nil || r.Status != StatusFail {
		t.Fatalf("result = %+v, want FAIL", r)
	}
	if r.Error == nil || !strings.Contains(r.Error.Message, "kaboom") {
		t.Errorf("error = %+v, want it to mention kaboom", r.Error)
	}
	if r.Error.Stack == "" {
		t.Errorf("a recovered panic should carry a stack")
	}
}

func TestRunWorkerDeclarePanicBecomesFailure(t *testing.T) {
	r := resultOf(runWorker(t, Assignment{JobID: "wtest.declarepanic"}))
	if r == nil || r.Status != StatusFail {
		t.Fatalf("result = %+v, want FAIL", r)
	}
	if r.Error == nil || !strings.Contains(r.Error.Message, "declare-boom") {
		t.Errorf("error = %+v, want it to mention declare-boom", r.Error)
	}
	if r.Error.Stack == "" {
		t.Errorf("a recovered Declare panic should carry a stack")
	}
}

func TestRunWorkerRebuildsAndBindsNodes(t *testing.T) {
	scratch := t.TempDir()
	a := Assignment{JobID: "wtest.nodes", Nodes: []NodeDescriptor{
		{Name: "n0", Scratch: filepath.Join(scratch, "n0"), Backend: BackendDescriptor{Kind: "local"}},
		{Name: "n1", Scratch: filepath.Join(scratch, "n1"), Backend: BackendDescriptor{Kind: "local"}},
	}}
	r := resultOf(runWorker(t, a))
	if r == nil || r.Status != StatusPass {
		t.Fatalf("result = %+v, want PASS", r)
	}
	if r.Summary != "nodes=2" {
		t.Errorf("summary = %q, want nodes=2 (service should be bound 2 nodes)", r.Summary)
	}
}

func TestRunWorkerTeardownOnCancel(t *testing.T) {
	var in bytes.Buffer
	if err := EncodeAssignment(&in, Assignment{JobID: "wtest.block"}); err != nil {
		t.Fatalf("encode: %v", err)
	}
	var out bytes.Buffer

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- RunWorker(ctx, &in, &out) }()

	time.Sleep(20 * time.Millisecond)
	cancel()
	if err := <-done; err != nil {
		t.Fatalf("RunWorker: %v", err)
	}

	msgs := readMessages(t, &out)
	r := resultOf(msgs)
	if r == nil || r.Status != StatusFail {
		t.Fatalf("result = %+v, want FAIL from cancellation", r)
	}
	if !hasLog(msgs, "teardown-ran") {
		t.Errorf("teardown did not run after cancellation")
	}
}

func TestRunWorkerFlagsDirtyOnTeardownFailure(t *testing.T) {
	a := Assignment{JobID: "wtest.dirtyteardown", Nodes: []NodeDescriptor{
		{Name: "n0", Scratch: filepath.Join(t.TempDir(), "n0"), Backend: BackendDescriptor{Kind: "local"}},
	}}
	r := resultOf(runWorker(t, a))
	if r == nil || r.Status != StatusFail {
		t.Fatalf("result = %+v, want FAIL (teardown stop failed)", r)
	}
	if !r.Dirty {
		t.Errorf("Dirty = false, want true when teardown could not confirm the node clean")
	}
}

// TestRunWorkerReleasesTheJobsLeases runs a job that leaves the ports it
// leased unreleased: once the worker is done with the job, their leases are
// gone, as they must be for a job run in process, whose process lives on.
func TestRunWorkerReleasesTheJobsLeases(t *testing.T) {
	isolatePortLeases(t)
	r := resultOf(runWorker(t, Assignment{JobID: "wtest.leaseports", Nodes: []NodeDescriptor{
		{Name: "n0", Scratch: filepath.Join(t.TempDir(), "n0"), Backend: BackendDescriptor{Kind: "local"}},
	}}))
	if r == nil || r.Status != StatusPass {
		t.Fatalf("result = %+v, want PASS", r)
	}
	var ports []int
	if err := json.Unmarshal(r.Data, &ports); err != nil || len(ports) != 3 {
		t.Fatalf("the job recorded %s (%v), want 3 ports", r.Data, err)
	}
	if got := leaseFiles(t); len(got) != 0 {
		t.Fatalf("lease files %v left after the job, of ports %v", got, ports)
	}
}

// TestBuildNodesLeasesApartFromOtherJobs builds the nodes of two jobs, as
// two parallel workers do, and has the kernel offer both the same port, as
// it may while the first job's service has not bound it: the second job is
// refused it until the first is over.
func TestBuildNodesLeasesApartFromOtherJobs(t *testing.T) {
	isolatePortLeases(t)
	const port = 40127
	pinProbe(t, port)
	first, err := buildNodes([]NodeDescriptor{{Name: "node-0", Scratch: "/tmp/torx/node-0", Backend: BackendDescriptor{Kind: "local"}}})
	if err != nil {
		t.Fatal(err)
	}
	second, err := buildNodes([]NodeDescriptor{{Name: "node-1", Scratch: "/tmp/torx/node-1", Backend: BackendDescriptor{Kind: "local"}}})
	if err != nil {
		t.Fatal(err)
	}
	if p, err := first[0].AllocatePort(); err != nil || p != port {
		t.Fatalf("first job: AllocatePort = (%d, %v), want (%d, nil)", p, err, port)
	}
	if p, err := second[0].AllocatePort(); err == nil {
		t.Fatalf("both jobs were handed port %d", p)
	}
	releasePorts(first)
	if p, err := second[0].AllocatePort(); err != nil || p != port {
		t.Fatalf("once the first job was over, AllocatePort = (%d, %v), want (%d, nil)", p, err, port)
	}
	releasePorts(second)
}

// TestBuildNodesDoesNotProbeForANodeItCannot builds a remote node and a
// local one in a network namespace of its own, neither with a port range:
// a probe on the worker's loopback says nothing of either one's ports, so
// AllocatePort fails without probing, where it used to hand out a port free
// on the worker's 127.0.0.1.
func TestBuildNodesDoesNotProbeForANodeItCannot(t *testing.T) {
	isolatePortLeases(t)
	orig := probeFreePort
	t.Cleanup(func() { probeFreePort = orig })
	var probed []string
	probeFreePort = func(host string) (int, error) {
		probed = append(probed, host)
		return orig(host)
	}
	nodes, err := buildNodes([]NodeDescriptor{
		{Name: "remote", Address: "203.0.113.7", Scratch: "/s",
			Backend: BackendDescriptor{Kind: "manifest-remote", Host: "203.0.113.7"}},
		{Name: "netns", Address: "10.77.0.2", Scratch: "/s",
			Backend: BackendDescriptor{Kind: "local", Config: json.RawMessage(`{"netns": "/proc/1/ns/net"}`)}},
	})
	if err != nil {
		t.Fatal(err)
	}
	for _, n := range nodes {
		p, err := n.AllocatePort()
		if !errors.Is(err, ErrAllocation) {
			t.Errorf("%s: AllocatePort = (%d, %v), want ErrAllocation", n.Name(), p, err)
		}
		n.ReleasePort(p)
	}
	if len(probed) != 0 {
		t.Errorf("probed %v for nodes whose ports cannot be probed from here", probed)
	}
}

func TestBuildNodesPortRange(t *testing.T) {
	// A descriptor carrying a range yields a node whose allocator leases from it.
	nodes, err := buildNodes([]NodeDescriptor{
		{Name: "r0", Scratch: "/tmp/torx/r0", Backend: BackendDescriptor{Kind: "local"}, Ports: &PortRange{Min: 40000, Max: 40010}},
	})
	if err != nil {
		t.Fatalf("buildNodes: %v", err)
	}
	p, err := nodes[0].AllocatePort()
	if err != nil {
		t.Fatalf("AllocatePort: %v", err)
	}
	if p < 40000 || p >= 40010 {
		t.Errorf("allocated port %d, want it in [40000,40010)", p)
	}
}
