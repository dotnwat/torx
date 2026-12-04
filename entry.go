//go:build unix

package torx

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"syscall"
	"time"
)

// Main is the entry point a suite binary calls. With a "worker" first argument it
// runs a single job from its pipes and exits; otherwise it runs as the driver,
// discovering the matching jobs (positional arguments select by id), scheduling
// them onto a local pool, printing the summary, and exiting non-zero if any job
// failed.
//
// A suite's main is just:
//
//	func main() { torx.Main() }
func Main() {
	if len(os.Args) > 1 && os.Args[1] == "worker" {
		os.Exit(workerMain())
	}
	os.Exit(driverMain(os.Args[1:]))
}

// workerMain runs one job: it reads the assignment from stdin and writes its
// event stream to the inherited pipe on fd 3. SIGTERM cancels the job's context
// so teardown runs before the worker exits.
func workerMain() int {
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM)
	defer stop()

	events := os.NewFile(3, "torx-events")
	if events == nil {
		fmt.Fprintln(os.Stderr, "torx worker: no event pipe on fd 3")
		return 1
	}
	defer func() { _ = events.Close() }()
	// The driver handed us this pipe via ExtraFiles, which clears close-on-exec;
	// restore it so the services this worker spawns do not inherit it. A service
	// that kept the write end open would stop the driver's reader from ever
	// seeing EOF, wedging the whole run after the worker exits.
	syscall.CloseOnExec(int(events.Fd()))

	if err := RunWorker(ctx, os.Stdin, events); err != nil {
		fmt.Fprintln(os.Stderr, "torx worker:", err)
		return 1
	}
	return 0
}

func driverMain(args []string) int {
	fs := flag.NewFlagSet("torx", flag.ContinueOnError)
	nodes := fs.Int("nodes", 0, "local nodes in the pool (0 sizes to the largest job)")
	poolFile := fs.String("pool", "", "build the pool from a node manifest (JSON) instead of local nodes")
	parallel := fs.Int("parallel", 1, "maximum concurrent jobs")
	resultsPath := fs.String("results", "", "write newline-delimited JSON results to this file")
	resultsDir := fs.String("results-dir", "results", "write the per-run results tree under this directory (empty to disable)")
	runDir := fs.String("run-dir", "", "write results into exactly this pre-created directory (mutually exclusive with -results-dir)")
	paramsFile := fs.String("params", "", "JSON file of parameter overrides replacing the named jobs' compiled-in variants")
	seedFlag := fs.Uint64("seed", 0, "run seed each variant's seed is derived from (default: drawn at random)")
	netns := fs.Bool("netns", false, "give each local node a network namespace of its own on a private bridge, so jobs can cut and shape the network between nodes (Linux; no root needed)")
	cgroups := fs.Bool("cgroups", false, "give each local node a cgroup of its own, so jobs can freeze a node and take away its CPU, memory, and disk bandwidth (Linux with a systemd user manager; no root needed)")
	if err := fs.Parse(args); err != nil {
		return 2
	}

	// -cgroups needs a cgroup subtree the driver owns, which systemd hands a
	// user's scope that asks for delegation: the driver re-executes itself
	// in one, before -netns re-executes it again into the lab, so the lab
	// lives in the scope too.
	var cgroupRoot string
	if *cgroups {
		if *poolFile != "" {
			fmt.Fprintln(os.Stderr, "torx: -cgroups and -pool are mutually exclusive")
			return 2
		}
		if !inScope() {
			return enterScope()
		}
		root, err := prepareCgroupRoot()
		if err != nil {
			fmt.Fprintln(os.Stderr, "torx:", err)
			return 2
		}
		cgroupRoot = root
	}

	// -netns builds the lab from namespaces this process creates, which it
	// can only do from a user namespace of its own: the driver re-executes
	// itself inside one and exits with the status of the run in there.
	if *netns {
		if *poolFile != "" {
			fmt.Fprintln(os.Stderr, "torx: -netns and -pool are mutually exclusive")
			return 2
		}
		if !inLab() {
			return enterLab()
		}
	}

	// A run is randomized unless -seed pins it; the seed is printed with the
	// summary and recorded in run.json, so any run can be repeated.
	seed := RandomSeed()
	fs.Visit(func(f *flag.Flag) {
		if f.Name == "seed" {
			seed = *seedFlag
		}
	})

	// -run-dir names the run directory itself; -results-dir a root to mint one
	// under. Passing both is a contradiction, caught here where "set" is
	// distinguishable from -results-dir's non-empty default.
	if *runDir != "" {
		resultsDirSet := false
		fs.Visit(func(f *flag.Flag) {
			if f.Name == "results-dir" {
				resultsDirSet = true
			}
		})
		if resultsDirSet {
			fmt.Fprintln(os.Stderr, "torx: -run-dir and -results-dir are mutually exclusive")
			return 2
		}
		*resultsDir = ""
	}

	var overrides ParamsOverrides
	if *paramsFile != "" {
		var err error
		if overrides, err = LoadParamsOverrides(*paramsFile); err != nil {
			fmt.Fprintln(os.Stderr, "torx:", err)
			return 2
		}
	}

	// Positional arguments select jobs by id (regular expressions); with none,
	// every registered job runs.
	requests, err := DiscoverWith(overrides, fs.Args()...)
	if err != nil {
		fmt.Fprintln(os.Stderr, "torx:", err)
		return 2
	}
	if len(requests) == 0 {
		fmt.Fprintln(os.Stderr, "torx: no jobs matched")
		return 1
	}

	// A worker killed before its job was over leaves the files of the ports
	// it leased behind, unlocked. Remove them, with any that a run gone
	// before this one left, once this run's workers have all exited.
	defer reapPortLeases()

	// Local nodes keep their scratch in a directory of the run's own, so a
	// run going at the same time on this host cannot delete what this one's
	// services are writing.
	var scratch string
	if *poolFile == "" {
		rs, err := newRunScratch()
		if err != nil {
			fmt.Fprintln(os.Stderr, "torx:", err)
			return 2
		}
		defer rs.Close()
		scratch = rs.dir
	}

	var pool *Pool
	if *netns {
		var lab *localLab
		pool, lab, err = newLabPool(poolSize(*nodes, requests, seed), cgroupRoot, scratch)
		if lab != nil {
			defer lab.Close()
		}
	} else {
		pool, err = selectPool(*poolFile, *nodes, requests, seed, cgroupRoot, scratch)
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, "torx:", err)
		return 2
	}

	// The driver's warnings go to standard error by a duplicate of it, so
	// that a console that is gone costs the warnings, which the trace has,
	// and not the run. A driver with no standard error to duplicate, closed
	// before it started, has its warnings in the trace alone.
	console := io.Discard
	if f, err := dupConsole(os.Stderr); err == nil {
		defer func() { _ = f.Close() }()
		console = f
	}

	reporters := []Reporter{ConsoleReporter{W: os.Stdout}}
	var resultsFile *os.File
	if *resultsPath != "" {
		f, err := os.Create(*resultsPath)
		if err != nil {
			fmt.Fprintln(os.Stderr, "torx:", err)
			return 2
		}
		resultsFile = f
		reporters = append(reporters, NewJSONReporter(f))
	}

	// Ctrl-C (SIGINT) or a SIGTERM cancels the run so workers are torn down and
	// partial results are still written, instead of orphaning workers and their
	// services. Run's cancellation path SIGTERMs each worker's process group,
	// which the worker turns into teardown before it exits. A cancelled run is
	// reported as not Ok, so the exit below is non-zero.
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	// The sink starts here, past every return that would skip its close.
	warnings := newDriverWarnings(console)
	res := Run(ctx, pool, SelfExecLauncher{}, requests,
		RunOptions{MaxParallel: *parallel, Reporters: reporters, ResultsDir: *resultsDir, RunDir: *runDir, Seed: seed,
			Sink: warnings})
	warnings.close()
	ok := res.Ok()
	if resultsFile != nil {
		// The reporter has written every result by now; a close that fails is
		// results lost, and must fail the run rather than pass silently.
		if err := resultsFile.Close(); err != nil {
			fmt.Fprintln(os.Stderr, "torx: results file:", err)
			ok = false
		}
	}
	if !ok {
		return 1
	}
	return 0
}

// driverWarnings prints the driver's own warnings of a job to the console
// as they come: that it killed processes a worker left running, say, which
// no result carries. What the driver fails a job for is in the job's result,
// which the reporters print, and what the job itself logs is in its trace.
// The console gets the warnings as it keeps up, as it does a worker's
// output: one that is slow, or that no one reads, costs the warnings, which
// the trace has, and not the launch that emits them, which would otherwise
// wait on the console to finish its job. Each warning is one write, so jobs
// running at once do not mix theirs on a file.
type driverWarnings struct {
	lines   chan string
	written chan struct{} // closed once the console has had all it will get
}

func newDriverWarnings(console io.Writer) *driverWarnings {
	d := &driverWarnings{lines: make(chan string, consoleBacklog), written: make(chan struct{})}
	go func() {
		defer close(d.written)
		for line := range d.lines {
			_, _ = io.WriteString(console, line)
		}
	}()
	return d
}

func (d *driverWarnings) Emit(e Event) {
	if e.Kind != EventLog || e.Component != driverComponent || e.Level != "warn" {
		return
	}
	select {
	case d.lines <- fmt.Sprintf("torx: warning: %s: %s\n", e.Source, e.Message):
	default: // the console is behind; the trace has it
	}
}

// close ends the warnings once the run has, which emits no more of them.
// The console gets outputCloseGrace to take the last of them; one still
// behind then is left to catch up on its own.
func (d *driverWarnings) close() {
	close(d.lines)
	t := time.NewTimer(outputCloseGrace)
	defer t.Stop()
	select {
	case <-d.written:
	case <-t.C:
	}
}

// selectPool builds the pool a run executes against: from a manifest file when
// poolFile is set, otherwise a pool of local nodes sized to nodes, or to the
// largest job when nodes is not positive, with their scratch under scratch,
// each in a cgroup of its own under cgroupRoot when it is set. Jobs are sized
// under the run seed, as the driver sizes them.
func selectPool(poolFile string, nodes int, requests []JobRequest, seed uint64, cgroupRoot, scratch string) (*Pool, error) {
	if poolFile != "" {
		m, err := LoadManifest(poolFile)
		if err != nil {
			return nil, err
		}
		return PoolFromManifest(m)
	}
	return localPool(poolSize(nodes, requests, seed), cgroupRoot, scratch)
}

// poolSize is the size of a local pool: nodes when it is positive, otherwise
// the largest job's demand.
func poolSize(nodes int, requests []JobRequest, seed uint64) int {
	if nodes > 0 {
		return nodes
	}
	return maxDemand(requests, seed)
}

// maxDemand returns the largest node demand among the requests, at least 1.
func maxDemand(requests []JobRequest, seed uint64) int {
	demand := 1
	for _, req := range requests {
		if spec, err := sizeJob(req, seed); err == nil {
			demand = max(demand, spec.Size())
		}
	}
	return demand
}

// localPool builds a pool of n local nodes sharing one probe allocator, with
// their scratch under base, each in a cgroup of its own under cgroupRoot when
// it is set. A job's worker probes for the nodes' ports with an allocator of
// its own (see buildNodes), whose leases keep them apart from other jobs'.
func localPool(n int, cgroupRoot, base string) (*Pool, error) {
	ports := NewPortAllocator("")
	nodes := make([]*Node, n)
	for i := range nodes {
		name := fmt.Sprintf("node-%d", i)
		backend, desc, err := localNodeBackend(LocalBackend{}, cgroupRoot, name)
		if err != nil {
			return nil, err
		}
		nodes[i] = NewNode(NodeConfig{
			Name:       name,
			Backend:    backend,
			Descriptor: desc,
			Scratch:    MakeScratch(base, name),
			Ports:      ports,
		})
	}
	return NewPool(nodes), nil
}

// localNodeBackend completes b for the local node name -- its cgroup under
// cgroupRoot, when that is set -- and returns it with the descriptor a worker
// rebuilds it from.
func localNodeBackend(b LocalBackend, cgroupRoot, name string) (LocalBackend, BackendDescriptor, error) {
	if cgroupRoot != "" {
		cg, err := nodeCgroup(cgroupRoot, name)
		if err != nil {
			return LocalBackend{}, BackendDescriptor{}, err
		}
		b.Cgroup = cg
	}
	desc := BackendDescriptor{Kind: "local"}
	if b != (LocalBackend{}) {
		config, err := json.Marshal(b)
		if err != nil {
			return LocalBackend{}, BackendDescriptor{}, err
		}
		desc.Config = config
	}
	return b, desc, nil
}
