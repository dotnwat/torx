package torx

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"
)

// TestMain lets the test binary stand in for a worker or the driver so tests can
// exercise the real self-exec entry points. A self-exec'd worker is launched as
// "<bin> worker" (matching the real Main); TORX_TEST_WORKER is an explicit
// alternative some tests set. TORX_TEST_DRIVER drives the driver entry point in
// a subprocess, taking its flags from the environment. Worker mode is checked
// first so a driver-spawned worker never falls through to the test runner.
func TestMain(m *testing.M) {
	if (len(os.Args) > 1 && os.Args[1] == "worker") || os.Getenv("TORX_TEST_WORKER") == "1" {
		os.Exit(workerMain())
	}
	if port := os.Getenv(leaseHolderEnv); port != "" {
		os.Exit(holdPortLease(port))
	}
	if os.Getenv("TORX_TEST_DRIVER") == "1" {
		if os.Getenv("TORX_TEST_DRIVER_IGNORE_SIGCHLD") == "1" {
			// As a program that embeds the driver and ignores SIGCHLD,
			// whose children the kernel then reaps itself.
			signal.Ignore(syscall.SIGCHLD)
		}
		if os.Getenv("TORX_TEST_DRIVER_NO_STDERR") == "1" {
			// As a suite that closed its standard error before calling Main.
			_ = os.Stderr.Close()
		}
		os.Exit(driverMain(strings.Fields(os.Getenv("TORX_TEST_DRIVER_ARGS"))))
	}
	os.Exit(m.Run())
}

func TestSelfExecLauncher(t *testing.T) {
	launcher := SelfExecLauncher{Env: []string{"TORX_TEST_WORKER=1"}}
	var sink InMemoryEventSink

	res, err := launcher.Launch(context.Background(), Assignment{JobID: "wtest.pass"}, &sink)
	if err != nil {
		t.Fatalf("Launch: %v", err)
	}
	if res.Status != StatusPass {
		t.Errorf("status = %v, want PASS", res.Status)
	}
	if res.Summary != "ok" {
		t.Errorf("summary = %q, want ok", res.Summary)
	}

	ran := false
	for _, e := range sink.Events() {
		if e.Kind == EventLog && e.Message == "ran" {
			ran = true
		}
	}
	if !ran {
		t.Errorf("'ran' event was not forwarded from the worker; got %+v", sink.Events())
	}
}

func TestSelfExecLauncherWritesJobArtifact(t *testing.T) {
	// The worker process owns the job's results directory and writes the
	// job's artifact there itself; nothing crosses the event pipe. The file is
	// in place once Launch returns, whichever launcher ran the job.
	runDir := t.TempDir()
	launcher := SelfExecLauncher{Env: []string{"TORX_TEST_WORKER=1"}}
	res, err := launcher.Launch(context.Background(),
		Assignment{JobID: "wtest.artifact", Session: SessionConfig{ResultsDir: runDir}}, discardSink{})
	if err != nil {
		t.Fatalf("Launch: %v", err)
	}
	if res.Status != StatusPass || res.PersistErr != "" {
		t.Fatalf("result = %+v, want PASS with nothing unpersisted", res)
	}
	got, err := os.ReadFile(filepath.Join(runDir, "wtest.artifact", "report.txt"))
	if err != nil || string(got) != "report" {
		t.Errorf("report.txt = %q (%v), want the job's content", got, err)
	}
}

func TestSelfExecLauncherJobFailure(t *testing.T) {
	launcher := SelfExecLauncher{Env: []string{"TORX_TEST_WORKER=1"}}
	res, err := launcher.Launch(context.Background(), Assignment{JobID: "wtest.fail"}, discardSink{})
	if err != nil {
		t.Fatalf("Launch: %v", err)
	}
	if res.Status != StatusFail {
		t.Errorf("status = %v, want FAIL", res.Status)
	}
}

// runThen is a launcher whose worker runs the job as any worker does and
// then, its result reported, goes on to script: the worker is a shell that
// runs the real one first. The shell holds the event pipe as well, so the
// driver reads the result and still waits for the shell.
func runThen(script string, args ...string) SelfExecLauncher {
	return SelfExecLauncher{
		Path: "/bin/sh",
		Args: append([]string{"-c", `"$0" worker; ` + script, os.Args[0]}, args...),
	}
}

// A worker that reports its result and then does not exit cleanly has not
// run a job that passed, whatever it reported: the exit is all the driver
// hears of a data race found, or of a panic in a goroutine the job left.
// The exit does not make its node dirty, since its teardown ran, and a
// teardown that failed has made it so already; and what the job itself
// failed of is kept.
func TestSelfExecLauncherFailsAnUncleanExit(t *testing.T) {
	for _, tc := range []struct {
		name, job, script string
		want              []string // in the error
		log               bool     // whether the worker leaves a worker.log to point to
		dirty             bool     // whether the job's teardown failed, leaving its node dirty
	}{
		{"after a pass", "wtest.stderr", "exit 66", []string{"reported PASS", "exit status 66"}, true, false},
		{"after a failure", "wtest.fail", "exit 66", []string{"boom", "reported FAIL", "exit status 66"}, false, false},
		{"after a dirty teardown", "wtest.dirtyteardown", "exit 66", []string{"reported FAIL", "exit status 66"}, false, true},
		{"killed", "wtest.pass", "kill -KILL $$", []string{"reported PASS", "signal: killed"}, false, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			runDir := t.TempDir()
			var sink InMemoryEventSink
			a := Assignment{JobID: tc.job, Session: SessionConfig{ResultsDir: runDir}}
			if tc.dirty {
				a.Nodes = []NodeDescriptor{{Name: "n0", Scratch: filepath.Join(t.TempDir(), "n0"), Backend: BackendDescriptor{Kind: "local"}}}
			}
			res, err := runThen(tc.script).Launch(context.Background(), a, &sink)
			if err != nil {
				t.Fatalf("Launch: %v", err)
			}
			if res.Status != StatusFail || res.Error == nil || res.Dirty != tc.dirty || res.PersistErr != "" {
				t.Fatalf("result = %+v (error %+v), want a failure, persisted, dirty only if its teardown failed", res, res.Error)
			}
			for _, want := range tc.want {
				if !strings.Contains(res.Error.Message, want) {
					t.Errorf("error = %q, want it to say %q", res.Error.Message, want)
				}
			}
			if strings.Contains(res.Error.Message, workerLogFile) != tc.log {
				t.Errorf("error = %q; that it points to %s should be %v", res.Error.Message, workerLogFile, tc.log)
			}
			// The result.json the worker wrote said otherwise.
			if saved := savedResult(t, runDir, tc.job); saved.Status != StatusFail || saved.Error == nil || saved.Error.Message != res.Error.Message {
				t.Errorf("result.json = %+v (error %+v), want the driver's result", saved, saved.Error)
			}
			// The driver says so where the worker's events went, and after
			// them in the trace, which ended with the worker's verdict.
			said := ""
			for _, e := range sink.Events() {
				if e.Component == driverComponent && e.Level == "error" {
					said = e.Message
				}
			}
			if !strings.Contains(said, "did not exit cleanly") || !strings.Contains(res.Error.Message, said) {
				t.Errorf("the driver said %q of a result with the error %q", said, res.Error.Message)
			}
			events, human := traceOf(t, runDir, tc.job)
			for name, trace := range map[string]string{eventsFile: events, testLogFile: human} {
				// The verdict is "finished" as an event's kind, and FINISHED in the log.
				if finished := strings.Index(strings.ToLower(trace), "finished"); finished < 0 || !strings.Contains(trace[finished:], "did not exit cleanly") {
					t.Errorf("%s does not end with what the driver said:\n%s", name, trace)
				}
			}
		})
	}
}

// An exit the driver brought about is not held against a result the worker
// had already reported: a cancellation that arrives as the job finishes
// finds a worker that has passed, and signals it all the same. What the
// driver brings about is a death by the signals it sends -- the SIGTERM,
// and the SIGKILL of a worker that does not exit in time -- and the exit 2
// Go makes on the SIGQUIT it sends for the stacks of one still running.
// Any other end is the worker's own, though the stop came first: an exit
// with a status of its own, as a stop that finds a worker that has
// already exited 66 of a data race sees, or a death by another signal.
func TestSelfExecLauncherStoppedAfterItsResult(t *testing.T) {
	for _, tc := range []struct {
		name, script string
		grace        time.Duration // the worker's, in place of workerGracePeriod when set
		fail         string        // in the error of a result the end is held against
	}{
		{"dies of the stop", `: > "$1"; sleep 60`, 0, ""},
		{"exits 2 for its stacks", `trap '' TERM; trap 'exit 2' QUIT; : > "$1"; while :; do sleep 0.1; done`, 300 * time.Millisecond, ""},
		{"killed after its stacks", `trap '' TERM QUIT; : > "$1"; exec sleep 60`, 300 * time.Millisecond, ""},
		{"exits of its own", `trap 'exit 66' TERM; : > "$1"; sleep 60`, 0, "exit status 66"},
		{"dies of another signal", `trap '' TERM; : > "$1"; sleep 0.2; kill -USR1 $$`, 0, "signal: user defined signal 1"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			reported := filepath.Join(t.TempDir(), "reported")
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			var sink InMemoryEventSink
			var res JobResult
			var err error
			done := make(chan struct{})
			go func() {
				defer close(done)
				launcher := runThen(tc.script, reported)
				launcher.grace = tc.grace
				res, err = launcher.Launch(ctx, Assignment{JobID: "wtest.pass"}, &sink)
			}()
			waitForFile(t, reported)
			cancel()
			<-done
			if err != nil {
				t.Fatalf("Launch: %v", err)
			}
			if res.Dirty {
				t.Errorf("result = %+v, want a clean node: the worker's teardown ran", res)
			}
			if tc.fail == "" {
				if res.Status != StatusPass || res.Error != nil {
					t.Errorf("result = %+v (error %+v), want the pass the worker reported", res, res.Error)
				}
				for _, e := range sink.Events() {
					if e.Component == driverComponent && e.Level == "error" {
						t.Errorf("the driver said %q of a worker it stopped itself", e.Message)
					}
				}
				return
			}
			if res.Status != StatusFail || res.Error == nil || !strings.Contains(res.Error.Message, tc.fail) {
				t.Errorf("result = %+v (error %+v), want a failure for the end, %q", res, res.Error, tc.fail)
			}
		})
	}
}

// A run into a directory an earlier run used does not leave the earlier
// run's trace and verdict to stand for a worker that died before it opened
// a trace, or that never started: what the variant's directory says is
// this launch's alone.
func TestSelfExecLauncherStartsTheTraceOver(t *testing.T) {
	const earlier = "the earlier run's verdict"
	for _, tc := range []struct {
		name     string
		launcher SelfExecLauncher
		started  bool
	}{
		// A worker that exits before it reads its assignment.
		{"dies before its trace", SelfExecLauncher{Path: "/bin/sh", Args: []string{"-c", "exit 3"}}, true},
		{"never starts", SelfExecLauncher{Path: filepath.Join(t.TempDir(), "no-such-worker")}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			runDir := t.TempDir()
			dir, err := jobResultsDir(runDir, "wtest.pass")
			if err != nil {
				t.Fatal(err)
			}
			for _, name := range []string{eventsFile, testLogFile, resultFile} {
				if err := os.WriteFile(filepath.Join(dir, name), []byte(earlier+"\n"), 0o644); err != nil {
					t.Fatal(err)
				}
			}
			res, err := tc.launcher.Launch(context.Background(),
				Assignment{JobID: "wtest.pass", Session: SessionConfig{ResultsDir: runDir}}, &InMemoryEventSink{})
			if !tc.started {
				if err == nil {
					t.Fatalf("Launch of a worker that cannot start: result %+v, want an error", res)
				}
				for _, name := range []string{eventsFile, testLogFile, resultFile} {
					if _, err := os.Stat(filepath.Join(dir, name)); !errors.Is(err, os.ErrNotExist) {
						t.Errorf("%s of the earlier run is still there (%v)", name, err)
					}
				}
				return
			}
			if err != nil {
				t.Fatalf("Launch: %v", err)
			}
			if res.Status != StatusFail || res.PersistErr != "" {
				t.Errorf("result = %+v, want a failure, persisted", res)
			}
			if saved := savedResult(t, runDir, "wtest.pass"); saved.Status != StatusFail {
				t.Errorf("result.json = %+v, want the driver's failure", saved)
			}
			events, human := traceOf(t, runDir, "wtest.pass")
			for name, trace := range map[string]string{eventsFile: events, testLogFile: human} {
				if strings.Contains(trace, earlier) || !strings.Contains(trace, "worker produced no result") {
					t.Errorf("%s is not what the driver said of this worker alone:\n%s", name, trace)
				}
			}
		})
	}
}

// A driver whose standard error was closed before it started runs all the
// same: its warnings are in the trace alone, and its workers' output in
// worker.log alone.
func TestDriverWithoutStandardError(t *testing.T) {
	for _, persisted := range []bool{false, true} {
		t.Run("persisted="+strconv.FormatBool(persisted), func(t *testing.T) {
			dir := filepath.Join(t.TempDir(), "results")
			resultsDir := "-results-dir="
			if persisted {
				resultsDir = "-results-dir " + dir
			}
			cmd := exec.Command(os.Args[0])
			cmd.Env = append(os.Environ(),
				"TORX_TEST_DRIVER=1",
				"TORX_TEST_DRIVER_NO_STDERR=1",
				"TORX_TEST_DRIVER_ARGS="+resultsDir+" wtest.stderr",
			)
			out, err := cmd.Output()
			if err != nil {
				t.Fatalf("driver: %v\n%s", err, out)
			}
			if !strings.Contains(string(out), "PASS   wtest.stderr") {
				t.Errorf("standard output = %q, want the job to have passed", out)
			}
			if !persisted {
				return
			}
			runDir := filepath.Join(dir, "latest")
			if saved := savedResult(t, runDir, "wtest.stderr"); saved.Status != StatusPass || saved.PersistErr != "" {
				t.Errorf("result.json = %+v, want a pass, persisted", saved)
			}
			if log, err := os.ReadFile(filepath.Join(runDir, "wtest.stderr", workerLogFile)); err != nil || len(log) == 0 {
				t.Errorf("%s (%v) does not hold the worker's output", workerLogFile, err)
			}
		})
	}
}

func init() {
	Register("wtest.racy", func() Job { return &wRacyJob{} })
}

// wRacyJob has a data race and nothing else wrong with it: Run returns nil.
type wRacyJob struct{ JobBase }

func (*wRacyJob) Declare(*JobContext) {}
func (*wRacyJob) Run(context.Context, *JobContext) error {
	var counter int
	var wg sync.WaitGroup
	for range 2 {
		wg.Go(func() {
			for range 1000 {
				counter++ // unsynchronized, on purpose
			}
		})
	}
	wg.Wait()
	_ = counter
	return nil
}

// A suite built with -race fails a job that has a data race, and the run
// with it. The worker fails the job itself for a race the detector found
// while the job ran, and the driver fails it for the worker's exit status:
// 66, which the detector gives a process that found a race, when it ends.
// The worker's own check is what stands when a stop ends the worker before
// its exit status can say so, which a detector told to exit 0 for races
// stands in for here.
func TestDriverFailsADataRace(t *testing.T) {
	if !raceEnabled {
		t.Skip("the worker is this binary, which finds a data race only when built with -race")
	}
	for _, tc := range []struct {
		name, gorace string
		want         []string // in the error
	}{
		// The detector's defaults, whatever the environment asks of it: to
		// go on past a race, and to exit 66 for it at the end.
		{"exit 66", "", []string{"data race", "reported FAIL", "exit status 66", workerLogFile}},
		{"exit 0", "exitcode=0", []string{"data race"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			cmd := exec.Command(os.Args[0])
			cmd.Env = append(os.Environ(),
				"TORX_TEST_DRIVER=1",
				"TORX_TEST_DRIVER_ARGS=-results-dir "+filepath.Join(dir, "results")+" wtest.racy",
				"GORACE="+tc.gorace,
			)
			out, err := cmd.CombinedOutput()
			if !strings.Contains(string(out), "WARNING: DATA RACE") {
				t.Fatalf("the worker reported no data race, so the test shows nothing: %v\n%s", err, out)
			}
			if ee, ok := errors.AsType[*exec.ExitError](err); !ok || ee.ExitCode() != 1 {
				t.Errorf("driver: %v, want exit status 1", err)
			}
			if !strings.Contains(string(out), "FAIL   wtest.racy") {
				t.Errorf("the console does not report the job as failed:\n%s", out)
			}
			runDir := filepath.Join(dir, "results", "latest")
			saved := savedResult(t, runDir, "wtest.racy")
			if saved.Status != StatusFail || saved.Dirty || saved.Error == nil {
				t.Fatalf("result.json = %+v (error %+v), want a failure", saved, saved.Error)
			}
			for _, want := range tc.want {
				if !strings.Contains(saved.Error.Message, want) {
					t.Errorf("error = %q, want it to say %q", saved.Error.Message, want)
				}
			}
			if log, err := os.ReadFile(filepath.Join(runDir, "wtest.racy", workerLogFile)); err != nil || !strings.Contains(string(log), "WARNING: DATA RACE") {
				t.Errorf("%s (%v) does not hold the race report:\n%s", workerLogFile, err, log)
			}
		})
	}
}

// A worker whose exit the driver could not learn has not exited cleanly as
// far as anyone knows: a driver that ignores SIGCHLD has the kernel reap
// its workers, and Wait finds no exit status to read.
func TestDriverFailsAWorkerWhoseExitIsLost(t *testing.T) {
	if runtime.GOOS != "linux" {
		t.Skip("ignoring SIGCHLD to have the kernel reap children is checked on Linux only")
	}
	cmd := exec.Command(os.Args[0])
	cmd.Env = append(os.Environ(),
		"TORX_TEST_DRIVER=1",
		"TORX_TEST_DRIVER_IGNORE_SIGCHLD=1",
		"TORX_TEST_DRIVER_ARGS=-results-dir= wtest.pass",
	)
	out, err := cmd.Output()
	if ee, ok := errors.AsType[*exec.ExitError](err); !ok || ee.ExitCode() != 1 {
		t.Errorf("driver: %v, want exit status 1\n%s", err, out)
	}
	if !strings.Contains(string(out), "FAIL   wtest.pass") || !strings.Contains(string(out), "exit could not be learned") {
		t.Errorf("the console does not fail the job for its lost exit:\n%s", out)
	}
}

func init() {
	Register("wtest.orphan", func() Job { return &wOrphanJob{} })
}

// wOrphanJob spawns a process that outlives the worker in its own process group,
// so neither the worker exiting nor a group SIGKILL reaps it. If the worker's
// event pipe (fd 3) leaked into that process, the driver's reader would never
// see EOF. The pid is recorded so the test can reap the orphan.
type wOrphanJob struct{ JobBase }

func (*wOrphanJob) Declare(*JobContext) {}
func (*wOrphanJob) Run(_ context.Context, jc *JobContext) error {
	cmd := exec.Command("sleep", "300")
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	if err := cmd.Start(); err != nil {
		return err
	}
	if pidfile := jc.Params.String("pidfile", ""); pidfile != "" {
		_ = os.WriteFile(pidfile, []byte(strconv.Itoa(cmd.Process.Pid)), 0o644)
	}
	// Deliberately neither wait for nor kill the child: leave it orphaned.
	return nil
}

// TestSelfExecLauncherDoesNotLeakEventPipe is the regression for the fd-3 leak:
// a worker whose child outlives it must not keep the driver's event-pipe reader
// blocked. Launch must return once the worker exits, even though the orphan is
// still alive.
func TestSelfExecLauncherDoesNotLeakEventPipe(t *testing.T) {
	pidfile := filepath.Join(t.TempDir(), "pid")
	t.Cleanup(func() {
		data, err := os.ReadFile(pidfile)
		if err != nil {
			return
		}
		if pid, err := strconv.Atoi(strings.TrimSpace(string(data))); err == nil && pid > 0 {
			_ = syscall.Kill(pid, syscall.SIGKILL)
		}
	})

	launcher := SelfExecLauncher{Env: []string{"TORX_TEST_WORKER=1"}}
	done := make(chan JobResult, 1)
	go func() {
		res, err := launcher.Launch(context.Background(),
			Assignment{JobID: "wtest.orphan", Params: Params{"pidfile": pidfile}}, discardSink{})
		if err != nil {
			t.Errorf("Launch: %v", err)
		}
		done <- res
	}()

	// The deadline is deliberately below eventDrainGrace: with fd 3 no longer
	// leaked, EOF arrives the instant the worker exits and Launch returns almost
	// immediately. A regression would instead rely on the force-close backstop
	// and take at least eventDrainGrace, tripping this deadline.
	select {
	case res := <-done:
		if res.Status != StatusPass {
			t.Errorf("status = %v, want PASS", res.Status)
		}
	case <-time.After(eventDrainGrace - 2*time.Second):
		t.Fatal("Launch did not return promptly: the orphaned child still holds event pipe fd 3")
	}
}

func init() {
	Register("wtest.signal", func() Job { return &wSignalJob{} })
}

// wSignalJob blocks until its context is cancelled, recording start and teardown
// through marker files named in the environment. A parent test uses those
// markers to observe that a signalled driver cancels the run and tears the job
// down, rather than dying instantly and orphaning the worker.
type wSignalJob struct{ JobBase }

func (*wSignalJob) Declare(jc *JobContext) {
	jc.Register(newFakeServiceSpec("sig", new([]string), 1))
}

func (*wSignalJob) Run(ctx context.Context, _ *JobContext) error {
	touch(os.Getenv("TORX_TEST_STARTED_MARKER"))
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-time.After(60 * time.Second):
		// Safety valve: a leaked worker (the regression this guards against) must
		// not block a machine indefinitely.
		return nil
	}
}

func (*wSignalJob) Teardown(_ context.Context, _ *JobContext) error {
	touch(os.Getenv("TORX_TEST_TEARDOWN_MARKER"))
	return nil
}

func touch(path string) {
	if path != "" {
		_ = os.WriteFile(path, []byte("x"), 0o644)
	}
}

// TestDriverMainSignalTearsDown is the regression for the missing driver signal
// handler: a SIGINT to the driver must cancel the run so the worker tears down,
// instead of the driver terminating immediately and orphaning the worker. The
// teardown marker only appears if the cancellation propagated all the way down.
func TestDriverMainSignalTearsDown(t *testing.T) {
	bin, err := os.Executable()
	if err != nil {
		t.Fatalf("executable: %v", err)
	}
	dir := t.TempDir()
	started := filepath.Join(dir, "started")
	teardown := filepath.Join(dir, "teardown")

	cmd := exec.Command(bin)
	cmd.Env = append(os.Environ(),
		"TORX_TEST_DRIVER=1",
		"TORX_TEST_DRIVER_ARGS=-results-dir "+filepath.Join(dir, "results")+" wtest.signal",
		"TORX_TEST_STARTED_MARKER="+started,
		"TORX_TEST_TEARDOWN_MARKER="+teardown,
	)
	var out bytes.Buffer
	cmd.Stdout = &out
	cmd.Stderr = &out
	// Own process group so the SIGINT below reaches only the driver, not the test
	// process running it.
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	if err := cmd.Start(); err != nil {
		t.Fatalf("start driver: %v", err)
	}
	t.Cleanup(func() {
		_ = syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL)
		_ = cmd.Wait()
		if t.Failed() {
			t.Logf("driver output:\n%s", out.String())
		}
	})

	// Wait until the job is actually blocking before signalling, so the test does
	// not depend on scheduling timing.
	waitForFile(t, started)

	if err := cmd.Process.Signal(os.Interrupt); err != nil {
		t.Fatalf("signal driver: %v", err)
	}

	waitForFile(t, teardown)
}

func waitForFile(t *testing.T, path string) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		if _, err := os.Stat(path); err == nil {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("file %s did not appear within the deadline", filepath.Base(path))
}

func init() {
	Register("wtest.stderr", func() Job { return &wStderrJob{} })
	Register("wtest.stuck", func() Job { return &wStuckJob{} })
}

// wStderrJob writes to the worker's standard error itself, as the Go runtime
// does when it panics or finds a data race.
type wStderrJob struct{ JobBase }

func (*wStderrJob) Declare(*JobContext) {}
func (*wStderrJob) Run(context.Context, *JobContext) error {
	_, err := os.Stderr.WriteString("straight to fd 2\n")
	return err
}

// wStuckJob ignores its context: a job stuck where cancellation cannot
// reach it.
type wStuckJob struct{ JobBase }

func (*wStuckJob) Declare(*JobContext) {}
func (*wStuckJob) Run(context.Context, *JobContext) error {
	stuckForAnHour()
	return nil
}

func stuckForAnHour() { time.Sleep(time.Hour) }

func TestSelfExecLauncherKeepsWorkerOutput(t *testing.T) {
	runDir := t.TempDir()
	launcher := SelfExecLauncher{Env: []string{"TORX_TEST_WORKER=1"}}
	res, err := launcher.Launch(context.Background(),
		Assignment{JobID: "wtest.stderr", Session: SessionConfig{ResultsDir: runDir}}, discardSink{})
	if err != nil || res.Status != StatusPass {
		t.Fatalf("Launch: %+v, %v", res, err)
	}
	got, err := os.ReadFile(filepath.Join(runDir, "wtest.stderr", workerLogFile))
	if err != nil || !strings.Contains(string(got), "straight to fd 2") {
		t.Errorf("%s = %q (%v), want what the worker wrote", workerLogFile, got, err)
	}

	// A run into the same directory again (-run-dir) starts the file over,
	// as it does result.json.
	if _, err := launcher.Launch(context.Background(),
		Assignment{JobID: "wtest.stderr", Session: SessionConfig{ResultsDir: runDir}}, discardSink{}); err != nil {
		t.Fatal(err)
	}
	if again, err := os.ReadFile(filepath.Join(runDir, "wtest.stderr", workerLogFile)); err != nil || string(again) != string(got) {
		t.Errorf("%s after a second run = %q (%v), want the second run's output alone", workerLogFile, again, err)
	}

	// A worker that prints nothing leaves no file.
	if _, err := launcher.Launch(context.Background(), Assignment{JobID: "wtest.artifact", Session: SessionConfig{ResultsDir: runDir}}, discardSink{}); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(filepath.Join(runDir, "wtest.artifact", workerLogFile)); !os.IsNotExist(err) {
		t.Errorf("a quiet worker left %s: %v", workerLogFile, err)
	}
}

// A worker that does not exit when its job is cancelled leaves the stacks
// of its goroutines in worker.log before it is killed.
func TestSelfExecLauncherDumpsAStuckWorker(t *testing.T) {
	runDir := t.TempDir()
	launcher := SelfExecLauncher{Env: []string{"TORX_TEST_WORKER=1"}}
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	start := time.Now()
	res, err := launcher.Launch(ctx, Assignment{JobID: "wtest.stuck", Session: SessionConfig{ResultsDir: runDir}}, discardSink{})
	if err != nil {
		t.Fatalf("Launch: %v", err)
	}
	if res.Status == StatusPass {
		t.Errorf("a stuck job passed")
	}
	// The dump comes once the grace is up, and the worker exits on it;
	// the kill, defaultDumpGrace later, is the bound either way.
	if took := time.Since(start); took > time.Second+workerGracePeriod+defaultDumpGrace+2*time.Second {
		t.Errorf("Launch took %v", took)
	}
	got, err := os.ReadFile(filepath.Join(runDir, "wtest.stuck", workerLogFile))
	if err != nil || !strings.Contains(string(got), "stuckForAnHour") {
		t.Errorf("%s (%v) does not show where the worker was stuck:\n%s", workerLogFile, err, got)
	}
	// The worker left no result.json; the driver's result is there instead.
	if saved := savedResult(t, runDir, "wtest.stuck"); saved.Status != StatusFail || !saved.Dirty {
		t.Errorf("result.json = %+v, want the driver's failed, dirty result", saved)
	}
}

// savedResult reads the result.json of the variant in runDir.
func savedResult(t *testing.T, runDir, variant string) JobResult {
	t.Helper()
	b, err := os.ReadFile(filepath.Join(runDir, variant, resultFile))
	if err != nil {
		t.Fatalf("%s: %v", resultFile, err)
	}
	var res JobResult
	if err := json.Unmarshal(b, &res); err != nil {
		t.Fatalf("%s: %v", resultFile, err)
	}
	return res
}

// traceOf reads the two files of the trace of the variant in runDir.
func traceOf(t *testing.T, runDir, variant string) (events, human string) {
	t.Helper()
	dir := filepath.Join(runDir, variantDirName(variant))
	e, err := os.ReadFile(filepath.Join(dir, eventsFile))
	if err != nil {
		t.Fatal(err)
	}
	h, err := os.ReadFile(filepath.Join(dir, testLogFile))
	if err != nil {
		t.Fatal(err)
	}
	return string(e), string(h)
}

func init() {
	Register("wtest.inherit", func() Job { return &wInheritJob{} })
}

// wInheritJob leaves a process running with the worker's own standard
// output and error, as a job that starts a helper the way a shell would
// and forgets it does.
type wInheritJob struct{ JobBase }

func (*wInheritJob) Declare(*JobContext) {}
func (*wInheritJob) Run(_ context.Context, jc *JobContext) error {
	cmd := exec.Command("sleep", "300")
	cmd.Stdout, cmd.Stderr = os.Stdout, os.Stderr
	if err := cmd.Start(); err != nil {
		return err
	}
	if pidfile := jc.Params.String("pidfile", ""); pidfile != "" {
		_ = os.WriteFile(pidfile, []byte(strconv.Itoa(cmd.Process.Pid)), 0o644)
	}
	return nil
}

// A process the worker leaves holding its output must not hold the driver
// up once the worker has exited: Launch returns with the result as soon as
// the leftover is killed, not after a grace for the pipes to close.
func TestSelfExecLauncherOutputOutlivedByAChild(t *testing.T) {
	pidfile := filepath.Join(t.TempDir(), "pid")
	t.Cleanup(func() {
		data, err := os.ReadFile(pidfile)
		if err != nil {
			return
		}
		if pid, err := strconv.Atoi(strings.TrimSpace(string(data))); err == nil && pid > 0 {
			_ = syscall.Kill(pid, syscall.SIGKILL)
		}
	})
	runDir := t.TempDir()
	launcher := SelfExecLauncher{Env: []string{"TORX_TEST_WORKER=1"}}
	start := time.Now()
	res, err := launcher.Launch(context.Background(),
		Assignment{JobID: "wtest.inherit", Params: Params{"pidfile": pidfile}, Session: SessionConfig{ResultsDir: runDir}}, discardSink{})
	if err != nil || res.Status != StatusPass {
		t.Fatalf("Launch: %+v, %v", res, err)
	}
	// Where leftovers cannot be found and killed (not Linux), the drain
	// gives up on the pipes after eventDrainGrace; nowhere does the wait
	// run to WaitDelay.
	if took := time.Since(start); took > eventDrainGrace+2*time.Second {
		t.Errorf("Launch took %v with a child holding the worker's output", took)
	}
	if _, err := os.Stat(filepath.Join(runDir, "wtest.inherit", workerLogFile)); !os.IsNotExist(err) {
		t.Errorf("a quiet worker left %s: %v", workerLogFile, err)
	}
}

// A worker.log that cannot be written is a slice of the results tree not
// persisted, and the result says so.
func TestSelfExecLauncherReportsWorkerLogFailure(t *testing.T) {
	runDir := t.TempDir()
	if err := os.MkdirAll(filepath.Join(runDir, "wtest.stderr", workerLogFile), 0o755); err != nil {
		t.Fatal(err)
	}
	launcher := SelfExecLauncher{Env: []string{"TORX_TEST_WORKER=1"}}
	res, err := launcher.Launch(context.Background(),
		Assignment{JobID: "wtest.stderr", Session: SessionConfig{ResultsDir: runDir}}, discardSink{})
	if err != nil || res.Status != StatusPass {
		t.Fatalf("Launch: %+v, %v", res, err)
	}
	if !strings.Contains(res.PersistErr, workerLogFile) {
		t.Errorf("PersistErr = %q, want the failure to keep %s", res.PersistErr, workerLogFile)
	}
	// And so does the result.json the worker wrote before the driver knew.
	if saved := savedResult(t, runDir, "wtest.stderr"); saved.PersistErr != res.PersistErr {
		t.Errorf("result.json's PersistErr = %q, want %q", saved.PersistErr, res.PersistErr)
	}
}

// A console that is gone -- the driver's output piped to a reader that has
// quit -- costs the copy to it and nothing more: the driver, which carries
// the worker's output to it, does not die of the broken pipe.
func TestDriverOutlivesItsConsole(t *testing.T) {
	dir := t.TempDir()
	cmd := exec.Command(os.Args[0])
	cmd.Env = append(os.Environ(),
		"TORX_TEST_DRIVER=1",
		"TORX_TEST_DRIVER_ARGS=-results-dir "+filepath.Join(dir, "results")+" wtest.stderr",
	)
	var out bytes.Buffer
	cmd.Stdout = &out
	r, w, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	cmd.Stderr = w
	if err := cmd.Start(); err != nil {
		t.Fatalf("start driver: %v", err)
	}
	// The reader of the driver's standard error quits before the worker
	// has anything to say to it.
	_ = w.Close()
	_ = r.Close()
	if err := cmd.Wait(); err != nil {
		t.Fatalf("driver: %v\n%s", err, out.String())
	}
	// The worker's output went through the driver to the console that was
	// gone, and to worker.log, which has it.
	got, err := os.ReadFile(filepath.Join(dir, "results", "latest", "wtest.stderr", workerLogFile))
	if err != nil || !strings.Contains(string(got), "straight to fd 2") {
		t.Errorf("%s = %q (%v), want what the worker wrote", workerLogFile, got, err)
	}
}

// A console no one reads holds nothing up and loses nothing of worker.log:
// the copy to the log goes on while the console's blocks, and once the
// worker's pipes have closed, close waits outputCloseGrace for the console
// and no longer.
func TestWorkerOutputOutlastsAnUnreadConsole(t *testing.T) {
	w, err := newWorkerOutput(filepath.Join(t.TempDir(), workerLogFile))
	if err != nil {
		t.Fatal(err)
	}
	// A console whose pipe is full and whose reader reads no more.
	var fds [2]int
	if err := syscall.Pipe(fds[:]); err != nil {
		t.Fatal(err)
	}
	defer func() { _ = syscall.Close(fds[0]) }()
	_ = syscall.SetNonblock(fds[1], true)
	for junk := make([]byte, 4096); ; {
		if _, err := syscall.Write(fds[1], junk); err != nil {
			break
		}
	}
	_ = syscall.SetNonblock(fds[1], false)
	_ = w.outC.Close()
	w.outC = os.NewFile(uintptr(fds[1]), "console")
	// The worker's end of its standard output, which it writes to and lets
	// go of.
	wfd, err := syscall.Dup(int(w.outW.Fd()))
	if err != nil {
		t.Fatal(err)
	}
	worker := os.NewFile(uintptr(wfd), "worker stdout")
	w.started()
	// Far more than a pipe holds.
	line := []byte(strings.Repeat("x", 1023) + "\n")
	const n = 2048
	for range n {
		if _, err := worker.Write(line); err != nil {
			t.Fatal(err)
		}
	}
	_ = worker.Close()
	ctx, cancel := context.WithTimeout(context.Background(), eventDrainGrace)
	defer cancel()
	start := time.Now()
	w.drain(ctx)
	w.close()
	if took := time.Since(start); took > outputCloseGrace+2*time.Second {
		t.Errorf("drain and close took %v with the console unread", took)
	}
	if fi, err := os.Stat(w.file.Name()); err != nil || fi.Size() != int64(n*len(line)) {
		t.Errorf("%s holds %v bytes (%v), want %d: the console held up the copy to the log", workerLogFile, fi, err, n*len(line))
	}
}
