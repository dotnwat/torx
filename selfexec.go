//go:build unix

package torx

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"sync"
	"sync/atomic"
	"syscall"
	"time"
)

// workerGracePeriod is how long a cancelled worker has to exit after SIGTERM
// before it is sent SIGQUIT, for a dump of its goroutines' stacks, and then,
// defaultDumpGrace later, force-killed.
const workerGracePeriod = 10 * time.Second

// workerTagEnv names the environment entry that tags a worker, and every
// process it starts, with a tag of the launch's own.
const workerTagEnv = "TORX_WORKER_TAG"

// driverComponent is the component of the events the driver itself emits
// of a job, as "worker" is of the worker's own.
const driverComponent = "driver"

// eventDrainGrace bounds how long Launch keeps draining the worker's event pipe
// after the worker has exited. The drain normally ends at EOF the instant the
// worker's write end closes; this grace only bites if a stray inherited copy of
// that write end lingers, in which case the driver stops waiting rather than
// hang forever.
const eventDrainGrace = 5 * time.Second

// outputCloseGrace bounds how long Launch waits, once the worker's output
// is all in worker.log, for the console to take the last of it. A console
// no one is reading would hold it for ever, as it would the driver's own
// writes: Launch leaves the copy to it to finish when the console is read
// again, rather than wait on it.
const outputCloseGrace = time.Second

// consoleBacklog is how many writes the console may fall behind worker.log
// before the copy to it drops what the log keeps.
const consoleBacklog = 64

// SelfExecLauncher runs each job in a worker subprocess by re-executing this
// binary in worker mode. It is the production launcher: a panic, hang, exit, or
// leaked goroutine in job code is confined to the worker process. The assignment
// is written to the worker's stdin and its event stream is read from a dedicated
// inherited pipe (fd 3), leaving the worker's stdout and stderr for human logs.
type SelfExecLauncher struct {
	// Path and Args locate the worker; both default to re-executing this binary
	// with a "worker" argument. The process Path names is the one the
	// launcher signals, SIGQUIT for a dump of its stacks included: a Path
	// that wraps the worker in another program leaves the dump to that
	// program. Env adds environment entries for the worker.
	Path string
	Args []string
	Env  []string

	// grace, when it is not zero, is how long a stopped worker has to exit
	// in place of workerGracePeriod, which tests shorten.
	grace time.Duration
}

var _ WorkerLauncher = SelfExecLauncher{}

// Launch spawns a worker, sends it the assignment, forwards its events to sink,
// and returns the job's result.
//
// The result is the worker's, amended by what only the driver can know. A
// worker that reported no result has failed its job and left its nodes
// dirty. A worker that reported one and then did not exit cleanly, other
// than by what the driver sent it to stop it, has failed its job too,
// whatever it reported: a worker built with -race that found a data race
// exits non-zero once the job is over, and a goroutine the job left
// running can panic then. So has one whose exit could not be learned. Its
// teardown ran, so the exit does not make its nodes dirty.
//
// What the driver has to say of the job -- that it failed it, or that it
// killed processes the worker left running -- it emits to sink as events of
// the component "driver", and, when the run persists results, appends to
// the variant's trace.
func (l SelfExecLauncher) Launch(ctx context.Context, a Assignment, sink EventSink) (JobResult, error) {
	path := l.Path
	if path == "" {
		path = os.Args[0]
	}
	args := l.Args
	if args == nil {
		args = []string{"worker"}
	}

	// Every process the worker starts inherits its tag, so that whatever
	// it leaves running -- dying abruptly, killed for memory, say, before its
	// teardown, or simply not stopping something -- can be found and killed
	// once it is gone.
	tag := strconv.FormatUint(RandomSeed(), 36)
	cmd := exec.CommandContext(ctx, path, args...)
	cmd.Env = append(append(os.Environ(), l.Env...), workerTagEnv+"="+tag)
	cmd.Stdout = os.Stdout
	cmd.Stderr = os.Stderr
	// The worker's own output -- what the Go runtime prints when it panics,
	// is sent SIGQUIT, or detects a data race -- goes to the driver's, and,
	// when the run persists results, to worker.log in the variant's
	// directory as well, so that it stays with the run it explains.
	var out *workerOutput
	var outErr error     // why the worker's output is not kept, if it is not
	var earlierErr error // why what an earlier run left is still there, if it is
	dir, err := jobResultsDir(a.Session.ResultsDir, variantID(a.JobID, a.Params))
	switch {
	case err != nil:
		outErr = err
	case dir != "":
		// What an earlier run into the same directory left is not this
		// launch's. The driver adds to the trace it finds once the worker
		// is gone, and a worker that dies before it opens one, or that
		// never starts, would leave the earlier trace and result.json to
		// stand for this launch: start them over, as the worker would.
		earlierErr = removeEarlierRun(dir)
		if o, err := newWorkerOutput(filepath.Join(dir, workerLogFile)); err != nil {
			outErr = fmt.Errorf("%s: %w", workerLogFile, err)
		} else {
			out = o
			cmd.Stdout, cmd.Stderr = o.outW, o.errW
			defer o.close()
		}
	}
	// Own process group so cancellation reaches the whole worker tree.
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	exited := make(chan struct{})
	grace := l.grace
	if grace == 0 {
		grace = workerGracePeriod
	}
	// stopped is whether the driver told the worker to stop, and quit
	// whether it then sent SIGQUIT, for the stacks of a worker still running
	// once its grace was up. A worker that ends of what the driver sent it
	// ended of the driver's doing: see endedByStop.
	var stopped, quit atomic.Bool
	cmd.Cancel = func() error {
		stopped.Store(true)
		// Ask the worker to stop gracefully so it can run teardown; WaitDelay
		// escalates to a kill if it does not exit in time.
		_ = syscall.Kill(-cmd.Process.Pid, syscall.SIGTERM)
		// A worker still running once its grace is up is stuck: have it
		// print every goroutine's stack, into worker.log, before the kill
		// leaves no trace of where. The grace is the teardown's in full; the
		// dump gets a short grace of its own before the kill, as Stop gives
		// a command's.
		go func() {
			t := time.NewTimer(grace)
			defer t.Stop()
			select {
			case <-exited:
			case <-t.C:
				quit.Store(true)
				_ = cmd.Process.Signal(syscall.SIGQUIT)
			}
		}()
		return nil
	}
	cmd.WaitDelay = grace + defaultDumpGrace

	stdin, err := cmd.StdinPipe()
	if err != nil {
		return JobResult{}, fmt.Errorf("driver: worker stdin: %w", err)
	}
	eventR, eventW, err := os.Pipe()
	if err != nil {
		return JobResult{}, fmt.Errorf("driver: worker pipe: %w", err)
	}
	cmd.ExtraFiles = []*os.File{eventW} // the child sees this as fd 3

	if err := cmd.Start(); err != nil {
		_ = stdin.Close()
		_ = eventW.Close()
		_ = eventR.Close()
		return JobResult{}, fmt.Errorf("driver: start worker: %w", err)
	}
	_ = eventW.Close() // the child holds its own copy; close ours so reads see EOF
	out.started()

	go func() {
		_ = EncodeAssignment(stdin, a)
		_ = stdin.Close()
	}()

	// Reap the worker concurrently with draining its event pipe. The drain ends
	// naturally at EOF when the worker exits and its write end closes; as a
	// backstop against a stray inherited copy of that write end keeping the pipe
	// open, force the read end closed once the worker is gone and a short grace
	// has elapsed, so a leaked fd can never wedge the driver. The worker's
	// output pipes end the same way.
	drainDone := make(chan struct{})
	type reaped struct {
		err     error
		killed  int
		killErr error
	}
	waitCh := make(chan reaped, 1)
	go func() {
		err := cmd.Wait()
		close(exited)
		// Whatever the worker left running is a leftover now that it is gone:
		// kill it before the drains, since a leftover that inherited the
		// worker's output is what would hold them open.
		killed, killErr := killTagged(tag)
		dctx, dcancel := context.WithTimeout(context.Background(), eventDrainGrace)
		defer dcancel()
		select {
		case <-drainDone:
		case <-dctx.Done():
			_ = eventR.Close()
		}
		out.drain(dctx)
		waitCh <- reaped{err, killed, killErr}
	}()

	var result JobResult
	haveResult := false
	mr := NewMessageReader(eventR)
	for {
		m, err := mr.Read()
		if err != nil {
			break
		}
		switch {
		case m.Result != nil:
			result = *m.Result
			haveResult = true
		case m.Event != nil:
			sink.Emit(*m.Event)
		}
	}
	close(drainDone)
	_ = eventR.Close()
	r := <-waitCh
	waitErr := r.err
	id := variantID(a.JobID, a.Params)

	// What the driver itself has to say of the job goes where the worker's
	// events did, and, the worker being gone, after them in the trace.
	var said []Event
	say := func(level, msg string) {
		e := Event{Kind: EventLog, Time: time.Now(), Source: id, Component: driverComponent, Level: level, Message: msg}
		sink.Emit(e)
		said = append(said, e)
	}

	// amended is whether the result is no longer the one the worker wrote.
	amended := false
	exitErr, unclean := errors.AsType[*exec.ExitError](waitErr)
	// how is how the worker did not exit cleanly, if it did not: by its
	// exit status, or with an exit Wait could not learn, as in a driver
	// that ignores SIGCHLD, whose children the kernel reaps itself.
	how := ""
	switch {
	case unclean:
		how = "did not exit cleanly: " + exitErr.Error()
	case cmd.ProcessState == nil:
		how = fmt.Sprintf("its exit could not be learned: %v", waitErr)
	}
	// byStop is whether the worker ended of what the driver sent it, once
	// it had told the worker to stop.
	byStop := unclean && stopped.Load() && endedByStop(exitErr, quit.Load())
	switch {
	case !haveResult:
		// The worker died before reporting a result, so its teardown never
		// completed: mark the node dirty so the driver quarantines it. waitErr is
		// nil when the worker exited zero without ever sending a result.
		err := errors.New("worker produced no result")
		if waitErr != nil {
			err = fmt.Errorf("worker produced no result: %w", waitErr)
		}
		say("error", err.Error())
		result = failResult(id, a.Params, fmt.Errorf("driver: %w", err))
		result.Dirty = true
		amended = true
	case how != "" && !byStop:
		// The worker said how the job went, and then did not exit as one
		// whose job is over does: the race detector has a process that found
		// a race exit non-zero when it ends, which a race after the result
		// can still make it, and a goroutine the job left running can still
		// panic. The result stands for the node, whose teardown ran, and not
		// for the job. An end the driver brought about once it told the
		// worker to stop is not held against a result already reported. An
		// exit with a status of the worker's own is the worker's, whenever
		// the stop came: a stop can find a worker that has already exited.
		msg := fmt.Sprintf("worker reported %s and then %s", result.Status, how)
		if out.kept() {
			msg += "; see " + workerLogFile
		}
		say("error", msg)
		if result.Status == StatusFail && result.Error != nil {
			// Keep the job's own failure, which came first.
			result.Error.Message += "; driver: " + msg
		} else {
			result.Status = StatusFail
			result.Error = &ErrorInfo{Message: "driver: " + msg}
		}
		amended = true
	}
	if r.killed > 0 || r.killErr != nil {
		msg := fmt.Sprintf("killed %d processes the worker left running", r.killed)
		if r.killErr != nil {
			msg += ": " + r.killErr.Error()
		}
		say("warn", msg)
	}

	// The worker's output not kept is a slice of the results tree not
	// persisted, which the result says, as it says of its own files; so is
	// what the driver said, when the trace cannot take it.
	note := func(err error) {
		msg := "driver: " + err.Error()
		if result.PersistErr != "" {
			msg = result.PersistErr + "; " + msg
		}
		result.PersistErr = msg
		amended = true
	}
	if outErr == nil {
		if err := out.failure(); err != nil {
			outErr = fmt.Errorf("%s: %w", workerLogFile, err)
		}
	}
	if outErr != nil {
		note(outErr)
	}
	if earlierErr != nil {
		note(earlierErr)
	}
	if dir != "" && len(said) > 0 {
		if err := appendTrace(dir, said); err != nil {
			note(err)
		}
	}
	// The worker wrote result.json before the driver had anything to add
	// to it, and a worker that died wrote none: write the result as it
	// stands, so that the variant's directory says what the run does.
	if dir != "" && amended {
		if err := writeResultJSON(dir, result); err != nil {
			note(err)
		}
	}
	return result, nil
}

// workerOutput carries a worker's standard output and error to worker.log
// in the variant's directory and to the driver's console. The worker
// writes to pipes the driver copies out itself, rather than to writers
// exec would copy to for it: exec's copying has Wait last until every
// holder of the pipes has closed them, so a process the worker left behind
// with its output would hold the driver up for the whole of WaitDelay.
// Here the worker's exit ends the wait, and the copying ends at EOF, or
// when drain gives up on it. The log is written as the output comes, and
// the console as it keeps up: the log is the copy meant to be whole, and
// a console that is slow, or gone, or that no one reads, costs the copy to
// it alone.
type workerOutput struct {
	file       *os.File
	outR, errR *os.File // the driver's ends
	outW, errW *os.File // the worker's ends, which the driver holds until it has started
	outC, errC *os.File // the console, duplicated; nil where it could not be
	copying    bool
	done       chan struct{} // closed once worker.log has it all: both copies have ended
	shown      chan struct{} // closed once the console has had all it will get

	mu  sync.Mutex
	err error // the first failure to write worker.log
}

func newWorkerOutput(path string) (*workerOutput, error) {
	// Truncate what an earlier run into the same directory left; append, so
	// that the two copies interleave whole writes.
	f, err := os.OpenFile(path, os.O_CREATE|os.O_WRONLY|os.O_TRUNC|os.O_APPEND, 0o644)
	if err != nil {
		return nil, err
	}
	w := &workerOutput{file: f, done: make(chan struct{}), shown: make(chan struct{})}
	ok := false
	defer func() {
		if !ok {
			w.close()
		}
	}()
	if w.outR, w.outW, err = os.Pipe(); err != nil {
		return nil, err
	}
	if w.errR, w.errW, err = os.Pipe(); err != nil {
		return nil, err
	}
	// A console that cannot be duplicated -- one the suite closed before it
	// called Main, say -- costs the copy to it, and not worker.log: the
	// copy writes to a nil file, which takes nothing.
	w.outC, _ = dupConsole(os.Stdout)
	w.errC, _ = dupConsole(os.Stderr)
	ok = true
	return w, nil
}

// dupConsole duplicates one of the driver's standard streams for a copy to
// write to. A write to os.Stdout or os.Stderr that finds its pipe closed
// ends the driver, by the os package's rule for those two files alone; a
// duplicate of the descriptor is not held to it, so a console that is gone
// costs the copy to it and nothing more.
func dupConsole(f *os.File) (*os.File, error) {
	// Hold the fork lock, as the os package does, so that no child forked
	// meanwhile inherits the descriptor before it is marked close-on-exec.
	syscall.ForkLock.RLock()
	defer syscall.ForkLock.RUnlock()
	fd, err := syscall.Dup(int(f.Fd()))
	if err != nil {
		return nil, err
	}
	syscall.CloseOnExec(fd)
	return os.NewFile(uintptr(fd), f.Name()), nil
}

// started begins the copying once the worker has started: the driver lets
// go of the worker's ends, so each pipe ends when the worker's tree has.
func (w *workerOutput) started() {
	if w == nil {
		return
	}
	_ = w.outW.Close()
	_ = w.errW.Close()
	w.copying = true
	var kept, shown sync.WaitGroup
	for _, c := range []struct{ r, console *os.File }{{w.outR, w.outC}, {w.errR, w.errC}} {
		backlog := make(chan []byte, consoleBacklog)
		kept.Go(func() {
			defer close(backlog)
			_, _ = io.Copy(keeper{w, backlog}, c.r)
		})
		shown.Go(func() {
			for p := range backlog {
				_, _ = c.console.Write(p)
			}
		})
	}
	go func() {
		kept.Wait()
		close(w.done)
	}()
	go func() {
		shown.Wait()
		close(w.shown)
	}()
}

// drain waits for the copying to end, and ends it when ctx does first: a
// process the worker left with its output is holding the pipes open, and
// what it has to say is not the worker's.
func (w *workerOutput) drain(ctx context.Context) {
	if w == nil || !w.copying {
		return
	}
	select {
	case <-w.done:
	case <-ctx.Done():
		_ = w.outR.Close()
		_ = w.errR.Close()
	}
}

// close releases everything, and leaves no file behind a worker that
// printed nothing, as most do. The console gets outputCloseGrace to take
// the last of the output; one still behind then is left to catch up on
// its own.
func (w *workerOutput) close() {
	for _, f := range []*os.File{w.outW, w.errW, w.outR, w.errR} {
		if f != nil {
			_ = f.Close()
		}
	}
	ended := !w.copying
	if w.copying {
		ctx, cancel := context.WithTimeout(context.Background(), outputCloseGrace)
		defer cancel()
		select {
		case <-w.done:
			ended = true
		case <-ctx.Done():
		}
		select {
		case <-w.shown:
		case <-ctx.Done():
		}
	}
	if fi, err := w.file.Stat(); ended && err == nil && fi.Size() == 0 {
		_ = os.Remove(w.file.Name())
	}
	_ = w.file.Close()
	for _, f := range []*os.File{w.outC, w.errC} {
		if f != nil {
			_ = f.Close()
		}
	}
}

// endedByStop reports whether e is how a worker ends of what the driver
// sends it to stop it: a death by the SIGTERM, or by the SIGKILL that
// follows when it does not exit in time; or, once quit says the driver
// sent SIGQUIT for its stacks, a death by that, or the exit 2 that Go's
// handler of SIGQUIT makes once it has printed them. Any other end is the
// worker's own, whatever the driver sent it: a death by another signal,
// or an exit with another status.
func endedByStop(e *exec.ExitError, quit bool) bool {
	ws, ok := e.Sys().(syscall.WaitStatus)
	switch {
	case !ok:
		return false
	case ws.Signaled():
		switch ws.Signal() {
		case syscall.SIGTERM, syscall.SIGKILL:
			return true
		case syscall.SIGQUIT:
			return quit
		}
		return false
	default:
		return quit && ws.ExitStatus() == 2
	}
}

// kept reports whether worker.log holds anything, which a file that
// outlasts the launch does.
func (w *workerOutput) kept() bool {
	if w == nil {
		return false
	}
	fi, err := w.file.Stat()
	return err == nil && fi.Size() > 0
}

// failure is why worker.log is incomplete, if it is.
func (w *workerOutput) failure() error {
	if w == nil {
		return nil
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.err
}

// keeper is where a copy of the worker's output goes: to worker.log as it
// comes, and to the console's backlog as the console keeps up. It never
// fails: a copy that stopped would leave the worker blocked on a full
// pipe.
type keeper struct {
	w       *workerOutput
	console chan<- []byte
}

func (k keeper) Write(p []byte) (int, error) {
	if _, err := k.w.file.Write(p); err != nil {
		k.w.mu.Lock()
		if k.w.err == nil {
			k.w.err = err
		}
		k.w.mu.Unlock()
	}
	select {
	case k.console <- slices.Clone(p): // the copy reuses p
	default: // the console is behind; the log has it
	}
	return len(p), nil
}
