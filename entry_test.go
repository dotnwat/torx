package torx

import (
	"path/filepath"
	"testing"
	"time"
)

func TestDriverMainRunDirExclusiveFlags(t *testing.T) {
	// Naming both an exact run directory and a results root is a contradiction,
	// rejected as a usage error before discovery or any run.
	if got := driverMain([]string{"-run-dir", t.TempDir(), "-results-dir", "elsewhere"}); got != 2 {
		t.Fatalf("driverMain = %d, want usage error 2", got)
	}
}

func TestDriverMainBadParamsFile(t *testing.T) {
	// An unreadable -params file is a usage error, caught before discovery or
	// any run.
	if got := driverMain([]string{"-params", filepath.Join(t.TempDir(), "absent.json")}); got != 2 {
		t.Fatalf("driverMain = %d, want usage error 2", got)
	}
}

// writerFunc is a function that is an io.Writer.
type writerFunc func([]byte) (int, error)

func (f writerFunc) Write(p []byte) (int, error) { return f(p) }

// The launch that emits a warning does not wait on a console that does not
// keep up, however many warnings it is behind: what it cannot take, the
// trace has.
func TestDriverWarningsDropWhatTheConsoleCannotTake(t *testing.T) {
	release := make(chan struct{})
	d := newDriverWarnings(writerFunc(func(p []byte) (int, error) {
		<-release
		return len(p), nil
	}))
	emitted := make(chan struct{})
	go func() {
		defer close(emitted)
		for range 2*consoleBacklog + 1 {
			d.Emit(Event{Kind: EventLog, Component: driverComponent, Level: "warn", Message: "behind"})
		}
	}()
	select {
	case <-emitted:
	case <-time.After(10 * time.Second):
		t.Fatal("Emit waited on a console that does not keep up")
	}
	close(release)
	d.close()
}
