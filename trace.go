//go:build unix

// Persisting a run to a results tree on disk.
//
// A run gets a timestamped directory under the results root, with a "latest"
// symlink pointing at it and an aggregate run.json. Each job gets a subdirectory
// holding its execution trace -- events.ndjson (machine-readable, one event per
// line) and test_log (human-readable) -- its result.json, any files the job
// itself wrote with JobContext.WriteArtifact, and, under <service>/<node>/, the
// artifacts collected from its services: files at the top of the directory are
// the job's, directories are its services'. The driver builds the run
// directory; the worker fills in each job's subdirectory.

package torx

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"
)

// The files the framework writes at the top of a job's results directory. A
// job artifact lands beside them and may not take their names (see
// reservedJobFile).
const (
	eventsFile  = "events.ndjson"
	testLogFile = "test_log"
	resultFile  = "result.json"
	// workerLogFile is the worker process's own output, which the
	// SelfExecLauncher keeps.
	workerLogFile = "worker.log"
)

// reservedJobFile reports whether name is one of the framework's own files in a
// job's results directory, in any letter case: on a case-insensitive
// filesystem, the default on macOS, a case variant of the name is the same
// file, and an artifact written under one would truncate the open trace or be
// overwritten by the final result.json.
func reservedJobFile(name string) bool {
	return strings.EqualFold(name, eventsFile) || strings.EqualFold(name, testLogFile) || strings.EqualFold(name, resultFile) ||
		strings.EqualFold(name, workerLogFile)
}

// teeSink fans each event out to several sinks.
type teeSink struct{ sinks []EventSink }

func (t teeSink) Emit(e Event) {
	for _, s := range t.sinks {
		s.Emit(e)
	}
}

// traceSink persists a job's event timeline to its results directory, as both a
// machine-readable events.ndjson (one event per line) and a human-readable
// test_log. It is safe for concurrent use, since a job may emit from several
// goroutines.
type traceSink struct {
	mu     sync.Mutex
	events *os.File
	human  *os.File
	enc    *json.Encoder
	// err is the first write failure. Emit sites cannot act on an error (see
	// EventSink), so it is retained and surfaced by Close: a trace that opened
	// fine and then truncated -- a disk that filled mid-run -- must still be
	// reported, not pass for a complete record.
	err error
}

// newTraceSink opens the trace files in dir, starting each over.
func newTraceSink(dir string) (*traceSink, error) {
	return openTraceSink(dir, os.O_WRONLY|os.O_TRUNC)
}

// openTraceSink opens the trace files in dir for writing, creating one that
// is not there; how is the access mode, with os.O_TRUNC or os.O_APPEND.
func openTraceSink(dir string, how int) (*traceSink, error) {
	open := func(name string) (*os.File, error) {
		return os.OpenFile(filepath.Join(dir, name), os.O_CREATE|how, 0o666)
	}
	events, err := open(eventsFile)
	if err != nil {
		return nil, err
	}
	human, err := open(testLogFile)
	if err != nil {
		_ = events.Close()
		return nil, err
	}
	return &traceSink{events: events, human: human, enc: json.NewEncoder(events)}, nil
}

// appendTrace adds events to the end of the trace in dir. It is how the
// driver's own events of a job reach the job's trace: the worker, which wrote
// the trace, is gone by the time the driver has anything to say of it. A
// worker that died before it opened a trace left none, and the events start
// one. A worker killed as it wrote an event left files that end partway
// through a line, which is ended first, so that the driver's events are
// lines of their own: in test_log, the line as it was cut; in
// events.ndjson, a record cut short is dropped, since a reader of the
// records would stop at it and never reach the driver's. The event cut
// short is the only one lost.
func appendTrace(dir string, events []Event) error {
	s, err := openTraceSink(dir, os.O_RDWR|os.O_APPEND)
	if err != nil {
		return fmt.Errorf("results: trace: %w", err)
	}
	if err := endRecord(s.events); err != nil {
		s.err = err
	}
	if err := endLine(s.human); err != nil && s.err == nil {
		s.err = err
	}
	for _, e := range events {
		s.Emit(e)
	}
	return s.Close()
}

// endLine ends the line f, open to read and to append, ends partway
// through, if it does.
func endLine(f *os.File) error {
	fi, err := f.Stat()
	if err != nil || fi.Size() == 0 {
		return err
	}
	last := make([]byte, 1)
	if _, err := f.ReadAt(last, fi.Size()-1); err != nil {
		return err
	}
	if last[0] == '\n' {
		return nil
	}
	_, err = f.Write([]byte{'\n'})
	return err
}

// endRecord ends the last record of f, a line of JSON in a file open to
// read and to append, if the file ends partway through it: a record that is
// whole but for its newline gets one, and one cut short is dropped.
func endRecord(f *os.File) error {
	fi, err := f.Stat()
	if err != nil {
		return err
	}
	start, err := lastLine(f, fi.Size())
	if err != nil || start == fi.Size() {
		return err
	}
	tail := make([]byte, fi.Size()-start)
	if n, err := f.ReadAt(tail, start); n < len(tail) {
		return err
	}
	if json.Valid(tail) {
		_, err = f.Write([]byte{'\n'})
		return err
	}
	return f.Truncate(start)
}

// lastLine is where the last line of f, of size bytes, starts: just past
// its last newline, or at 0 if it has none.
func lastLine(f *os.File, size int64) (int64, error) {
	buf := make([]byte, 64<<10)
	for end := size; end > 0; {
		start := max(end-int64(len(buf)), 0)
		chunk := buf[:end-start]
		if n, err := f.ReadAt(chunk, start); n < len(chunk) {
			return 0, err
		}
		if i := bytes.LastIndexByte(chunk, '\n'); i >= 0 {
			return start + int64(i) + 1, nil
		}
		end = start
	}
	return 0, nil
}

// removeEarlierRun removes from dir the trace and the result.json an earlier
// run into it left. It tries each, one it cannot remove leaving the others
// to go, and reports the first it could not.
func removeEarlierRun(dir string) error {
	var first error
	for _, name := range []string{eventsFile, testLogFile, resultFile} {
		if err := os.Remove(filepath.Join(dir, name)); err != nil && !errors.Is(err, os.ErrNotExist) && first == nil {
			first = fmt.Errorf("results: %w", err)
		}
	}
	return first
}

// Emit appends the event to both trace files, retaining the first failure.
func (s *traceSink) Emit(e Event) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.enc.Encode(e); err != nil && s.err == nil {
		s.err = err
	}
	if _, err := fmt.Fprintln(s.human, renderEvent(e)); err != nil && s.err == nil {
		s.err = err
	}
}

// Close closes the trace files and reports the first error the trace hit: a
// write that failed mid-run, or the closes themselves.
func (s *traceSink) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	err := s.err
	if cerr := s.events.Close(); err == nil {
		err = cerr
	}
	if cerr := s.human.Close(); err == nil {
		err = cerr
	}
	if err != nil {
		return fmt.Errorf("results: trace: %w", err)
	}
	return nil
}

// renderEvent formats an event as one human-readable test_log line:
// "<time> [<component>] <file:line> <tag> <text>", where tag is the level (log
// events) or the kind (lifecycle events).
func renderEvent(e Event) string {
	ts := e.Time.Format("15:04:05.000")
	comp := ""
	if e.Component != "" {
		comp = "[" + e.Component + "]"
	}
	site := ""
	if e.Site != nil {
		site = fmt.Sprintf("%s:%d", e.Site.File, e.Site.Line)
	}
	tag, text := eventTagText(e)
	return fmt.Sprintf("%s %-9s %-20s %-8s %s", ts, comp, site, tag, text)
}

func eventTagText(e Event) (tag, text string) {
	switch e.Kind {
	case EventLog:
		tag = strings.ToUpper(e.Level)
		if tag == "" {
			tag = "INFO"
		}
		return tag, e.Message
	case EventRunning:
		return "RUNNING", e.Source
	case EventFinished:
		return "FINISHED", e.Message
	default:
		return string(e.Kind), e.Message
	}
}

// sanitizeID encodes a variant id as a single safe path component. It
// percent-encodes the path separator, the percent sign itself, and any control
// byte; the encoding is reversible and therefore injective, so two distinct
// variant ids never collapse to the same directory (a plain '/' -> '_'
// substitution would). Everything else a variant id may contain -- the [ ] = ,
// and quotes from JSON-encoded values -- is legal in a POSIX filename and is kept
// for readability.
func sanitizeID(id string) string {
	var b strings.Builder
	for i := range len(id) {
		c := id[i]
		if c == '/' || c == '%' || c < 0x20 {
			fmt.Fprintf(&b, "%%%02X", c)
			continue
		}
		b.WriteByte(c)
	}
	return b.String()
}

// A variant directory name is bounded: filesystems cap a path component
// (commonly 255 bytes), while variant ids grow without bound as parameters are
// added. maxVariantDirName is the ceiling on the component torx emits, and
// variantDigestHexLen is how much of the full id's hex SHA-256 a bounded name
// carries.
const (
	maxVariantDirName   = 200
	variantDigestHexLen = 32
)

// variantDirName maps a variant id to its results-directory component. An id
// whose sanitized form fits maxVariantDirName is used as-is. A longer id
// becomes a readable prefix of the sanitized form plus the truncated hex
// SHA-256 of the full id, joined by "%-". The two forms can never collide:
// sanitizeID emits '%' only as an escape followed by two hex digits, so no
// unbounded name contains "%-", and two bounded names agree only when their
// digests -- and so, collisions aside, their full ids -- agree. The full id is
// not recoverable from a bounded name; result.json inside the directory
// carries it.
func variantDirName(id string) string {
	s := sanitizeID(id)
	if len(s) <= maxVariantDirName {
		return s
	}
	sum := sha256.Sum256([]byte(id))
	digest := hex.EncodeToString(sum[:])[:variantDigestHexLen]
	prefix := s[:maxVariantDirName-len(digest)-2]
	// Do not cut a percent-escape in half: drop a trailing "%" or "%X" fragment.
	if n := len(prefix); prefix[n-1] == '%' {
		prefix = prefix[:n-1]
	} else if n >= 2 && prefix[n-2] == '%' {
		prefix = prefix[:n-2]
	}
	return prefix + "%-" + digest
}

// jobResultsDir creates and returns the per-variant directory under runDir. It
// returns "" with a nil error when runDir is empty (the run is not persisting
// results); an error means the run wanted the directory and it could not be
// created.
func jobResultsDir(runDir, id string) (string, error) {
	if runDir == "" {
		return "", nil
	}
	dir := filepath.Join(runDir, variantDirName(id))
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return "", fmt.Errorf("results: create variant directory: %w", err)
	}
	return dir, nil
}

// writeResultJSON writes res as result.json in dir; dir == "" (the run is not
// persisting results) is a no-op.
func writeResultJSON(dir string, res JobResult) error {
	if dir == "" {
		return nil
	}
	b, err := json.MarshalIndent(res, "", "  ")
	if err != nil {
		return fmt.Errorf("results: encode result.json: %w", err)
	}
	if err := os.WriteFile(filepath.Join(dir, resultFile), b, 0o644); err != nil {
		return fmt.Errorf("results: %w", err)
	}
	return nil
}

// runStamp is the layout of the timestamp that names a minted run directory:
// UTC to the second, in characters no filesystem or shell objects to.
const runStamp = "2006-01-02T15-04-05Z"

// MakeRunDir creates a fresh run directory under root and returns its path. It
// is what the driver does for RunOptions.ResultsDir, exported for a launcher
// that must know the run directory before the run starts (see
// RunOptions.RunDir): the launcher mints the directory here, writes its own
// record into it, and then runs the suite with RunDir set to the result, so its
// results tree is the same shape as a bare ResultsDir run's.
//
// The directory is named after the UTC time to the second plus a random suffix,
// so two runs started in the same second under the same root never share one,
// and root/latest is repointed at it by an atomic rename, so a concurrent
// reader never sees the link missing or half-written. Repointing is a
// best-effort convenience and never fails the mint. root is created if it does
// not exist.
func MakeRunDir(root string) (string, error) {
	return makeRunDir(root, time.Now().UTC().Format(runStamp))
}

// makeRunDir creates a unique run directory under root, names it after stamp,
// repoints a "latest" symlink at it, and returns it. A one-second timestamp is
// not unique on its own: two runs started in the same second under the same root
// would otherwise share a directory and truncate each other's traces, results,
// and run.json. MkdirTemp appends a random suffix and creates the directory
// exclusively, so each run gets its own. It is the seam under MakeRunDir that
// tests use to force a shared stamp.
func makeRunDir(root, stamp string) (string, error) {
	if err := os.MkdirAll(root, 0o755); err != nil {
		return "", err
	}
	dir, err := os.MkdirTemp(root, stamp+"-")
	if err != nil {
		return "", err
	}
	// MkdirTemp creates the directory 0700, the right default for a temporary
	// file and the wrong one here: the root above and the per-variant
	// directories below are 0755, and a results tree is meant to be read by
	// others (a CI artifact, a shared results host), so the run directory must
	// not be the one closed node in it.
	if err := os.Chmod(dir, 0o755); err != nil {
		return "", err
	}
	repointLatest(root, filepath.Base(dir))
	return dir, nil
}

// repointLatest moves root/latest to point at name via a temporary symlink and a
// rename, so a concurrent run never observes a missing or half-written link (the
// rename is atomic). The temporary name embeds the unique run name so parallel
// runs do not collide on it. Updating the convenience link is best-effort and
// never fails the run.
func repointLatest(root, name string) {
	tmp := filepath.Join(root, ".latest."+name)
	latest := filepath.Join(root, "latest")
	_ = os.Remove(tmp)
	if err := os.Symlink(name, tmp); err != nil {
		return
	}
	if err := os.Rename(tmp, latest); err != nil {
		_ = os.Remove(tmp)
	}
}

// writeRunJSON writes the aggregate run.json in dir, returning any error so the
// caller can surface a failure to persist the run summary.
func writeRunJSON(dir string, suite SuiteResult) error {
	b, err := suite.JSON()
	if err != nil {
		return err
	}
	return os.WriteFile(filepath.Join(dir, "run.json"), b, 0o644)
}
