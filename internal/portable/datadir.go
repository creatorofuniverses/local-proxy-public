package portable

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
)

// ErrDataVersionMismatch means the data directory was initialised by another
// Postgres major version (or is not a Postgres directory at all).
var ErrDataVersionMismatch = errors.New("portable: data directory belongs to another Postgres major version")

// CheckDataDir reports whether dataDir is fresh (missing or empty). A
// non-empty directory must carry PG_VERSION reading exactly wantMajor, with at
// most one trailing newline (the embedded-postgres library's own predicate,
// which wipes the directory when it fails). It never writes, creates or
// chmods anything.
func CheckDataDir(dataDir string, wantMajor int) (fresh bool, err error) {
	entries, err := os.ReadDir(dataDir)
	if errors.Is(err, os.ErrNotExist) {
		return true, nil
	}
	if err != nil {
		return false, err
	}
	if len(entries) == 0 {
		return true, nil
	}
	found := "none"
	b, err := os.ReadFile(filepath.Join(dataDir, "PG_VERSION"))
	switch {
	case err == nil:
		found = strings.TrimSuffix(string(b), "\n")
	case !errors.Is(err, os.ErrNotExist):
		return false, err
	}
	if found == strconv.Itoa(wantMajor) {
		return false, nil
	}
	return false, fmt.Errorf("%w: found=%q want=%d dir=%s", ErrDataVersionMismatch, found, wantMajor, dataDir)
}

// PostmasterState describes what postmaster.pid says about a data directory.
type PostmasterState int

const (
	PostmasterAbsent PostmasterState = iota
	PostmasterStale
	PostmasterLive
)

// resolve returns p with symlinks resolved; if p is gone it falls back to the
// cleaned absolute path.
func resolve(p string) (string, error) {
	abs, err := filepath.Abs(p)
	if err != nil {
		return "", err
	}
	if r, err := filepath.EvalSymlinks(abs); err == nil {
		return r, nil
	} else if !errors.Is(err, os.ErrNotExist) {
		return "", err
	}
	return abs, nil
}

// InspectPostmaster reads the pid on line 1 of dataDir/postmaster.pid. Live
// means the process is "postgres" (comm), is owned by our uid and runs in
// dataDir (its cwd, symlinks resolved on both sides: a postmaster chdirs to
// its data directory). Stale means only "provably no postmaster of ours": no
// such process, a process whose comm is not "postgres" (pid reuse), one owned
// by another uid, a postgres of ours running in another directory, or an
// unparsable file. Line 2 of the file is not trusted: it always names
// dataDir. Any other error reading /proc is returned, never Stale. Absent
// means there is no file. The pid is returned when it parsed.
func InspectPostmaster(dataDir string) (PostmasterState, int, error) {
	abs, err := filepath.Abs(dataDir)
	if err != nil {
		return PostmasterAbsent, 0, err
	}
	b, err := os.ReadFile(filepath.Join(abs, "postmaster.pid"))
	if errors.Is(err, os.ErrNotExist) {
		return PostmasterAbsent, 0, nil
	}
	if err != nil {
		return PostmasterAbsent, 0, err
	}
	lines := strings.Split(string(b), "\n")
	pid, perr := strconv.Atoi(strings.TrimSpace(lines[0]))
	if perr != nil || pid <= 0 {
		return PostmasterStale, 0, nil
	}
	proc := "/proc/" + strconv.Itoa(pid)
	comm, err := os.ReadFile(proc + "/comm")
	if errors.Is(err, os.ErrNotExist) {
		return PostmasterStale, pid, nil
	}
	if err != nil {
		return PostmasterAbsent, pid, fmt.Errorf("portable: reading %s/comm: %w", proc, err)
	}
	if strings.TrimSpace(string(comm)) != "postgres" {
		return PostmasterStale, pid, nil
	}
	fi, err := os.Stat(proc)
	if errors.Is(err, os.ErrNotExist) {
		return PostmasterStale, pid, nil
	}
	if err != nil {
		return PostmasterAbsent, pid, fmt.Errorf("portable: stat %s: %w", proc, err)
	}
	st, ok := fi.Sys().(*syscall.Stat_t)
	if !ok {
		return PostmasterAbsent, pid, fmt.Errorf("portable: no owner for %s", proc)
	}
	if int(st.Uid) != ownUID() {
		return PostmasterStale, pid, nil
	}
	cwd, err := os.Readlink(proc + "/cwd")
	if errors.Is(err, os.ErrNotExist) {
		return PostmasterStale, pid, nil
	}
	if err != nil {
		return PostmasterAbsent, pid, fmt.Errorf("portable: reading %s/cwd: %w", proc, err)
	}
	want, err := resolve(abs)
	if err != nil {
		return PostmasterAbsent, pid, err
	}
	if cwd != want {
		return PostmasterStale, pid, nil
	}
	return PostmasterLive, pid, nil
}

// ownUID is our uid (a var so tests can pretend a process is foreign).
var ownUID = os.Getuid
