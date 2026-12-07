package portable

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"
)

// Instance is the record of a running portable instance (run/instance.json).
type Instance struct {
	Home           string    `json:"home"`
	ServePID       int       `json:"serve_pid"`
	ServeStart     uint64    `json:"serve_start"`
	EnrichPID      int       `json:"enrich_pid"`
	PGPort         int       `json:"pg_port"`
	Listen         string    `json:"listen"`
	Version        string    `json:"version"`
	StartedAt      time.Time `json:"started_at"`
	DBUp           bool      `json:"db_up"`
	PGRestarts     int       `json:"pg_restarts"`
	EnrichRestarts int       `json:"enrich_restarts"`
	// EnrichDisabled: the enrich worker cannot run on this config, so no
	// enrich child runs; EnrichDisabledReason says why.
	EnrichDisabled       bool   `json:"enrich_disabled"`
	EnrichDisabledReason string `json:"enrich_disabled_reason,omitempty"`
}

// WriteInstance writes the record atomically (tmp file + rename), mode 0600.
func WriteInstance(path string, in Instance) error {
	b, err := json.Marshal(in)
	if err != nil {
		return err
	}
	tmp, err := os.CreateTemp(filepath.Dir(path), ".instance-*.tmp")
	if err != nil {
		return err
	}
	name := tmp.Name()
	fail := func(err error) error {
		tmp.Close()
		os.Remove(name)
		return err
	}
	if err := tmp.Chmod(0o600); err != nil {
		return fail(err)
	}
	if _, err := tmp.Write(b); err != nil {
		return fail(err)
	}
	if err := tmp.Close(); err != nil {
		os.Remove(name)
		return err
	}
	if err := os.Rename(name, path); err != nil {
		os.Remove(name)
		return err
	}
	return nil
}

// ReadInstance reads the record; a missing file yields an error satisfying
// errors.Is(err, os.ErrNotExist).
func ReadInstance(path string) (Instance, error) {
	b, err := os.ReadFile(path)
	if err != nil {
		return Instance{}, err
	}
	var in Instance
	if err := json.Unmarshal(b, &in); err != nil {
		return Instance{}, fmt.Errorf("parse %s: %w", path, err)
	}
	return in, nil
}

// ProcStartTime returns field 22 (starttime) of /proc/<pid>/stat. The comm
// field may contain spaces and parentheses, so parsing starts after the last ')'.
func ProcStartTime(pid int) (uint64, error) {
	b, err := os.ReadFile("/proc/" + strconv.Itoa(pid) + "/stat")
	if err != nil {
		return 0, err
	}
	s := string(b)
	i := strings.LastIndexByte(s, ')')
	if i < 0 {
		return 0, fmt.Errorf("malformed /proc/%d/stat", pid)
	}
	// Fields after ')' start at field 3 (state); starttime is field 22.
	fields := strings.Fields(s[i+1:])
	const idx = 22 - 3
	if len(fields) <= idx {
		return 0, fmt.Errorf("short /proc/%d/stat", pid)
	}
	return strconv.ParseUint(fields[idx], 10, 64)
}

// Live reports whether the record belongs to homeDir and its serve process
// still runs (same pid and same start time, so a reused pid does not count).
func (in Instance) Live(homeDir string) bool {
	if in.Home != homeDir {
		return false
	}
	st, err := ProcStartTime(in.ServePID)
	return err == nil && st == in.ServeStart
}
