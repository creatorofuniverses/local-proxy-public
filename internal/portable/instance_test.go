package portable

import (
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestInstanceRoundTrip(t *testing.T) {
	p := filepath.Join(t.TempDir(), "instance.json")
	if _, err := ReadInstance(p); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("want ErrNotExist, got %v", err)
	}
	in := Instance{Home: "/h", ServePID: 5, ServeStart: 99, EnrichPID: 6, PGPort: 5433,
		Listen: "127.0.0.1:8080", Version: "v1", StartedAt: time.Unix(1700000000, 0).UTC(),
		DBUp: true, PGRestarts: 1, EnrichRestarts: 2}
	if err := WriteInstance(p, in); err != nil {
		t.Fatal(err)
	}
	st, _ := os.Stat(p)
	if st.Mode().Perm() != 0o600 {
		t.Fatalf("mode %v", st.Mode().Perm())
	}
	got, err := ReadInstance(p)
	if err != nil {
		t.Fatal(err)
	}
	if !got.StartedAt.Equal(in.StartedAt) {
		t.Fatal("time differs")
	}
	got.StartedAt = in.StartedAt
	if got != in {
		t.Fatalf("got %+v want %+v", got, in)
	}
}

func TestProcStartTimeOfSelf(t *testing.T) {
	a, err := ProcStartTime(os.Getpid())
	if err != nil || a == 0 {
		t.Fatalf("a=%d err=%v", a, err)
	}
	b, _ := ProcStartTime(os.Getpid())
	if a != b {
		t.Fatal("unstable")
	}
}

func TestLiveRejectsOtherHomeAndReusedPID(t *testing.T) {
	st, err := ProcStartTime(os.Getpid())
	if err != nil {
		t.Fatal(err)
	}
	ok := Instance{Home: "/h", ServePID: os.Getpid(), ServeStart: st}
	if !ok.Live("/h") {
		t.Fatal("should be live")
	}
	if ok.Live("/other") {
		t.Fatal("other home must not be live")
	}
	reused := Instance{Home: "/h", ServePID: os.Getpid(), ServeStart: st + 1}
	if reused.Live("/h") {
		t.Fatal("reused pid must not be live")
	}
}
