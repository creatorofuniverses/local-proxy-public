package portable

import (
	"bufio"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
)

func TestLockHelper(t *testing.T) {
	path := os.Getenv("PORTABLE_LOCK_HELPER")
	if path == "" {
		t.Skip("helper only")
	}
	l, ok, err := TryLock(path)
	if err != nil || !ok {
		os.Stdout.WriteString("FAIL\n")
		os.Exit(1)
	}
	defer l.Unlock()
	os.Stdout.WriteString("LOCKED\n")
	// hold until the parent closes our stdin
	bufio.NewReader(os.Stdin).ReadByte()
}

func TestTryLockExclusiveAcrossProcesses(t *testing.T) {
	path := filepath.Join(t.TempDir(), "instance.lock")
	cmd := exec.Command(os.Args[0], "-test.run=^TestLockHelper$")
	cmd.Env = append(os.Environ(), "PORTABLE_LOCK_HELPER="+path)
	stdin, _ := cmd.StdinPipe()
	stdout, _ := cmd.StdoutPipe()
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	line, _ := bufio.NewReader(stdout).ReadString('\n')
	if line != "LOCKED\n" {
		stdin.Close()
		cmd.Wait()
		t.Fatalf("helper did not lock: %q", line)
	}
	l, ok, err := TryLock(path)
	if err != nil || ok || l != nil {
		t.Fatalf("want false,nil while held; got ok=%v err=%v", ok, err)
	}
	stdin.Close()
	cmd.Wait()
	l, ok, err = TryLock(path)
	if err != nil || !ok {
		t.Fatalf("want true after child exit; ok=%v err=%v", ok, err)
	}
	if err := l.Unlock(); err != nil {
		t.Fatal(err)
	}
}
