package owner

import (
	"errors"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"testing"
	"time"
)

func TestSecondAcquireFailsUntilRelease(t *testing.T) {
	dir := t.TempDir()
	a, err := Acquire(dir)
	if err != nil {
		t.Fatal(err)
	}
	if b, err := Acquire(dir); !errors.Is(err, ErrHeld) {
		if b != nil {
			b.Release()
		}
		t.Fatalf("second acquire: %v, want ErrHeld", err)
	}
	if err = a.Release(); err != nil {
		t.Fatal(err)
	}
	if err = a.Release(); err != nil {
		t.Fatalf("release must be idempotent: %v", err)
	}
	c, err := Acquire(dir)
	if err != nil {
		t.Fatalf("acquire after release: %v", err)
	}
	c.Release()
}

func TestAcquireCreatesPrivateDirAndWritesPID(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "nested", "data")
	l, err := Acquire(dir)
	if err != nil {
		t.Fatal(err)
	}
	// Windows locks a byte range rather than using POSIX advisory flock. A
	// second handle cannot read that range while the owner holds the lock.
	// PID is diagnostic only; verify it after releasing the isolated lock.
	if err = l.Release(); err != nil {
		t.Fatal(err)
	}
	b, err := os.ReadFile(filepath.Join(dir, "owner.lock"))
	if err != nil || string(b) != strconv.Itoa(os.Getpid())+"\n" {
		t.Fatalf("pid file %q %v", b, err)
	}
}

// TestCrossProcessExclusionAndCrashRecovery re-executes this test binary as the
// competing process, then kills it to prove the OS drops the lock on a crash.
func TestCrossProcessExclusionAndCrashRecovery(t *testing.T) {
	if dir := os.Getenv("OWNER_HELPER_DIR"); dir != "" {
		if _, err := Acquire(dir); err != nil {
			os.Exit(3)
		}
		os.Stdout.WriteString("held\n")
		time.Sleep(time.Minute)
		return
	}
	dir := t.TempDir()
	cmd := exec.Command(os.Args[0], "-test.run=TestCrossProcessExclusionAndCrashRecovery")
	cmd.Env = append(os.Environ(), "OWNER_HELPER_DIR="+dir)
	out, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err = cmd.Start(); err != nil {
		t.Fatal(err)
	}
	defer cmd.Process.Kill()
	buf := make([]byte, 5)
	if _, err = io.ReadFull(out, buf); err != nil || string(buf) != "held\n" {
		t.Fatalf("helper did not acquire: %q %v", buf, err)
	}
	if l, err := Acquire(dir); !errors.Is(err, ErrHeld) {
		if l != nil {
			l.Release()
		}
		t.Fatalf("while other process holds: %v, want ErrHeld", err)
	}
	cmd.Process.Kill()
	cmd.Wait()
	var l *Lock
	for i := 0; i < 50; i++ {
		if l, err = Acquire(dir); err == nil {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	if err != nil {
		t.Fatalf("lock not freed after process death: %v", err)
	}
	l.Release()
}
