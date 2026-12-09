package owner

import (
	"errors"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"
)

func TestProviderOwnerAcrossDirectories(t *testing.T) {
	first, err := AcquireProvider(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer first.Release()
	for _, dir := range []string{"", t.TempDir()} {
		if second, err := AcquireProvider(dir); !errors.Is(err, ErrHeld) {
			if second != nil {
				second.Release()
			}
			t.Fatal("competing provider admitted", err)
		}
	}
	if err = first.Release(); err != nil {
		t.Fatal(err)
	}
	next, err := AcquireProvider(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer next.Release()
	if err = first.Release(); err != nil {
		t.Fatal(err)
	}
	if other, err := AcquireProvider(""); !errors.Is(err, ErrHeld) {
		if other != nil {
			other.Release()
		}
		t.Fatal("old release cleared active owner", err)
	}
}

func TestProviderOwnerCrossProcess(t *testing.T) {
	if dir := os.Getenv("HUB_PROVIDER_LOCK_TEST_DIR"); dir != "" {
		lock, err := AcquireProvider(dir)
		if err != nil {
			os.Exit(3)
		}
		defer lock.Release()
		_, _ = os.Stdout.WriteString("held\n")
		time.Sleep(time.Minute)
		return
	}
	dir := filepath.Join(t.TempDir(), "provider")
	cmd := exec.Command(os.Args[0], "-test.run=^TestProviderOwnerCrossProcess$")
	cmd.Env = append(os.Environ(), "HUB_PROVIDER_LOCK_TEST_DIR="+dir)
	out, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err = cmd.Start(); err != nil {
		t.Fatal(err)
	}
	defer func() { _ = cmd.Process.Kill(); _ = cmd.Wait() }()
	ready := make(chan error, 1)
	go func() {
		b := make([]byte, 5)
		_, err := io.ReadFull(out, b)
		if err == nil && string(b) != "held\n" {
			err = errors.New("invalid child readiness")
		}
		ready <- err
	}()
	select {
	case err = <-ready:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("child not ready")
	}
	if p, err := AcquireProvider(dir); !errors.Is(err, ErrHeld) {
		if p != nil {
			p.Release()
		}
		t.Fatal("cross-process conflict not detected", err)
	}
	if err = cmd.Process.Kill(); err != nil {
		t.Fatal(err)
	}
	_ = cmd.Wait()
	p, err := AcquireProvider(dir)
	if err != nil {
		t.Fatal("provider lock retained after crash", err)
	}
	defer p.Release()
}
