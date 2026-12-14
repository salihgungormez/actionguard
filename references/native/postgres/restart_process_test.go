package postgres

// Test harness only: PostgreSQL daemons must not inherit os/exec capture pipes.
import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// Direct file descriptors avoid copy goroutines waiting for a daemon's EOF.
// A deadline still kills a stuck direct child. Nonzero exit/deadline errors are
// returned unchanged; WaitDelay is a one-second cleanup bound, never success.
func runLifecycle(ctx context.Context, binary string, args []string, log string) (int, error) {
	f, err := os.OpenFile(log, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0600)
	if err != nil {
		return -1, err
	}
	defer f.Close()
	cmd := exec.CommandContext(ctx, binary, args...)
	cmd.Stdout, cmd.Stderr = f, f
	cmd.WaitDelay = time.Second
	err = cmd.Run()
	code := -1
	if cmd.ProcessState != nil {
		code = cmd.ProcessState.ExitCode()
	}
	return code, err
}

func waitLifecycleFile(ctx context.Context, path string) error {
	ticker := time.NewTicker(5 * time.Millisecond)
	defer ticker.Stop()
	for {
		if _, err := os.Stat(path); err == nil {
			return nil
		} else if !os.IsNotExist(err) {
			return err
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
		}
	}
}

// Real child and descendant, no database/driver mocks. A bounded watchdog and
// explicit release keep this regression isolated to its own processes/files.
func TestLifecycleProcessHelper(t *testing.T) {
	mode := os.Getenv("AG2C_LIFECYCLE_HELPER")
	if mode == "" {
		return
	}
	dir := os.Getenv("AG2C_LIFECYCLE_DIR")
	switch mode {
	case "parent":
		child := exec.Command(os.Args[0], "-test.run=^TestLifecycleProcessHelper$")
		child.Env = append(os.Environ(), "AG2C_LIFECYCLE_HELPER=hold")
		child.Stdout, child.Stderr = os.Stdout, os.Stderr
		if err := child.Start(); err != nil {
			panic(err)
		}
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := waitLifecycleFile(ctx, filepath.Join(dir, "ready")); err != nil {
			_ = child.Process.Kill()
			panic(err)
		}
		fmt.Println("parent exited; descendant holds output")
		os.Exit(0)
	case "hold", "cancel":
		if err := os.WriteFile(filepath.Join(dir, "ready"), []byte(fmt.Sprint(os.Getpid())), 0600); err != nil {
			panic(err)
		}
		fmt.Println("helper ready")
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		if err := waitLifecycleFile(ctx, filepath.Join(dir, "release")); err != nil {
			os.Exit(8)
		}
		_ = os.WriteFile(filepath.Join(dir, "done"), []byte("done"), 0600)
		os.Exit(0)
	case "failure":
		fmt.Println("controlled exit 7")
		os.Exit(7)
	default:
		panic("unknown lifecycle helper")
	}
}
func lifecycleFixture(t *testing.T, mode string) (string, context.Context) {
	t.Helper()
	dir := t.TempDir()
	t.Setenv("AG2C_LIFECYCLE_HELPER", mode)
	t.Setenv("AG2C_LIFECYCLE_DIR", dir)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	t.Cleanup(cancel)
	t.Cleanup(func() {
		_ = os.WriteFile(filepath.Join(dir, "release"), []byte("release"), 0600)
		if mode == "parent" {
			cleanup, c := context.WithTimeout(context.Background(), 5*time.Second)
			defer c()
			if err := waitLifecycleFile(cleanup, filepath.Join(dir, "done")); err != nil {
				t.Error("owned descendant cleanup", err)
			}
		}
	})
	return dir, ctx
}
func TestLifecycleInheritedOutput(t *testing.T) {
	dir, ctx := lifecycleFixture(t, "parent")
	code, err := runLifecycle(ctx, os.Args[0], []string{"-test.run=^TestLifecycleProcessHelper$"}, filepath.Join(dir, "command.log"))
	if err != nil || code != 0 {
		t.Fatal(code, err)
	}
	if _, err = os.Stat(filepath.Join(dir, "done")); !os.IsNotExist(err) {
		t.Fatal("descendant did not retain output while Run returned", err)
	}
	b, err := os.ReadFile(filepath.Join(dir, "command.log"))
	if err != nil || !strings.Contains(string(b), "parent exited") {
		t.Fatal(string(b), err)
	}
}
func TestLifecyclePipeNegativeControl(t *testing.T) {
	_, ctx := lifecycleFixture(t, "parent")
	cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestLifecycleProcessHelper$")
	cmd.WaitDelay = 100 * time.Millisecond // bounded reproduction of the old EOF wait
	_, err := cmd.CombinedOutput()
	if !errors.Is(err, exec.ErrWaitDelay) {
		t.Fatal("broken capture must detect inherited pipe", err)
	}
}
func TestLifecycleExitFailure(t *testing.T) {
	dir, ctx := lifecycleFixture(t, "failure")
	code, err := runLifecycle(ctx, os.Args[0], []string{"-test.run=^TestLifecycleProcessHelper$"}, filepath.Join(dir, "command.log"))
	var exit *exec.ExitError
	if code != 7 || !errors.As(err, &exit) || exit.ExitCode() != 7 {
		t.Fatal("failure suppressed", code, err)
	}
}
func TestLifecycleCancellation(t *testing.T) {
	dir, watchdog := lifecycleFixture(t, "cancel")
	ctx, cancel := context.WithCancel(watchdog)
	defer cancel()
	result := make(chan error, 1)
	go func() {
		_, err := runLifecycle(ctx, os.Args[0], []string{"-test.run=^TestLifecycleProcessHelper$"}, filepath.Join(dir, "command.log"))
		result <- err
	}()
	if err := waitLifecycleFile(watchdog, filepath.Join(dir, "ready")); err != nil {
		t.Fatal(err)
	}
	cancel()
	select {
	case err := <-result:
		if err == nil || ctx.Err() != context.Canceled {
			t.Fatal("cancel suppressed", err)
		}
	case <-watchdog.Done():
		t.Fatal("direct child did not terminate")
	}
}
