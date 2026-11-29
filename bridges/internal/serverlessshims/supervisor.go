package serverlessshims

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"os/exec"
	"strconv"
	"sync"
	"syscall"
	"time"
)

// ParseEntrypointArgs extracts the child command and arguments after "--" (if any).
func ParseEntrypointArgs(args []string) (string, []string) {
	for i, a := range args {
		if a == "--" {
			if i+1 < len(args) {
				return args[i+1], args[i+2:]
			}
			return "", nil
		}
	}
	if len(args) > 0 {
		return args[0], args[1:]
	}
	return "", nil
}

// ChildSupervisor manages an optional child runtime entrypoint (e.g. /lambda-entrypoint.sh).
type ChildSupervisor struct {
	cmdPath    string
	cmdArgs    []string
	cfg        Config
	runtimeAPI string
	dispatcher *Dispatcher

	mu     sync.Mutex
	cmd    *exec.Cmd
	doneCh chan struct{}
}

// NewChildSupervisor creates a supervisor for cmdPath and cmdArgs.
func NewChildSupervisor(cmdPath string, cmdArgs []string, cfg Config, runtimeAPI string, dispatcher *Dispatcher) *ChildSupervisor {
	return &ChildSupervisor{
		cmdPath:    cmdPath,
		cmdArgs:    cmdArgs,
		cfg:        cfg,
		runtimeAPI: runtimeAPI,
		dispatcher: dispatcher,
		doneCh:     make(chan struct{}),
	}
}

// Start launches the child process with AWS_LAMBDA_RUNTIME_API injected.
func (s *ChildSupervisor) Start(ctx context.Context) error {
	if s.cmdPath == "" {
		return nil
	}

	cmd := exec.Command(s.cmdPath, s.cmdArgs...)
	cmd.Stdout = os.Stdout
	cmd.Stderr = os.Stderr
	cmd.Stdin = os.Stdin
	cmd.Env = append(os.Environ(),
		"AWS_LAMBDA_RUNTIME_API="+s.runtimeAPI,
		"AWS_LAMBDA_FUNCTION_NAME="+s.cfg.FunctionName,
		"AWS_LAMBDA_FUNCTION_VERSION="+s.cfg.FunctionRevision,
		"AWS_LAMBDA_FUNCTION_MEMORY_SIZE="+strconv.Itoa(s.cfg.MemoryMB),
		"AWS_REGION="+s.cfg.AWSRegion,
		"AWS_DEFAULT_REGION="+s.cfg.AWSRegion,
	)

	if err := cmd.Start(); err != nil {
		return fmt.Errorf("serverlessshims: start child %q: %w", s.cmdPath, err)
	}

	s.mu.Lock()
	s.cmd = cmd
	s.mu.Unlock()

	go func() {
		defer close(s.doneCh)
		err := cmd.Wait()
		if err != nil && ctx.Err() == nil {
			slog.Error("lambda runtime child exited unexpectedly", "error", err.Error())
			s.dispatcher.SetInitFailed("child process exited: " + err.Error())
		}
	}()

	return nil
}

// Stop notifies extensions with SHUTDOWN and gracefully terminates the child process.
func (s *ChildSupervisor) Stop(ctx context.Context) error {
	s.dispatcher.BroadcastShutdown("spindown")

	s.mu.Lock()
	cmd := s.cmd
	s.mu.Unlock()
	if cmd == nil || cmd.Process == nil {
		return nil
	}

	_ = cmd.Process.Signal(syscall.SIGTERM)

	timer := time.NewTimer(5 * time.Second)
	defer timer.Stop()

	select {
	case <-s.doneCh:
		return nil
	case <-ctx.Done():
		_ = cmd.Process.Kill()
		return errors.New("child supervisor shutdown timed out")
	case <-timer.C:
		_ = cmd.Process.Kill()
		<-s.doneCh
		return nil
	}
}
