package command

import (
	"bytes"
	"context"
	"fmt"
	"os/exec"
	"strings"
	"time"

	"github.com/charmbracelet/lipgloss"
	"github.com/charmbracelet/log"
	"github.com/sol-strategies/solana-validator-ha/internal/logging"
)

var (
	stderrStyle = lipgloss.NewStyle().Foreground(lipgloss.Color("124"))
	stdoutStyle = lipgloss.NewStyle().Foreground(lipgloss.Color("28"))
)

// RunOptions are the options for running a command
type RunOptions struct {
	Context      context.Context
	Timeout      time.Duration
	Name         string
	Command      string
	Args         []string
	Env          map[string]string
	DryRun       bool
	StreamOutput bool
	LoggerPrefix string
	LoggerArgs   []any
}

// Run runs a command with the given options.
// A bounded context covers the command and its process group. A deadline means
// the identity outcome is unknown and must be reconciled from fresh state.
func Run(opts RunOptions) error {
	logger := logging.New(opts.LoggerPrefix, fmt.Sprintf("command %s", opts.Name))
	envString := ""
	for key, value := range opts.Env {
		envString += fmt.Sprintf("%s=%s ", key, value)
	}
	runMsg := fmt.Sprintf("%s %s %s", envString, opts.Command, strings.Join(opts.Args, " "))
	runMsg = strings.TrimSpace(runMsg)

	logger.Info(logging.Redact(runMsg), "dry_run", opts.DryRun)

	// if dry run, skip command execution
	if opts.DryRun {
		logger.Debug("command execution skipped - dry run")
		return nil
	}

	// execute command for realsies
	ctx := opts.Context
	if ctx == nil {
		ctx = context.Background()
	}
	timeout := opts.Timeout
	if timeout == 0 {
		timeout = 2 * time.Minute
		if deadline, ok := ctx.Deadline(); ok {
			timeout = time.Until(deadline)
		}
	}
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	cmd := exec.CommandContext(ctx, opts.Command, opts.Args...)
	configureProcessGroup(cmd)
	cmd.Cancel = func() error { return killProcessGroup(cmd) }
	defer func() { _ = killProcessGroup(cmd) }()

	// Set environment variables if provided
	if len(opts.Env) > 0 {
		cmd.Env = make([]string, 0, len(opts.Env))
		for key, value := range opts.Env {
			cmd.Env = append(cmd.Env, fmt.Sprintf("%s=%s", strings.TrimSpace(key), strings.TrimSpace(value)))
		}
	}

	err := runWithStreaming(cmd, logger, opts.StreamOutput)
	if ctx.Err() != nil {
		return fmt.Errorf("command cancelled; identity outcome is unconfirmed: %w", ctx.Err())
	}
	return err
}

// os/exec copies both streams concurrently; retaining only a bounded diagnostic
// tail also makes non-streaming commands safe against full stderr pipes.
func runWithStreaming(cmd *exec.Cmd, logger *log.Logger, stream ...bool) error {
	enabled := len(stream) == 0 || stream[0]
	stdout := &streamWriter{logger: logger, stream: "stdout", quiet: !enabled}
	stderr := &streamWriter{logger: logger, stream: "stderr", quiet: !enabled}
	cmd.Stdout, cmd.Stderr = stdout, stderr
	cmd.WaitDelay = time.Second
	err := cmd.Run()
	stdout.flush()
	stderr.flush()
	if err != nil {
		if tail := strings.TrimSpace(string(stderr.tail)); tail != "" {
			err = fmt.Errorf("%w; stderr tail: %s", err, tail)
		}
		err = logging.RedactError(err)
		logger.Error("command did not complete cleanly; outcome must be verified", "error", err)
		return err
	}
	logger.Debug("command completed successfully")
	return nil
}

const stderrTailLimit = 4096

// streamWriter logs complete lines or bounded chunks of long lines. Only
// stderr retains a diagnostic tail; neither stream buffers unlimited output.
// os/exec owns each writer until Run returns, then the caller flushes it.
type streamWriter struct {
	logger    *log.Logger
	stream    string
	pending   []byte
	tail      []byte
	quiet     bool
	oversized bool
}

func (w *streamWriter) Write(p []byte) (int, error) {
	n := len(p)
	for len(p) > 0 {
		end := bytes.IndexByte(p, '\n')
		if end < 0 {
			end = len(p) - 1
		}
		part := p[:end+1]
		p = p[end+1:]
		if len(w.pending)+len(part) > stderrTailLimit {
			w.oversized = true
			w.pending = w.pending[:0]
		}
		if !w.oversized {
			w.pending = append(w.pending, part...)
		}
		if part[len(part)-1] == '\n' {
			w.flush()
		}
	}
	return n, nil
}
func (w *streamWriter) flush() {
	if len(w.pending) == 0 && !w.oversized {
		return
	}
	line := "[oversized command output line omitted]"
	if !w.oversized {
		line = logging.Redact(strings.TrimRight(string(w.pending), "\r\n"))
	}
	if w.stream == "stderr" {
		w.tail = append(w.tail, []byte(line+"\n")...)
		if len(w.tail) > stderrTailLimit {
			w.tail = []byte(line + "\n")
		}
	}
	if !w.quiet {
		w.logger.Info(styledStreamOutputString(w.stream, line))
	}
	w.pending = w.pending[:0]
	w.oversized = false
}
func runWithoutStreaming(cmd *exec.Cmd, logger *log.Logger) error {
	return runWithStreaming(cmd, logger, false)
}

// styledStreamOutputString creates a styled string for stream output
func styledStreamOutputString(stream string, text string) string {
	streamStyle := stdoutStyle
	if stream == "stderr" {
		streamStyle = stderrStyle
	}
	return fmt.Sprintf("%s %s", streamStyle.Render(">"), text)
}
