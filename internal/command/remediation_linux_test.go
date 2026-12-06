package command

import (
	"context"
	"errors"
	"github.com/stretchr/testify/require"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestRemediationTimeoutKillsDescendantsBeforeTheyCanAct(t *testing.T) {
	marker := filepath.Join(t.TempDir(), "late-action")
	err := Run(RunOptions{Command: "/bin/sh", Args: []string{"-c", `(sleep .3; touch "$1") & wait`, "test", marker}, Timeout: 40 * time.Millisecond})
	require.True(t, errors.Is(err, context.DeadlineExceeded), "%v", err)
	require.ErrorContains(t, err, "identity outcome is unconfirmed")
	time.Sleep(400 * time.Millisecond)
	_, err = os.Stat(marker)
	require.True(t, os.IsNotExist(err), "timed-out descendant performed a late action")
}
func TestRemediationCancellationInterruptsCommand(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	time.AfterFunc(20*time.Millisecond, cancel)
	start := time.Now()
	err := Run(RunOptions{Context: ctx, Command: "/bin/sh", Args: []string{"-c", "sleep 10"}})
	require.ErrorIs(t, err, context.Canceled)
	require.Less(t, time.Since(start), time.Second)
}
func TestRemediationNonStreamingDrainsBothPipes(t *testing.T) {
	err := Run(RunOptions{Command: "/bin/sh", Args: []string{"-c", "head -c 1048576 /dev/zero >&2; head -c 1048576 /dev/zero"}, Timeout: time.Second})
	require.NoError(t, err)
}
