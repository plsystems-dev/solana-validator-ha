package ha

import (
	"github.com/sol-strategies/solana-validator-ha/internal/config"
	"github.com/stretchr/testify/require"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestRemediationPartialGossipCannotDemoteActive(t *testing.T) {
	cfg := createTestConfig()
	cfg.Failover.DryRun = false
	local := newLocalValidatorStub(t, 1000, cfg.Validator.Identities.ActivePubkey())
	cfg.Validator.RPCURL = local.url
	cfg.Cluster.RPCURLs = []string{newJSONRPCStub(t, map[string]any{"getClusterNodes": []any{map[string]any{"pubkey": "Vote111111111111111111111111111111111111111", "gossip": "185.0.0.2:8001"}}})}
	marker := filepath.Join(t.TempDir(), "demoted")
	cfg.Failover.Passive = config.Role{Command: "/usr/bin/touch", Args: []string{marker}}
	m := newTakeoverCandidate(t, cfg, "185.0.0.1")
	defer m.cancel()
	m.gossipState.SetRefreshNoOpForTest(false)
	for range 8 {
		m.ensureHAState()
	}
	require.NoFileExists(t, marker)
	require.True(t, m.localState.IsSelfActive())
}
func TestRemediationHealthTracksLoopObservationAndCommand(t *testing.T) {
	cfg := createTestConfig()
	local := newLocalValidatorStub(t, 1000, cfg.Validator.Identities.PassivePubkey())
	cfg.Validator.RPCURL = local.url
	cfg.Failover.DryRun = false
	cfg.Failover.Passive = config.Role{Command: "/bin/sh", Args: []string{"-c", "sleep 10"}}
	m := newTakeoverCandidate(t, cfg, "185.0.0.1")
	defer m.cancel()
	health := func() int {
		w := httptest.NewRecorder()
		m.handleHealth(w, httptest.NewRequest("GET", "/health", nil))
		return w.Code
	}
	require.Equal(t, http.StatusServiceUnavailable, health())
	m.cache.Observe(true)
	m.cache.CompleteLoop()
	require.Equal(t, http.StatusOK, health())
	require.Equal(t, "decision_loop_stale", m.healthReason(m.ctx, time.Now().Add(time.Minute)))
	m.cache.Observe(false)
	require.Equal(t, http.StatusServiceUnavailable, health())
	m.cache.Observe(true)
	m.metrics.RefreshMetrics()
	done := make(chan struct{})
	go func() { m.ensurePassive(); close(done) }()
	require.Eventually(t, func() bool { return m.cache.GetState().CommandInProgress }, time.Second, time.Millisecond)
	require.Equal(t, http.StatusServiceUnavailable, health())
	families, err := m.metrics.GetRegistry().Gather()
	require.NoError(t, err)
	for _, family := range families {
		if family.GetName() == "solana_validator_ha_failover_status" {
			require.Len(t, family.Metric, 1)
			require.Equal(t, "becoming_passive", family.Metric[0].Label[1].GetValue())
		}
	}
	m.cancel()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("command ignored manager cancellation")
	}
	require.Equal(t, http.StatusServiceUnavailable, health())
	require.False(t, m.cache.GetState().CommandInProgress)
	require.True(t, m.cache.GetState().CommandFailed)
}
func TestRemediationActiveReconcilesDespiteHealthyVotesOrRPCFailure(t *testing.T) {
	cfg := createTestConfig()
	local := newLocalValidatorStub(t, 1000, cfg.Validator.Identities.ActivePubkey())
	cfg.Validator.RPCURL = local.url
	cfg.Failover.DryRun = false
	marker := filepath.Join(t.TempDir(), "reconciled")
	cfg.Failover.Reconcile = config.Role{Command: "/bin/sh", Args: []string{"-c", `printf x >> "$1"; exit 1`, "test", marker}}
	m := newTakeoverCandidate(t, cfg, "185.0.0.1")
	defer m.cancel()
	for range 3 {
		m.ensureHAState()
	}
	data, err := os.ReadFile(marker)
	require.NoError(t, err)
	require.Equal(t, "x", string(data))
	require.True(t, m.localState.IsSelfActive())
	require.True(t, m.cache.GetState().CommandFailed)
	m.lastReconciledAt = time.Now().Add(-time.Minute)
	m.ensureHAState()
	data, err = os.ReadFile(marker)
	require.NoError(t, err)
	require.Equal(t, "xx", string(data))
}
func TestRemediationReconcilesRestartIntentWhilePassiveOrUnavailable(t *testing.T) {
	for _, runtimeState := range []string{"passive", "unavailable"} {
		t.Run(runtimeState, func(t *testing.T) {
			cfg := createTestConfig()
			cfg.Failover.DryRun = false
			local := newLocalValidatorStub(t, 1000, cfg.Validator.Identities.PassivePubkey())
			cfg.Validator.RPCURL = local.url
			if runtimeState == "unavailable" {
				cfg.Validator.RPCURL = unreachableRPCURL(t)
			}
			marker := filepath.Join(t.TempDir(), "restart-intent-reconciled")
			cfg.Failover.Reconcile = config.Role{Command: "/usr/bin/touch", Args: []string{marker}}
			m := newTakeoverCandidate(t, cfg, "185.0.0.1")
			defer m.cancel()
			m.gossipState.SetLastRefreshHadRPCErrorForTest(true)
			m.ensureHAState()
			require.FileExists(t, marker, "observer failure must not leave a durable passive restart intent unprocessed")
			require.False(t, m.cache.GetState().CommandInProgress)
		})
	}
}
