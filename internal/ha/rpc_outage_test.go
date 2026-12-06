package ha

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/sol-strategies/solana-validator-ha/internal/config"
	"github.com/stretchr/testify/require"
)

func TestRPCOutagePreservesBothRoles(t *testing.T) {
	for _, role := range []string{"active", "passive"} {
		for _, failure := range []string{"method-not-found-and-forbidden", "rate-limited", "timeout"} {
			t.Run(role+"/"+failure, func(t *testing.T) {
				cfg := createTestConfig()
				identity := cfg.Validator.Identities.PassivePubkey()
				if role == "active" {
					identity = cfg.Validator.Identities.ActivePubkey()
				}
				local := newLocalValidatorStub(t, 1000, identity)
				cfg.Validator.RPCURL = local.url
				provider := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					var req struct {
						ID any `json:"id"`
					}
					if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
						t.Error(err)
						return
					}
					switch failure {
					case "timeout":
						<-r.Context().Done()
					case "rate-limited":
						http.Error(w, "rate limited", http.StatusTooManyRequests)
					default:
						json.NewEncoder(w).Encode(map[string]any{"jsonrpc": "2.0", "id": req.ID, "error": map[string]any{"code": -32601, "message": "Method not found"}}) //nolint:errcheck
					}
				}))
				t.Cleanup(provider.Close)
				blocked := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					http.Error(w, "Your IP or provider is blocked", http.StatusForbidden)
				}))
				t.Cleanup(blocked.Close)
				cfg.Cluster.RPCURLs = []string{provider.URL, blocked.URL}
				cfg.Cluster.RPCTimeoutDuration = 20 * time.Millisecond
				cfg.Cluster.RPCURLCooldownDuration = time.Millisecond
				cfg.Failover.DryRun = false
				dir := t.TempDir()
				activeMarker, passiveMarker := filepath.Join(dir, "promoted"), filepath.Join(dir, "demoted")
				cfg.Failover.Active = config.Role{Command: "/usr/bin/touch", Args: []string{activeMarker}}
				cfg.Failover.Passive = config.Role{Command: "/usr/bin/touch", Args: []string{passiveMarker}}
				manager := newTakeoverCandidate(t, cfg, "185.0.0.1")
				manager.gossipState.SetRefreshNoOpForTest(false)
				for range cfg.Failover.LeaderlessSamplesThreshold + 2 {
					manager.ensureHAState()
					require.True(t, manager.gossipState.LastRefreshHadRPCError())
					require.Equal(t, "idle", manager.cache.GetState().FailoverStatus)
					require.Zero(t, manager.gossipState.LeaderlessSamplesCount)
					_, activeErr := os.Stat(activeMarker)
					_, passiveErr := os.Stat(passiveMarker)
					require.True(t, os.IsNotExist(activeErr), "RPC loss must not promote")
					require.True(t, os.IsNotExist(passiveErr), "RPC loss must not demote")
				}
			})
		}
	}
}

func TestRPCRecoveryRequiresFreshLeaderlessEvidence(t *testing.T) {
	cfg := createTestConfig()
	cfg.Cluster.RPCTimeoutDuration = time.Second
	cfg.Cluster.RPCURLCooldownDuration = time.Millisecond
	cfg.Failover.LeaderlessSamplesThreshold = 2
	const selfIP = "185.0.0.1"
	var failing atomic.Bool
	failing.Store(true)
	provider := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if failing.Load() {
			http.Error(w, "provider unavailable", http.StatusServiceUnavailable)
			return
		}
		var req struct {
			ID     any    `json:"id"`
			Method string `json:"method"`
		}
		require.NoError(t, json.NewDecoder(r.Body).Decode(&req))
		require.Equal(t, "getClusterNodes", req.Method)
		json.NewEncoder(w).Encode(map[string]any{"jsonrpc": "2.0", "id": req.ID, "result": []any{
			map[string]any{"pubkey": cfg.Validator.Identities.PassivePubkey(), "gossip": selfIP + ":8001"},
			map[string]any{"pubkey": "Vote111111111111111111111111111111111111111", "gossip": "185.0.0.2:8001"},
		}}) //nolint:errcheck
	}))
	t.Cleanup(provider.Close)
	cfg.Cluster.RPCURLs = []string{provider.URL}
	manager := newTakeoverCandidate(t, cfg, selfIP)
	manager.gossipState.SetRefreshNoOpForTest(false)
	manager.ensureHAState()
	require.Zero(t, manager.gossipState.LeaderlessSamplesCount)
	require.Equal(t, "idle", manager.cache.GetState().FailoverStatus)
	failing.Store(false)
	time.Sleep(2 * time.Millisecond)
	manager.ensureHAState()
	require.Equal(t, 1, manager.gossipState.LeaderlessSamplesCount)
	require.Equal(t, "idle", manager.cache.GetState().FailoverStatus)
	manager.ensureHAState()
	require.Equal(t, "command_failed", manager.cache.GetState().FailoverStatus, "genuine failure after RPC recovery must still permit takeover")
}
