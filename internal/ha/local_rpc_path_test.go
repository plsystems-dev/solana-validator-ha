package ha

import (
	"bytes"
	"encoding/base64"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	bin "github.com/gagliardetto/binary"
	"github.com/sol-strategies/solana-validator-ha/internal/config"
	solana "github.com/solana-foundation/solana-go/v2"
	"github.com/solana-foundation/solana-go/v2/programs/vote"
	"github.com/stretchr/testify/require"
)

// Exercise the unmodified daemon through real HTTP RPC and actual isolated role
// commands. The role command is a marker; production signer fencing is tested
// separately by the root helper's failure/transfer suite.
func TestOwnValidatorRPCObservationPath(t *testing.T) {
	cases := []struct {
		name                string
		externalObserver    bool
		native              bool
		votesLanding        bool
		stalled             bool
		missingActiveGossip bool
		localUnavailable    bool
		selfActive          bool
		wantTakeover        bool
	}{
		{name: "old external dependency blocks despite usable local evidence", externalObserver: true},
		{name: "native fallback reaches takeover helper", native: true, wantTakeover: true},
		{name: "native fallback with frozen finalization refuses takeover", native: true, stalled: true},
		{name: "native fallback fresh votes override missing gossip", native: true, votesLanding: true, missingActiveGossip: true},
		{name: "local observer reaches takeover helper with external provider down", wantTakeover: true},
		{name: "local finalization stalled refuses takeover", stalled: true},
		{name: "fresh votes override missing active gossip", votesLanding: true, missingActiveGossip: true},
		{name: "missing active gossip and stopped votes reaches helper", missingActiveGossip: true, wantTakeover: true},
		{name: "local RPC failure preserves passive role", localUnavailable: true},
		{name: "healthy active remains active with external provider down", selfActive: true, votesLanding: true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			cfg := createTestConfig()
			dir := t.TempDir()
			promoted := filepath.Join(dir, "promoted")
			demoted := filepath.Join(dir, "demoted")
			var externalCalls atomic.Int64
			external := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				externalCalls.Add(1)
				http.Error(w, "provider rate limited", http.StatusTooManyRequests)
			}))
			defer external.Close()
			var processed atomic.Uint64
			processed.Store(1000)
			const selfIP = "192.168.1.100"
			const peerIP = "192.168.1.101"
			active := cfg.Validator.Identities.ActivePubkey()
			passive := cfg.Validator.Identities.PassivePubkey()
			local := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if tc.localUnavailable {
					http.Error(w, "local RPC unavailable", http.StatusServiceUnavailable)
					return
				}
				var req struct {
					ID     any               `json:"id"`
					Method string            `json:"method"`
					Params []json.RawMessage `json:"params"`
				}
				require.NoError(t, json.NewDecoder(r.Body).Decode(&req))
				slot := processed.Load()
				identity := passive
				if tc.selfActive {
					identity = active
				}
				if _, err := os.Stat(promoted); err == nil {
					identity = active
				}
				var result any
				switch req.Method {
				case "getIdentity":
					result = map[string]any{"identity": identity}
				case "getHealth":
					result = "ok"
				case "getSlot":
					result = slot
					if len(req.Params) > 0 {
						var options struct {
							Commitment string `json:"commitment"`
						}
						require.NoError(t, json.Unmarshal(req.Params[0], &options))
						if options.Commitment == "finalized" {
							result = slot - 8
						}
					}
				case "getAgGenesisCert":
					result = map[string]any{"block": map[string]any{"slot": 100}}
				case "getClusterNodes":
					nodes := []any{map[string]any{"pubkey": identity, "gossip": selfIP + ":8001"}}
					if !tc.missingActiveGossip && !tc.selfActive {
						nodes = append(nodes, map[string]any{"pubkey": active, "gossip": peerIP + ":8001"})
					}
					result = nodes
				case "getVoteAccounts":
					if tc.native {
						http.Error(w, "not implemented", 501)
						return
					}
					lastVote := uint64(800)
					if tc.votesLanding {
						lastVote = slot - 8
					}
					entry := func(node string, stake, vote uint64) map[string]any {
						return map[string]any{
							"nodePubkey": node, "votePubkey": node, "activatedStake": stake,
							"lastVote": vote, "rootSlot": vote, "epochVoteAccount": true, "epochCredits": []any{}, "commission": 0,
						}
					}
					result = map[string]any{"current": []any{entry(active, 1000, lastVote), entry("Vote111111111111111111111111111111111111111", 9000, slot-8)}, "delinquent": []any{}}
				case "getMultipleAccounts":
					lastVote := uint64(800)
					if tc.votesLanding {
						lastVote = slot - 8
					}
					bls := [48]byte{1}
					state := vote.VoteStateVersions{Version: vote.VoteStateVersionV4, V4: &vote.VoteStateV4{
						NodePubkey: solana.MustPublicKeyFromBase58(active), BLSPubkeyCompressed: &bls,
						Votes: []vote.LandedVote{{Lockout: vote.Lockout{Slot: lastVote, ConfirmationCount: 1}}},
					}}
					buf := new(bytes.Buffer)
					require.NoError(t, state.MarshalWithEncoder(bin.NewBinEncoder(buf)))
					result = map[string]any{"context": map[string]any{"slot": slot}, "value": []any{map[string]any{
						"owner": solana.VoteProgramID.String(), "executable": false, "lamports": 1,
						"data": []string{base64.StdEncoding.EncodeToString(buf.Bytes()), "base64"}, "rentEpoch": 0,
					}}}
				default:
					json.NewEncoder(w).Encode(map[string]any{"jsonrpc": "2.0", "id": req.ID, "error": map[string]any{"code": -32601, "message": "method not found"}}) //nolint:errcheck
					return
				}
				json.NewEncoder(w).Encode(map[string]any{"jsonrpc": "2.0", "id": req.ID, "result": result}) //nolint:errcheck
			}))
			defer local.Close()
			cfg.Validator.RPCURL = local.URL
			cfg.Validator.VoteAccountPubkey = active
			cfg.Cluster.RPCURLs = []string{local.URL}
			if tc.externalObserver {
				cfg.Cluster.RPCURLs = []string{external.URL}
			}
			cfg.Cluster.RPCTimeoutDuration = 100 * time.Millisecond
			cfg.Cluster.RPCURLCooldownDuration = time.Millisecond
			cfg.Cluster.Consensus = config.Consensus{Mode: config.ConsensusModeAlpenglow, DetectionIntervalDuration: time.Millisecond}
			cfg.Failover.Peers = config.Peers{"peer": {IP: peerIP, Name: "peer"}}
			cfg.Failover.DryRun = false
			cfg.Failover.CommandTimeoutDuration = time.Second
			cfg.Failover.TakeoverJitterDuration = 0
			cfg.Failover.LeaderlessSamplesThreshold = 2
			cfg.Failover.LeaderlessConfirmationPollDuration = time.Millisecond
			cfg.Failover.PollIntervalDuration = time.Millisecond
			cfg.Failover.SelfHealthy.MinimumDuration = time.Nanosecond
			cfg.Failover.SelfHealthy.MaxSlotDistance = 32
			cfg.Failover.Alpenglow = config.Alpenglow{VoteLagSlotsThreshold: 32, WarmupSlots: 64, FinalizationStallDuration: 15 * time.Second, NetworkCurrentStakeRatioMin: 0.85, NetworkStakeCheckIntervalDuration: time.Minute}
			if tc.native {
				cfg.Failover.Alpenglow.NetworkCurrentStakeRatioMin = 0
			}
			cfg.Failover.Active = config.Role{Command: "/usr/bin/touch", Args: []string{promoted}}
			cfg.Failover.Passive = config.Role{Command: "/usr/bin/touch", Args: []string{demoted}}
			m := NewManager(NewManagerOptions{Cfg: cfg, GetPublicIPFunc: func() (string, error) { return selfIP, nil }})
			require.NoError(t, m.initialize())
			defer m.cancel()
			for sample := 0; sample < 5; sample++ {
				if !tc.stalled {
					processed.Add(10)
				}
				m.localState.SampleSelf()
				m.ensureHAState()
				if _, err := os.Stat(promoted); err == nil {
					break
				}
				time.Sleep(2 * time.Millisecond)
			}
			_, err := os.Stat(promoted)
			require.Equal(t, tc.wantTakeover, err == nil, "wrong takeover decision")
			_, err = os.Stat(demoted)
			require.True(t, os.IsNotExist(err), "provider failure must never demote this validator")
			if tc.externalObserver {
				require.Positive(t, externalCalls.Load())
			} else {
				require.Zero(t, externalCalls.Load(), "external RPC must not be consulted")
			}
			if tc.stalled {
				require.Zero(t, m.gossipState.LeaderlessSamplesCount, "stalled local view cannot authorize takeover")
				m.cache.CompleteLoop()
				require.Equal(t, "observed_finalization_stalled", m.healthReason(m.ctx, time.Now()), "stale local chain must not report protection ready")
			}
			if tc.localUnavailable {
				require.False(t, m.cache.GetState().ObservationOK)
			}
			if tc.votesLanding && !tc.stalled && !tc.externalObserver && !tc.localUnavailable {
				m.cache.CompleteLoop()
				require.True(t, m.cache.GetState().ObservationOK)
				require.Equal(t, "healthy", m.healthReason(m.ctx, time.Now()))
			}
		})
	}
}
