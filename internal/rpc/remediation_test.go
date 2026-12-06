package rpc

import (
	"context"
	"encoding/json"
	solana "github.com/solana-foundation/solana-go/v2"
	"github.com/stretchr/testify/require"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"
)

func TestRemediationNullResultsAreErrors(t *testing.T) {
	s := mockSolanaRPCServer(t, map[string]interface{}{"getVoteAccounts": nil, "getBalance": nil, "getIdentity": nil, "getClusterNodes": nil, "getMultipleAccounts": nil, "getAccountInfo": nil, "getEpochInfo": nil})
	c := NewClient("test", s.URL)
	ctx := context.Background()
	key := solana.VoteProgramID
	cases := map[string]func() error{
		"votes": func() error { _, e := c.GetVoteAccounts(ctx, nil); return e }, "balance": func() error { _, e := c.GetBalance(ctx, key); return e },
		"identity": func() error { _, e := c.GetIdentity(ctx); return e }, "gossip": func() error { _, e := c.GetClusterNodes(ctx); return e },
		"lag": func() error { _, e := c.GetVoteLag(ctx, key); return e }, "bls": func() error { _, e := c.GetVoteAccountBLSPubkeys(ctx, []solana.PublicKey{key}); return e },
		"epoch": func() error { _, e := c.GetEpoch(ctx); return e }, "account": func() error { _, e := c.GetVoteAccountStatus(ctx, key); return e },
	}
	for name, check := range cases {
		t.Run(name, func(t *testing.T) { require.NotPanics(t, func() { require.Error(t, check()) }) })
	}
}
func TestRemediationCooldownStopsRepeatedFailedCallsAndAllowsRecovery(t *testing.T) {
	var calls atomic.Int32
	var recovered atomic.Bool
	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		if !recovered.Load() {
			http.Error(w, "limited", 429)
			return
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"jsonrpc": "2.0", "id": 1, "result": 42})
	}))
	defer s.Close()
	c := NewClient("test", s.URL).WithCooldown(time.Hour)
	for range 4 {
		_, err := c.GetSlot(context.Background())
		require.Error(t, err)
	}
	require.EqualValues(t, 1, calls.Load())
	recovered.Store(true)
	c.mu.Lock()
	c.urlCooldowns[s.URL] = time.Now().Add(-time.Second)
	c.mu.Unlock()
	slot, err := c.GetSlot(context.Background())
	require.NoError(t, err)
	require.EqualValues(t, 42, slot)
	require.EqualValues(t, 2, calls.Load())
}
func TestRemediationCapabilitiesArePerMethodAndRecover(t *testing.T) {
	var gossipCalls atomic.Int32
	var supports atomic.Bool
	a := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var q map[string]any
		_ = json.NewDecoder(r.Body).Decode(&q)
		res := map[string]any{"jsonrpc": "2.0", "id": q["id"]}
		if q["method"] == "getClusterNodes" {
			gossipCalls.Add(1)
			if !supports.Load() {
				res["error"] = map[string]any{"code": -32601, "message": "unsupported"}
			} else {
				res["result"] = []any{}
			}
		} else {
			res["result"] = 42
		}
		_ = json.NewEncoder(w).Encode(res)
	}))
	defer a.Close()
	b := mockSolanaRPCServer(t, map[string]interface{}{"getClusterNodes": []any{}})
	c := NewClient("test", a.URL, b.URL)
	for range 4 {
		_, err := c.GetClusterNodes(context.Background())
		require.NoError(t, err)
	}
	require.EqualValues(t, 1, gossipCalls.Load())
	slot, err := c.GetSlot(context.Background())
	require.NoError(t, err)
	require.EqualValues(t, 42, slot)
	supports.Store(true)
	c.mu.Lock()
	c.methodUnsupported["GetClusterNodes"][a.URL] = time.Now().Add(-time.Second)
	c.mu.Unlock()
	_, err = c.GetClusterNodes(context.Background())
	require.NoError(t, err)
	require.EqualValues(t, 2, gossipCalls.Load())
}
func TestRemediationRPCErrorsRedactCredentials(t *testing.T) {
	c := NewClient("test", "http://user:secret@127.0.0.1:1/private-path?api-key=query-secret").WithTimeout(time.Millisecond)
	_, err := c.GetSlot(context.Background())
	require.Error(t, err)
	for _, secret := range []string{"secret", "private-path", "api-key", "user:"} {
		require.NotContains(t, err.Error(), secret)
	}
}
func TestRemediationSharedAccountChecksCurrentEpochAuthority(t *testing.T) {
	key := solana.VoteProgramID
	identity := solana.TokenProgramID.String()
	for _, tc := range []struct {
		name               string
		epoch              uint64
		balance            uint64
		wantVoter, wantWhy string
	}{
		{"current voter", 100, 10, identity, ""},
		{"future voter excluded", 99, 10, "", "no authorized voter"},
		{"authority rotates at epoch", 101, 10, key.String(), ""},
		{"empty vote funding", 100, 0, identity, "zero lamports"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			data := map[string]any{"parsed": map[string]any{"type": "vote", "info": map[string]any{"nodePubkey": identity, "authorizedVoters": []any{map[string]any{"epoch": 100, "authorizedVoter": identity}, map[string]any{"epoch": 101, "authorizedVoter": key.String()}}}}}
			server := mockSolanaRPCServer(t, map[string]interface{}{"getEpochInfo": map[string]any{"epoch": tc.epoch}, "getAccountInfo": map[string]any{"value": map[string]any{"owner": key.String(), "lamports": tc.balance, "data": data}}})
			status, err := NewClient("test", server.URL).GetVoteAccountStatus(context.Background(), key)
			require.NoError(t, err)
			require.Equal(t, tc.wantVoter, status.AuthorizedVoter)
			if tc.wantWhy == "" {
				require.Empty(t, status.UnusableReason(identity))
			} else {
				require.Contains(t, status.UnusableReason(identity), tc.wantWhy)
			}
		})
	}
}
