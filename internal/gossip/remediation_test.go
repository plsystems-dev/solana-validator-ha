package gossip

import (
	"context"
	"github.com/sol-strategies/solana-validator-ha/internal/rpc"
	solana "github.com/solana-foundation/solana-go/v2"
	"github.com/stretchr/testify/require"
	"testing"
	"time"
)

func TestRemediationNullableGossipCannotPanicOrDemote(t *testing.T) {
	state := newAlpenglowTestState(t, map[string]interface{}{"getClusterNodes": []any{map[string]any{"pubkey": testOtherNodePubkey, "gossip": nil}, map[string]any{"pubkey": testActivePubkey, "gossip": nil}}, "getSlot": testProcessedSlot})
	require.NotPanics(t, state.Refresh)
	require.Zero(t, state.LeaderlessSamplesCount)
	require.True(t, state.LastRefreshHadRPCError())
}
func TestRemediationPartialGossipCannotOverrideLandingVotes(t *testing.T) {
	state := newAlpenglowTestState(t, map[string]interface{}{"getClusterNodes": []any{}, "getSlot": testProcessedSlot, "getVoteAccounts": alpenglowVoteAccounts(testProcessedSlot-2, 1000, 9000, false)})
	for range 5 {
		state.Refresh()
		require.Zero(t, state.LeaderlessSamplesCount)
	}
	require.Equal(t, VerdictVoting, state.AlpenglowVerdict())
}
func TestRemediationCachedVoteAccountCannotBorrowAnotherIdentityVotes(t *testing.T) {
	accounts := alpenglowVoteAccounts(testProcessedSlot-2, 1000, 9000, false)
	accounts["current"].([]interface{})[0].(map[string]interface{})["nodePubkey"] = testOtherNodePubkey
	state := newAlpenglowTestState(t, map[string]interface{}{"getClusterNodes": []any{gossipClusterNode(testActivePubkey, testDeclaredIP)}, "getSlot": testProcessedSlot, "getVoteAccounts": accounts})
	state.votePubkeyCache[testActivePubkey] = solana.MustPublicKeyFromBase58(testActivePubkey)
	state.Refresh()
	require.Equal(t, VetoVoteAccountExcluded, state.AlpenglowVerdict())
	require.NotContains(t, state.votePubkeyCache, testActivePubkey)
}
func TestRemediationIneffectiveVetoExpiresAndVotesClearIt(t *testing.T) {
	state := newAlpenglowTestState(t, map[string]interface{}{})
	key := solana.MustPublicKeyFromBase58(testActivePubkey)
	now := testNow
	state.now = func() time.Time { return now }
	_, blocked := state.failoverIneffective("192.0.2.1", key)
	require.False(t, blocked)
	_, blocked = state.failoverIneffective("192.0.2.2", key)
	require.True(t, blocked)
	now = now.Add(ineffectiveRetryCooldown + time.Second)
	_, blocked = state.failoverIneffective("192.0.2.2", key)
	require.False(t, blocked)
	state.endUnvotedSpell()
	require.Empty(t, state.unvotedHolders.ips)
}
func TestRemediationEpochChangeInvalidatesVoterSet(t *testing.T) {
	state := newAlpenglowTestState(t, map[string]interface{}{})
	key := solana.MustPublicKeyFromBase58(testActivePubkey)
	server := newGossipMockRPCServer(t, map[string]interface{}{"getEpochInfo": map[string]any{"epoch": 101}, "getVoteAccounts": alpenglowVoteAccounts(testProcessedSlot-100, 1000, 9000, false), "getMultipleAccounts": blsKeyAccounts(1, 2)})
	state.clusterRPC = rpc.NewClient("test", server.URL)
	state.voterSet = voterSetCheck{votePubkey: key, excludedWhy: "previous epoch exclusion", checkedAt: state.now(), epoch: 100, epochKnown: true}
	_, _ = state.failoverIneffective("192.0.2.1", key)
	_, _ = state.failoverIneffective("192.0.2.2", key)
	why, err := state.voterSetExclusion(context.Background(), key)
	require.NoError(t, err)
	require.Empty(t, why)
	require.EqualValues(t, 101, state.voterSet.epoch)
	require.Empty(t, state.unvotedHolders.ips)
}
