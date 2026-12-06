package rpc

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"

	bin "github.com/gagliardetto/binary"
	solana "github.com/solana-foundation/solana-go/v2"
	"github.com/solana-foundation/solana-go/v2/programs/vote"
	"github.com/solana-foundation/solana-go/v2/rpc"
	"github.com/solana-foundation/solana-go/v2/rpc/jsonrpc"
)

func voteAccountsUnsupported(err error) bool {
	var rpcErr *jsonrpc.RPCError
	if errors.As(err, &rpcErr) {
		return rpcErr.Code == -32601 || rpcErr.Code == 501
	}
	var httpErr *jsonrpc.HTTPError
	return errors.As(err, &httpErr) && httpErr.Code == 501
}

// getBinaryVoteLag reads the same canonical vote state used by Agave's
// getVoteAccounts implementation. It is only a method-capability fallback; a
// timeout, provider failure, or malformed supported response must remain an
// observation failure. Stake is explicitly unavailable, never synthesized.
func getBinaryVoteLag(ctx context.Context, client *rpc.Client, key solana.PublicKey) (VoteLag, error) {
	account, contextSlot, err := readBinaryVoteAccount(ctx, client, key)
	if err != nil {
		return VoteLag{}, err
	}
	processed, err := client.GetSlot(ctx, rpc.CommitmentProcessed)
	if err != nil {
		return VoteLag{}, err
	}
	if contextSlot > processed {
		return VoteLag{}, fmt.Errorf("vote account context is ahead of the observed processed slot")
	}
	lag := VoteLag{ProcessedSlot: processed, StakeUnavailable: true}
	if account == nil {
		return lag, nil
	}
	if !account.Owner.Equals(solana.VoteProgramID) || account.Executable || account.Data == nil {
		return VoteLag{}, fmt.Errorf("binary vote lookup returned an invalid vote-program account")
	}
	state, err := decodeVoteStateV4(account.Data.GetBinary())
	if err != nil {
		return VoteLag{}, err
	}
	lag.Found, lag.NodePubkey = true, state.NodePubkey
	if len(state.Votes) > 0 {
		lag.LastVote = state.Votes[len(state.Votes)-1].Lockout.Slot
	}
	if lag.LastVote > contextSlot {
		return VoteLag{}, fmt.Errorf("last vote is ahead of its account context")
	}
	return lag, nil
}

func readBinaryVoteAccount(ctx context.Context, client *rpc.Client, key solana.PublicKey) (*rpc.Account, uint64, error) {
	response, err := client.GetMultipleAccountsWithOpts(ctx, []solana.PublicKey{key}, &rpc.GetMultipleAccountsOpts{
		Encoding: solana.EncodingBase64, Commitment: rpc.CommitmentProcessed,
	})
	if err != nil {
		return nil, 0, err
	}
	if response == nil || len(response.Value) != 1 {
		return nil, 0, fmt.Errorf("binary vote lookup must return exactly one account")
	}
	return response.Value[0], response.Context.Slot, nil
}

func parsedVoteUnsupported(err error) bool {
	var rpcErr *jsonrpc.RPCError
	return voteAccountsUnsupported(err) || (errors.As(err, &rpcErr) && rpcErr.Code == -32065 && rpcErr.Message == "Firedancer Error: jsonParsed is unsupported")
}

func getBinaryVoteAccountStatus(ctx context.Context, client *rpc.Client, key solana.PublicKey, epoch uint64) (VoteAccountStatus, error) {
	account, _, err := readBinaryVoteAccount(ctx, client, key)
	if err != nil {
		return VoteAccountStatus{}, err
	}
	status := VoteAccountStatus{Epoch: epoch}
	if account == nil {
		return status, nil
	}
	status.Exists, status.Owner, status.Lamports = true, account.Owner.String(), account.Lamports
	if !account.Owner.Equals(solana.VoteProgramID) {
		return status, nil
	}
	if account.Executable || account.Data == nil {
		return VoteAccountStatus{}, fmt.Errorf("invalid binary vote account data")
	}
	state, err := decodeVoteStateV4(account.Data.GetBinary())
	if err != nil {
		return VoteAccountStatus{}, err
	}
	status.NodePubkey = state.NodePubkey.String()
	status.Fingerprint = fmt.Sprintf("%d:%d:%x", epoch, account.Lamports, sha256.Sum256(account.Data.GetBinary()))
	var voterEpoch uint64
	for _, voter := range state.AuthorizedVoters.Voters {
		if voter.Epoch <= epoch && (status.AuthorizedVoter == "" || voter.Epoch >= voterEpoch) {
			status.AuthorizedVoter = voter.Pubkey.String()
			voterEpoch = voter.Epoch
		}
	}
	return status, nil
}

// The SDK decoder implements the canonical layout, but allocates directly from
// serialized vector counts. Validate those counts against the remaining input
// first so a malformed response cannot cause an unbounded allocation.
func decodeVoteStateV4(data []byte) (*vote.VoteStateV4, error) {
	if len(data) < 4 || binary.LittleEndian.Uint32(data[:4]) != uint32(vote.VoteStateVersionV4) {
		return nil, fmt.Errorf("binary vote fallback requires VoteStateV4")
	}
	position := 4
	take := func(size int) bool {
		if size > len(data)-position {
			return false
		}
		position += size
		return true
	}
	option := func(size int) bool {
		if !take(1) {
			return false
		}
		switch data[position-1] {
		case 0:
			return true
		case 1:
			return take(size)
		default:
			return false
		}
	}
	vector := func(elementSize int) bool {
		if !take(8) {
			return false
		}
		count := binary.LittleEndian.Uint64(data[position-8 : position])
		if count > uint64((len(data)-position)/elementSize) {
			return false
		}
		return take(int(count) * elementSize)
	}
	// Four pubkeys, two commissions, pending rewards, optional BLS key,
	// landed votes, optional root, authorized voters, epoch credits, timestamp.
	if !take(4*32+2*2+8) || !option(48) || !vector(1+8+4) || !option(8) || !vector(8+32) || !vector(3*8) || !take(2*8) {
		return nil, fmt.Errorf("invalid or truncated VoteStateV4 encoding")
	}
	var state vote.VoteStateVersions
	if err := state.UnmarshalWithDecoder(bin.NewBinDecoder(data)); err != nil {
		return nil, fmt.Errorf("decode VoteStateV4: %w", err)
	}
	return state.V4, nil
}
