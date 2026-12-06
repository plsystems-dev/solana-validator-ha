package rpc

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"

	solana "github.com/solana-foundation/solana-go/v2"
	"github.com/solana-foundation/solana-go/v2/rpc"
)

// VoteAccountStatus describes independently verifiable shared-account failures.
// No VAT fee or reserve threshold is guessed here; positive balances are left to
// the validator's current fee rules and the transition helper's signer checks.
type VoteAccountStatus struct {
	Exists                             bool
	Owner, NodePubkey, AuthorizedVoter string
	Lamports                           uint64
	Epoch                              uint64
	Fingerprint                        string
}

func (s VoteAccountStatus) UnusableReason(identity string) string {
	switch {
	case !s.Exists:
		return "shared vote account does not exist"
	case s.Owner != solana.VoteProgramID.String():
		return "shared vote account has the wrong owner"
	case s.NodePubkey != identity:
		return "shared vote account node identity differs from the configured voting identity"
	case s.AuthorizedVoter == "":
		return "shared vote account has no authorized voter for the current epoch"
	case s.Lamports == 0:
		return "shared vote account has zero lamports"
	}
	return ""
}
func (c *Client) GetVoteAccountStatus(ctx context.Context, key solana.PublicKey) (VoteAccountStatus, error) {
	return executeWithRetry(c, ctx, rpcOperation[VoteAccountStatus]{name: "GetVoteAccountStatus", execute: func(client *rpc.Client, ctx context.Context) (VoteAccountStatus, error) {
		epoch, err := client.GetEpochInfo(ctx, rpc.CommitmentProcessed)
		if err != nil {
			return VoteAccountStatus{}, err
		}
		if epoch == nil {
			return VoteAccountStatus{}, fmt.Errorf("getEpochInfo returned null")
		}
		var response *struct {
			Value *struct {
				Owner    string          `json:"owner"`
				Lamports uint64          `json:"lamports"`
				Data     json.RawMessage `json:"data"`
			} `json:"value"`
		}
		err = client.RPCCallForInto(ctx, &response, "getAccountInfo", []any{key.String(), map[string]any{"encoding": "jsonParsed", "commitment": "processed"}})
		if err != nil {
			if parsedVoteUnsupported(err) {
				return getBinaryVoteAccountStatus(ctx, client, key, epoch.Epoch)
			}
			return VoteAccountStatus{}, err
		}
		if response == nil {
			return VoteAccountStatus{}, fmt.Errorf("getAccountInfo returned null")
		}
		status := VoteAccountStatus{Epoch: epoch.Epoch}
		if response.Value == nil {
			return status, nil
		}
		value := response.Value
		status.Exists, status.Owner, status.Lamports = true, value.Owner, value.Lamports
		status.Fingerprint = fmt.Sprintf("%d:%d:%x", epoch.Epoch, value.Lamports, sha256.Sum256(value.Data))
		if value.Owner != solana.VoteProgramID.String() {
			return status, nil
		}
		var data struct {
			Parsed *struct {
				Type string `json:"type"`
				Info struct {
					NodePubkey       string `json:"nodePubkey"`
					AuthorizedVoters []struct {
						Epoch           uint64 `json:"epoch"`
						AuthorizedVoter string `json:"authorizedVoter"`
					} `json:"authorizedVoters"`
				} `json:"info"`
			} `json:"parsed"`
		}
		if err := json.Unmarshal(value.Data, &data); err != nil {
			return VoteAccountStatus{}, fmt.Errorf("invalid parsed vote account: %w", err)
		}
		if data.Parsed == nil || data.Parsed.Type != "vote" || data.Parsed.Info.NodePubkey == "" {
			return VoteAccountStatus{}, fmt.Errorf("getAccountInfo did not return parsed vote state")
		}
		status.NodePubkey = data.Parsed.Info.NodePubkey
		var voterEpoch uint64
		for _, voter := range data.Parsed.Info.AuthorizedVoters {
			if voter.Epoch <= epoch.Epoch && (status.AuthorizedVoter == "" || voter.Epoch >= voterEpoch) {
				status.AuthorizedVoter = voter.AuthorizedVoter
				voterEpoch = voter.Epoch
			}
		}
		return status, nil
	}})
}
