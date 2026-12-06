package rpc

import (
	"context"
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"sync/atomic"
	"testing"
	"time"

	solana "github.com/solana-foundation/solana-go/v2"
	"github.com/stretchr/testify/require"
)

func binaryVoteFixture(t *testing.T, node string) (account, votes json.RawMessage, head uint64) {
	t.Helper()
	data, err := os.ReadFile("testdata/local-vote-" + node + ".json")
	require.NoError(t, err)
	var fixture struct {
		Account struct {
			Result json.RawMessage `json:"result"`
		} `json:"account"`
		Votes struct {
			Result json.RawMessage `json:"result"`
		} `json:"votes"`
		Head struct {
			Result uint64 `json:"result"`
		} `json:"head"`
	}
	require.NoError(t, json.Unmarshal(data, &fixture))
	return fixture.Account.Result, fixture.Votes.Result, fixture.Head.Result
}

func TestBinaryVoteFallbackMatchesCanonicalLiveAccount(t *testing.T) {
	key := solana.MustPublicKeyFromBase58("9f7dqiYNBZbgPesAnLeWnKCtxYHSfMg5x1EMZCJwVwG7")
	for _, node := range []string{"ams", "iris"} {
		for _, failure := range []string{"http501", "method-not-found"} {
			t.Run(node+"/"+failure, func(t *testing.T) {
				account, _, head := binaryVoteFixture(t, node)
				server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					var req struct {
						ID     any               `json:"id"`
						Method string            `json:"method"`
						Params []json.RawMessage `json:"params"`
					}
					require.NoError(t, json.NewDecoder(r.Body).Decode(&req))
					response := map[string]any{"jsonrpc": "2.0", "id": req.ID}
					switch req.Method {
					case "getVoteAccounts":
						if failure == "http501" {
							http.Error(w, "not implemented", 501)
							return
						}
						response["error"] = map[string]any{"code": -32601, "message": "method not found"}
					case "getMultipleAccounts":
						require.JSONEq(t, `["`+key.String()+`"]`, string(req.Params[0]))
						response["result"] = account
					case "getSlot":
						response["result"] = head
					default:
						t.Fatalf("unexpected method: %s", req.Method)
					}
					json.NewEncoder(w).Encode(response) //nolint:errcheck
				}))
				defer server.Close()
				lag, err := NewClient("test", server.URL).GetVoteLag(context.Background(), key)
				require.NoError(t, err)
				require.True(t, lag.Found)
				require.True(t, lag.StakeUnavailable)
				require.Zero(t, lag.ActivatedStake, "stake is unknown, never synthesized")
				require.Equal(t, "FwnWx7x99rGwLmipzz8ii15NqcHkKRo2oS1Y7j6LivgZ", lag.NodePubkey.String())
				require.Equal(t, head, lag.ProcessedSlot)
				if node == "iris" {
					require.Equal(t, uint64(465599539), lag.LastVote)
				}
				require.LessOrEqual(t, lag.Slots(), uint64(8))
			})
		}
	}
}

func TestBinaryVoteFallbackDoesNotMaskRPCFailures(t *testing.T) {
	for _, failure := range []string{"429", "503", "timeout", "null", "corrupt"} {
		t.Run(failure, func(t *testing.T) {
			var fallback atomic.Int64
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				var req struct {
					ID     any    `json:"id"`
					Method string `json:"method"`
				}
				require.NoError(t, json.NewDecoder(r.Body).Decode(&req))
				if req.Method == "getMultipleAccounts" {
					fallback.Add(1)
				}
				switch failure {
				case "429":
					http.Error(w, "rate limited", 429)
				case "503":
					http.Error(w, "unavailable", 503)
				case "timeout":
					<-r.Context().Done()
				case "null":
					json.NewEncoder(w).Encode(map[string]any{"jsonrpc": "2.0", "id": req.ID, "result": nil}) //nolint:errcheck
				default:
					w.Write([]byte("invalid json")) //nolint:errcheck
				}
			}))
			defer server.Close()
			_, err := NewClient("test", server.URL).WithTimeout(20*time.Millisecond).GetVoteLag(context.Background(), solana.VoteProgramID)
			require.Error(t, err)
			require.Zero(t, fallback.Load())
		})
	}
}

func TestBinaryVoteStatusPreservesAccountDiagnostics(t *testing.T) {
	key := solana.MustPublicKeyFromBase58("9f7dqiYNBZbgPesAnLeWnKCtxYHSfMg5x1EMZCJwVwG7")
	const active = "FwnWx7x99rGwLmipzz8ii15NqcHkKRo2oS1Y7j6LivgZ"
	for _, variant := range []string{"valid", "wrong-owner", "missing", "zero-lamports"} {
		t.Run(variant, func(t *testing.T) {
			account, _, _ := binaryVoteFixture(t, "ams")
			var result map[string]any
			require.NoError(t, json.Unmarshal(account, &result))
			values := result["value"].([]any)
			switch variant {
			case "wrong-owner":
				values[0].(map[string]any)["owner"] = solana.SystemProgramID.String()
			case "missing":
				values[0] = nil
			case "zero-lamports":
				values[0].(map[string]any)["lamports"] = 0
			}
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				var req struct {
					ID     any    `json:"id"`
					Method string `json:"method"`
				}
				require.NoError(t, json.NewDecoder(r.Body).Decode(&req))
				response := map[string]any{"jsonrpc": "2.0", "id": req.ID}
				switch req.Method {
				case "getEpochInfo":
					response["result"] = map[string]any{"epoch": 1077}
				case "getAccountInfo":
					response["error"] = map[string]any{"code": -32065, "message": "Firedancer Error: jsonParsed is unsupported"}
				case "getMultipleAccounts":
					response["result"] = result
				default:
					t.Fatalf("unexpected method: %s", req.Method)
				}
				json.NewEncoder(w).Encode(response) //nolint:errcheck
			}))
			defer server.Close()
			status, err := NewClient("test", server.URL).GetVoteAccountStatus(context.Background(), key)
			require.NoError(t, err)
			if variant == "valid" {
				require.Equal(t, active, status.NodePubkey)
				require.NotEmpty(t, status.AuthorizedVoter)
				require.Empty(t, status.UnusableReason(active))
			} else {
				require.NotEmpty(t, status.UnusableReason(active))
			}
		})
	}
}

func TestBinaryVoteStateRejectsMalformedEncoding(t *testing.T) {
	account, _, _ := binaryVoteFixture(t, "iris")
	var parsed struct {
		Value []struct {
			Data []string `json:"data"`
		} `json:"value"`
	}
	require.NoError(t, json.Unmarshal(account, &parsed))
	good, err := base64.StdEncoding.DecodeString(parsed.Value[0].Data[0])
	require.NoError(t, err)
	state, err := decodeVoteStateV4(good)
	require.NoError(t, err)
	require.Equal(t, uint64(465599539), state.Votes[len(state.Votes)-1].Lockout.Slot)
	for _, tc := range []struct {
		name   string
		mutate func([]byte) []byte
	}{
		{"unsupported-version", func(b []byte) []byte { binary.LittleEndian.PutUint32(b, 2); return b }},
		{"bad-bls-option", func(b []byte) []byte { b[144] = 2; return b }},
		{"oversized-votes", func(b []byte) []byte { binary.LittleEndian.PutUint64(b[193:], ^uint64(0)); return b }},
		{"truncated-prefix", func(b []byte) []byte { return b[:100] }},
		{"truncated-votes", func(b []byte) []byte { return b[:205] }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := decodeVoteStateV4(tc.mutate(append([]byte(nil), good...)))
			require.Error(t, err)
		})
	}
}
