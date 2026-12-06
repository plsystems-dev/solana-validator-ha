package rpc

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"reflect"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/charmbracelet/log"
	"github.com/sol-strategies/solana-validator-ha/internal/logging"
	"github.com/solana-foundation/solana-go/v2"
	"github.com/solana-foundation/solana-go/v2/rpc"
	"github.com/solana-foundation/solana-go/v2/rpc/jsonrpc"
)

// defaultTimeout is the default per-call RPC timeout.
const defaultTimeout = 5 * time.Second

// defaultURLCooldown is the retry delay after a transport or 403/429/503 failure.
const defaultURLCooldown = 60 * time.Second

// Client represents an RPC client that can handle multiple URLs
type Client struct {
	mu sync.Mutex
	// urls is a slice of URLs for load balancing
	urls []string
	// clients is a map of RPC clients, keyed by the rpc URL
	clients map[string]*rpc.Client
	// lastSuccessfulURL retains the most recently successful endpoint for diagnostics.
	lastSuccessfulURL string
	// urlCooldowns tracks when rate-limited / access-forbidden / unreachable URLs may be retried again
	urlCooldowns      map[string]time.Time
	methodUnsupported map[string]map[string]time.Time
	methodLastSuccess map[string]string
	timeout           time.Duration
	urlCooldown       time.Duration
	logger            *log.Logger
}

// NewClient creates a new RPC client with one or more URLs
func NewClient(logPrefix string, urls ...string) *Client {
	clients := make(map[string]*rpc.Client)
	for _, url := range urls {
		clients[url] = rpc.New(url)
	}
	return &Client{
		logger:            logging.New(logPrefix, "rpc_client"),
		urls:              urls,
		clients:           clients,
		lastSuccessfulURL: "",
		urlCooldowns:      make(map[string]time.Time),
		methodUnsupported: make(map[string]map[string]time.Time),
		methodLastSuccess: make(map[string]string),
		timeout:           defaultTimeout,
		urlCooldown:       defaultURLCooldown,
	}
}

// WithTimeout sets the per-call RPC timeout and returns the client for chaining.
func (c *Client) WithTimeout(d time.Duration) *Client {
	c.timeout = d
	return c
}

// WithCooldown sets the retry delay after transport/access failures.
func (c *Client) WithCooldown(d time.Duration) *Client {
	c.urlCooldown = d
	return c
}

// withTimeout executes a function with the client's timeout
func (c *Client) withTimeout(ctx context.Context, fn func(context.Context) error) error {
	timeoutCtx, cancel := context.WithTimeout(ctx, c.timeout)
	defer cancel()
	return fn(timeoutCtx)
}

// rpcOperation represents a generic RPC operation
type rpcOperation[T any] struct {
	name    string
	execute func(*rpc.Client, context.Context) (T, error)
}

// getURLsToTry retains the single-method test/API ordering. Actual requests use
// per-method capability information: a provider can support votes but not gossip.
func (c *Client) getURLsToTry() []string { return c.urlsForMethod("") }

func (c *Client) urlsForMethod(method string) []string {
	c.mu.Lock()
	defer c.mu.Unlock()
	now := time.Now()
	preferred := c.methodLastSuccess[method]
	if method == "" {
		preferred = c.lastSuccessfulURL
	}
	available := make([]string, 0, len(c.urls))
	// Probe an expired capability/cooldown before the known-good provider once.
	// Subsequent calls use the successful provider until the next retry deadline.
	for _, u := range c.urls {
		cooldown, wasCooling := c.urlCooldowns[u]
		unsupported, wasUnsupported := c.methodUnsupported[method][u]
		if cooldown.After(now) || unsupported.After(now) {
			continue
		}
		if wasCooling || wasUnsupported {
			available = append(available, u)
			delete(c.urlCooldowns, u)
			delete(c.methodUnsupported[method], u)
		}
	}
	appendOnce := func(u string) {
		if u != "" && !slices.Contains(available, u) && !c.urlCooldowns[u].After(now) && !c.methodUnsupported[method][u].After(now) {
			available = append(available, u)
		}
	}
	appendOnce(preferred)
	for _, u := range c.urls {
		appendOnce(u)
	}
	return available
}

// Unsupported methods are retried after five minutes, allowing a provider upgrade
// to recover without restarting HA. The cooldown applies only to that operation.
const unsupportedMethodCooldown = 5 * time.Minute

func (c *Client) markUnsupported(url, method string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.methodUnsupported[method] == nil {
		c.methodUnsupported[method] = make(map[string]time.Time)
	}
	c.methodUnsupported[method][url] = time.Now().Add(unsupportedMethodCooldown)
}

// coolDown suppresses requests until the retry deadline and logs once per window.
func (c *Client) coolDown(url, method, msg string) {
	now := time.Now()
	c.mu.Lock()
	alreadyCooling := c.urlCooldowns[url].After(now)
	c.urlCooldowns[url] = now.Add(c.urlCooldown)
	c.mu.Unlock()
	if !alreadyCooling {
		c.logger.Warn(msg, "method", method, "url", logging.Redact(url), "cooldown", c.urlCooldown)
	}
}

// executeWithRetry tries capable, available providers in reliability order.
func executeWithRetry[T any](c *Client, ctx context.Context, op rpcOperation[T]) (T, error) {
	attemptedURLs := []string{}
	errors := []error{}

	// Prefer known capable providers and periodically probe expired failures.
	for _, url := range c.urlsForMethod(op.name) {
		if ctx.Err() != nil {
			return *new(T), ctx.Err()
		}
		client, exists := c.clients[url]
		if !exists {
			continue
		}

		attemptedURLs = append(attemptedURLs, logging.Redact(url))

		var result T
		err := c.withTimeout(ctx, func(timeoutCtx context.Context) error {
			var err error
			result, err = op.execute(client, timeoutCtx)
			return err
		})

		if err != nil {
			// A caller-side cancellation or deadline says nothing about the endpoint.
			if ctx.Err() == nil {
				switch {
				case allMethodNotFound([]error{err}):
					c.markUnsupported(url, op.name)
				case isPermanentHTTPError(err):
					c.coolDown(url, op.name, "RPC endpoint rate-limited or access forbidden, cooling down")
				case isTransportError(err):
					c.coolDown(url, op.name, "RPC endpoint unreachable or timed out, cooling down")
				}
			}
			c.logger.Debug("method call failed", "method", op.name, "error", logging.RedactError(err), "rpc_url", logging.Redact(url))
			errors = append(errors, logging.RedactError(err))
			continue
		}

		// Success! Update the last successful URL
		c.mu.Lock()
		c.lastSuccessfulURL = url
		c.methodLastSuccess[op.name] = url
		c.mu.Unlock()
		return result, nil
	}

	var zero T
	if len(errors) == 0 {
		c.mu.Lock()
		allUnsupported := len(c.urls) > 0
		for _, u := range c.urls {
			if !c.methodUnsupported[op.name][u].After(time.Now()) {
				allUnsupported = false
			}
		}
		c.mu.Unlock()
		if allUnsupported {
			return zero, fmt.Errorf("%s: %w (capability probe cooling down)", op.name, ErrMethodNotFound)
		}
		return zero, fmt.Errorf("%s: RPC endpoints cooling down; observation unavailable", op.name)
	}
	if allMethodNotFound(errors) {
		return zero, fmt.Errorf("%s on %v: %w", op.name, attemptedURLs, ErrMethodNotFound)
	}
	return zero, fmt.Errorf("method call failed on all RPC endpoints method: %s, attempted_urls: %v, errors: %v", op.name, attemptedURLs, errors)
}

// GetVoteAccounts gets the vote accounts from the first working RPC client

func (c *Client) GetVoteAccounts(ctx context.Context, opts *rpc.GetVoteAccountsOpts) (*rpc.GetVoteAccountsResult, error) {
	return executeWithRetry(c, ctx, rpcOperation[*rpc.GetVoteAccountsResult]{
		name: "GetVoteAccounts",
		execute: func(client *rpc.Client, ctx context.Context) (*rpc.GetVoteAccountsResult, error) {
			result, err := client.GetVoteAccounts(ctx, opts)
			if err == nil && result == nil {
				err = fmt.Errorf("getVoteAccounts returned null")
			}
			return result, err
		},
	})
}

// GetBalance gets the balance from the first working RPC client
func (c *Client) GetBalance(ctx context.Context, pubkey solana.PublicKey) (*rpc.GetBalanceResult, error) {
	return executeWithRetry(c, ctx, rpcOperation[*rpc.GetBalanceResult]{
		name: "GetBalance",
		execute: func(client *rpc.Client, ctx context.Context) (*rpc.GetBalanceResult, error) {
			result, err := client.GetBalance(ctx, pubkey, rpc.CommitmentProcessed)
			if err != nil {
				return nil, err
			}
			if result == nil {
				return nil, fmt.Errorf("getBalance returned null")
			}
			return result, nil
		},
	})
}

// GetSlot gets the current slot from the first working RPC client
func (c *Client) GetSlot(ctx context.Context) (uint64, error) {
	return executeWithRetry(c, ctx, rpcOperation[uint64]{
		name: "GetSlot",
		execute: func(client *rpc.Client, ctx context.Context) (uint64, error) {
			return client.GetSlot(ctx, rpc.CommitmentProcessed)
		},
	})
}

// GetClusterNodes tries each RPC client in order and returns the first successful response
func (c *Client) GetClusterNodes(ctx context.Context) ([]*rpc.GetClusterNodesResult, error) {
	return executeWithRetry(c, ctx, rpcOperation[[]*rpc.GetClusterNodesResult]{
		name: "GetClusterNodes",
		execute: func(client *rpc.Client, ctx context.Context) ([]*rpc.GetClusterNodesResult, error) {
			result, err := client.GetClusterNodes(ctx)
			if err == nil && result == nil {
				err = fmt.Errorf("getClusterNodes returned null")
			}
			for _, node := range result {
				if node == nil {
					return nil, fmt.Errorf("getClusterNodes returned a null entry")
				}
			}
			return result, err
		},
	})
}

// GetIdentity gets the identity from the first working RPC client
func (c *Client) GetIdentity(ctx context.Context) (*rpc.GetIdentityResult, error) {
	return executeWithRetry(c, ctx, rpcOperation[*rpc.GetIdentityResult]{
		name: "GetIdentity",
		execute: func(client *rpc.Client, ctx context.Context) (*rpc.GetIdentityResult, error) {
			result, err := client.GetIdentity(ctx)
			if err == nil && result == nil {
				err = fmt.Errorf("getIdentity returned null")
			}
			return result, err
		},
	})
}

// GetHealth gets the health from the first working RPC client
func (c *Client) GetHealth(ctx context.Context) (string, error) {
	result, err := executeWithRetry(c, ctx, rpcOperation[string]{
		name: "GetHealth",
		execute: func(client *rpc.Client, ctx context.Context) (string, error) {
			return client.GetHealth(ctx)
		},
	})

	if err != nil {
		// Return just the error message, not the full error
		return "", errors.New(extractErrorMessage(err))
	}

	return result, nil
}

// GetSlotWithCommitment gets the slot at the given commitment from the first working RPC client.
func (c *Client) GetSlotWithCommitment(ctx context.Context, commitment rpc.CommitmentType) (uint64, error) {
	return executeWithRetry(c, ctx, rpcOperation[uint64]{
		name: "GetSlotWithCommitment",
		execute: func(client *rpc.Client, ctx context.Context) (uint64, error) {
			return client.GetSlot(ctx, commitment)
		},
	})
}

// AgGenesisCert is the part of an Alpenglow genesis certificate this client needs.
// Blocks after Block.Slot are produced under Alpenglow consensus.
type AgGenesisCert struct {
	Block struct {
		Slot uint64 `json:"slot"`
	} `json:"block"`
}

// GetAgGenesisCert calls getAgGenesisCert. It returns nil while the cluster has not yet
// switched to Alpenglow. When no endpoint implements the method, the error wraps
// ErrMethodNotFound.
func (c *Client) GetAgGenesisCert(ctx context.Context) (*AgGenesisCert, error) {
	return executeWithRetry(c, ctx, rpcOperation[*AgGenesisCert]{
		name: "GetAgGenesisCert",
		execute: func(client *rpc.Client, ctx context.Context) (*AgGenesisCert, error) {
			var cert *AgGenesisCert
			if err := client.RPCCallForInto(ctx, &cert, "getAgGenesisCert", nil); err != nil {
				return nil, err
			}
			// Slot 0 is the cluster's genesis block, never an Alpenglow genesis. Seeing it means the
			// endpoint answered with something other than a certificate.
			if cert != nil && cert.Block.Slot == 0 {
				return nil, fmt.Errorf("getAgGenesisCert returned a certificate without a block slot")
			}
			return cert, nil
		},
	})
}

// FeatureStatus is the activation state of a feature gate account.
type FeatureStatus struct {
	Activated bool
	// ActivatedAt is the slot the feature activated at. It is only set when Activated is true.
	ActivatedAt uint64
}

// GetFeatureStatus reads a feature gate account at finalized commitment. A feature whose
// account does not exist yet, or is not owned by the feature program, is reported as not
// activated - the same rule the runtime applies. Anyone can send lamports to a feature address
// before activation, which leaves an empty system-owned account there (mainnet-beta's Alpenglow
// gate is one).
func (c *Client) GetFeatureStatus(ctx context.Context, feature solana.PublicKey) (FeatureStatus, error) {
	return executeWithRetry(c, ctx, rpcOperation[FeatureStatus]{
		name: "GetFeatureStatus",
		execute: func(client *rpc.Client, ctx context.Context) (FeatureStatus, error) {
			result, err := client.GetAccountInfoWithOpts(ctx, feature, &rpc.GetAccountInfoOpts{
				Encoding:   solana.EncodingBase64,
				Commitment: rpc.CommitmentFinalized,
			})
			if errors.Is(err, rpc.ErrNotFound) {
				return FeatureStatus{}, nil
			}
			if err != nil {
				return FeatureStatus{}, err
			}
			if result == nil || result.Value == nil {
				return FeatureStatus{}, fmt.Errorf("getAccountInfo returned null feature result")
			}
			if !result.Value.Owner.Equals(solana.FeatureProgramID) {
				return FeatureStatus{}, nil
			}
			if result.Value.Data == nil {
				return FeatureStatus{}, fmt.Errorf("getAccountInfo returned null feature data")
			}
			return decodeFeatureStatus(result.Value.Data.GetBinary())
		},
	})
}

// decodeFeatureStatus decodes the bincode layout of a feature account,
// Feature { activated_at: Option<u64> }: a 0 byte for None, or a 1 byte followed by a
// little-endian u64 slot.
func decodeFeatureStatus(data []byte) (FeatureStatus, error) {
	const someLen = 1 + 8
	if len(data) == 0 {
		return FeatureStatus{}, fmt.Errorf("feature account data is empty")
	}
	switch data[0] {
	case 0:
		return FeatureStatus{}, nil
	case 1:
		if len(data) < someLen {
			return FeatureStatus{}, fmt.Errorf("feature account data is %d bytes, want at least %d", len(data), someLen)
		}
		return FeatureStatus{Activated: true, ActivatedAt: binary.LittleEndian.Uint64(data[1:someLen])}, nil
	default:
		return FeatureStatus{}, fmt.Errorf("feature account data has invalid option tag %d", data[0])
	}
}

// VoteLag is a vote account's last vote together with the processed slot, both read from the
// same RPC node so the difference between them is meaningful.
type VoteLag struct {
	// Found is false when the node returned no vote account for the requested pubkey.
	Found          bool
	NodePubkey     solana.PublicKey
	LastVote       uint64
	ActivatedStake uint64
	// StakeUnavailable is true only for the binary-account fallback on an RPC
	// that does not implement getVoteAccounts. Vote-account data does not encode
	// delegated stake; zero must not be mistaken for a measured zero stake.
	StakeUnavailable bool
	ProcessedSlot    uint64
}

// Slots returns how many slots the last vote is behind the processed slot.
func (v VoteLag) Slots() uint64 {
	if v.LastVote >= v.ProcessedSlot {
		return 0
	}
	return v.ProcessedSlot - v.LastVote
}

// GetVoteLag reads a vote account and the processed slot from one RPC node. Unstaked and
// delinquent accounts are included, so Found is false only when the node knows no such account.
func (c *Client) GetVoteLag(ctx context.Context, votePubkey solana.PublicKey) (VoteLag, error) {
	return executeWithRetry(c, ctx, rpcOperation[VoteLag]{
		name: "GetVoteLag",
		execute: func(client *rpc.Client, ctx context.Context) (VoteLag, error) {
			keepUnstakedDelinquents := true
			accounts, err := client.GetVoteAccounts(ctx, &rpc.GetVoteAccountsOpts{
				Commitment:              rpc.CommitmentProcessed,
				VotePubkey:              &votePubkey,
				KeepUnstakedDelinquents: &keepUnstakedDelinquents,
			})
			if err != nil {
				if voteAccountsUnsupported(err) {
					return getBinaryVoteLag(ctx, client, votePubkey)
				}
				return VoteLag{}, err
			}
			if accounts == nil {
				return VoteLag{}, fmt.Errorf("getVoteAccounts returned null")
			}
			// Read the slot after the vote accounts so it is never older than the bank lastVote came from.
			processedSlot, err := client.GetSlot(ctx, rpc.CommitmentProcessed)
			if err != nil {
				return VoteLag{}, err
			}
			lag := VoteLag{ProcessedSlot: processedSlot}
			for _, account := range slices.Concat(accounts.Current, accounts.Delinquent) {
				if account.VotePubkey.Equals(votePubkey) {
					lag.Found = true
					lag.NodePubkey = account.NodePubkey
					lag.LastVote = account.LastVote
					lag.ActivatedStake = account.ActivatedStake
					break
				}
			}
			return lag, nil
		},
	})
}

// BLSPubkey is a compressed BLS public key, as stored in a vote account.
type BLSPubkey [48]byte

// The BLS pubkey's place in a vote account, from Agave's VoteStateV4 layout: a u32 version, four
// pubkeys, two u16 commissions and a u64, then an Option<[u8; 48]>.
const (
	voteStateVersionV4    = 3
	blsPubkeyOptionOffset = 4 + 4*32 + 2 + 2 + 8
	blsPubkeySliceLength  = blsPubkeyOptionOffset + 1 + len(BLSPubkey{})
	// maxMultipleAccounts is the most accounts getMultipleAccounts accepts in one call.
	maxMultipleAccounts = 100
)

// GetVoteAccountBLSPubkeys returns the BLS pubkeys of the given vote accounts. Only the bytes up
// to the key are fetched. Accounts that are missing, use an older vote state version or have no
// BLS pubkey are left out of the result.
func (c *Client) GetVoteAccountBLSPubkeys(ctx context.Context, votePubkeys []solana.PublicKey) (map[solana.PublicKey]BLSPubkey, error) {
	offset, length := uint64(0), uint64(blsPubkeySliceLength)
	opts := &rpc.GetMultipleAccountsOpts{
		Encoding:   solana.EncodingBase64,
		Commitment: rpc.CommitmentProcessed,
		DataSlice:  &rpc.DataSlice{Offset: &offset, Length: &length},
	}
	keys := make(map[solana.PublicKey]BLSPubkey, len(votePubkeys))
	for batch := range slices.Chunk(votePubkeys, maxMultipleAccounts) {
		accounts, err := executeWithRetry(c, ctx, rpcOperation[[]*rpc.Account]{
			name: "GetMultipleAccounts",
			execute: func(client *rpc.Client, ctx context.Context) ([]*rpc.Account, error) {
				result, err := client.GetMultipleAccountsWithOpts(ctx, batch, opts)
				if err != nil {
					return nil, err
				}
				if result == nil {
					return nil, fmt.Errorf("getMultipleAccounts returned null")
				}
				for _, account := range result.Value {
					if account != nil && account.Data == nil {
						return nil, fmt.Errorf("getMultipleAccounts returned null account data")
					}
				}
				if len(result.Value) != len(batch) {
					return nil, fmt.Errorf("getMultipleAccounts returned %d accounts for %d pubkeys", len(result.Value), len(batch))
				}
				return result.Value, nil
			},
		})
		if err != nil {
			return nil, err
		}
		for i, account := range accounts {
			if account == nil {
				continue
			}
			if key, ok := decodeVoteBLSPubkey(account.Data.GetBinary()); ok {
				keys[batch[i]] = key
			}
		}
	}
	return keys, nil
}

// decodeVoteBLSPubkey reads the BLS pubkey from the start of a vote account's data. ok is false
// unless the data is a VoteStateV4 with the key set.
func decodeVoteBLSPubkey(data []byte) (key BLSPubkey, ok bool) {
	if len(data) < blsPubkeySliceLength || binary.LittleEndian.Uint32(data) != voteStateVersionV4 || data[blsPubkeyOptionOffset] != 1 {
		return BLSPubkey{}, false
	}
	copy(key[:], data[blsPubkeyOptionOffset+1:])
	return key, true
}

// ErrMethodNotFound is wrapped by errors from methods that no configured endpoint implements.
var ErrMethodNotFound = errors.New("RPC method not implemented by any endpoint")

// methodNotFoundCode is the JSON-RPC 2.0 error code for an unknown method.
const methodNotFoundCode = -32601

// allMethodNotFound reports whether every error is a JSON-RPC "method not found" response.
func allMethodNotFound(errs []error) bool {
	for _, err := range errs {
		var rpcErr *jsonrpc.RPCError
		if !errors.As(err, &rpcErr) || rpcErr.Code != methodNotFoundCode {
			return false
		}
	}
	return true
}

// isPermanentHTTPError returns true when the error signals that the endpoint actively
// refused the request (403 Forbidden, 429 Too Many Requests, 503 Service Unavailable).
// These are distinct from transient network errors: they won't resolve by immediately
// retrying the same URL, so the caller should impose a cooldown before trying it again.
//
// The library surfaces two concrete error types for this:
//   - *jsonrpc.RPCError  — server responded with a JSON-RPC error body (Code is the RPC code)
//   - *jsonrpc.HTTPError — server returned a non-JSON 4xx/5xx (Code is the HTTP status)
func isPermanentHTTPError(err error) bool {
	var rpcErr *jsonrpc.RPCError
	if errors.As(err, &rpcErr) {
		return rpcErr.Code == 403 || rpcErr.Code == 429 || rpcErr.Code == 503
	}
	var httpErr *jsonrpc.HTTPError
	if errors.As(err, &httpErr) {
		return httpErr.Code == 403 || httpErr.Code == 429 || httpErr.Code == 503
	}
	return false
}

// isTransportError returns true when the endpoint could not be reached or did not answer in
// time (timeout, refused/reset connection, DNS failure, truncated response) as opposed to
// answering with an error. Without a cooldown such an endpoint is retried first on every call
// and costs a full timeout each time.
func isTransportError(err error) bool {
	var netErr net.Error
	return errors.As(err, &netErr) ||
		errors.Is(err, context.DeadlineExceeded) ||
		errors.Is(err, io.EOF) ||
		errors.Is(err, io.ErrUnexpectedEOF)
}

// extractErrorMessage extracts just the message from an RPC error
func extractErrorMessage(err error) string {
	if err == nil {
		return ""
	}

	// First, try to use reflection to find the Message field directly
	// This works if the error is an RPCError or directly contains it
	v := reflect.ValueOf(err)
	if v.Kind() == reflect.Ptr {
		v = v.Elem()
	}

	if v.Kind() == reflect.Struct {
		messageField := v.FieldByName("Message")
		if messageField.IsValid() && messageField.Kind() == reflect.String {
			message := messageField.String()
			if message != "" {
				return message
			}
		}
	}

	// If reflection didn't work, the error might be wrapped by fmt.Errorf
	// Parse the error string to extract the message from RPCError formatted by spew
	// Format: Message: (string) (len=17) "Node is unhealthy",
	errStr := err.Error()

	// Look for "Message:" followed by a quoted string
	msgIdx := strings.Index(errStr, "Message:")
	if msgIdx != -1 {
		// Find the quoted string after "Message:"
		// Skip past "Message:" and any type information like "(string) (len=17)"
		afterMsg := errStr[msgIdx+len("Message:"):]
		// Find the first quote
		quoteStart := strings.Index(afterMsg, `"`)
		if quoteStart != -1 {
			// Find the closing quote
			quoteEnd := strings.Index(afterMsg[quoteStart+1:], `"`)
			if quoteEnd != -1 {
				return afterMsg[quoteStart+1 : quoteStart+1+quoteEnd]
			}
		}
	}

	// Fall back to error string if we can't extract the message
	return errStr
}

func (c *Client) GetEpoch(ctx context.Context) (uint64, error) {
	return executeWithRetry(c, ctx, rpcOperation[uint64]{name: "GetEpochInfo", execute: func(client *rpc.Client, ctx context.Context) (uint64, error) {
		result, err := client.GetEpochInfo(ctx, rpc.CommitmentProcessed)
		if err != nil {
			return 0, err
		}
		if result == nil {
			return 0, fmt.Errorf("getEpochInfo returned null")
		}
		return result.Epoch, nil
	}})
}
