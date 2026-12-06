package cache

import (
	"sync"
	"time"
)

// State represents the current state of the HA manager
type State struct {
	// Metadata
	ValidatorName string
	Hostname      string
	PublicIP      string
	Role          string // "active", "passive", "unknown"
	RuntimePubkey string
	Status        string // "healthy", "unhealthy", "unknown"

	// Peer information
	PeerCount    int
	SelfInGossip bool

	// Failover status
	FailoverStatus string // "idle", "becoming_active", "becoming_passive"

	// Update availability
	UpdateAvailable bool

	// Consensus
	ConsensusPhase       string // "unknown", "tower", "migrating", "alpenglow"
	AlpenglowGenesisSlot uint64 // 0 when unknown
	// ActiveVoteLagSlots is the active peer's vote lag from the last sample; nil when not measured.
	ActiveVoteLagSlots *uint64
	// Alpenglow holds signals that are only tracked in the Alpenglow phase; nil otherwise.
	Alpenglow *AlpenglowState

	// Timestamps
	LastUpdated       time.Time
	LoopCompletedAt   time.Time
	ObservationAt     time.Time
	ObservationOK     bool
	CommandStartedAt  time.Time
	CommandInProgress bool
	CommandFailed     bool
}

// AlpenglowState holds the signals that are only tracked while the cluster runs Alpenglow.
type AlpenglowState struct {
	LocalGenesisMatch      bool
	FinalizedSlot          uint64
	ClusterLive            bool
	NetworkStakeRatio      float64
	NetworkStakeRatioKnown bool
}

// Cache provides thread-safe access to the HA manager state
type Cache struct {
	mu    sync.RWMutex
	state State
}

// New creates a new cache instance
func New() *Cache {
	return &Cache{}
}

// UpdateState updates the cached state, preserving fields managed outside the
// main HA loop (e.g. UpdateAvailable which is set by the update checker).
func (c *Cache) UpdateState(state State) {
	c.mu.Lock()
	defer c.mu.Unlock()

	state.UpdateAvailable = c.state.UpdateAvailable
	state.LoopCompletedAt = c.state.LoopCompletedAt
	state.ObservationAt = c.state.ObservationAt
	state.ObservationOK = c.state.ObservationOK
	state.CommandStartedAt = c.state.CommandStartedAt
	state.CommandInProgress = c.state.CommandInProgress
	state.CommandFailed = c.state.CommandFailed
	state.LastUpdated = time.Now()
	c.state = state
}

// SetUpdateAvailable records whether a newer version of the application is available.
func (c *Cache) SetUpdateAvailable(available bool) {
	c.mu.Lock()
	defer c.mu.Unlock()

	c.state.UpdateAvailable = available
}

// GetState returns a copy of the current state
func (c *Cache) GetState() State {
	c.mu.RLock()
	defer c.mu.RUnlock()

	return c.state
}

func (c *Cache) Observe(ok bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.state.ObservationOK = ok
	if ok {
		c.state.ObservationAt = time.Now()
	}
}
func (c *Cache) CompleteLoop() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.state.LoopCompletedAt = time.Now()
}
func (c *Cache) StartCommand(status string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.state.CommandInProgress = true
	c.state.CommandStartedAt = time.Now()
	c.state.CommandFailed = false
	c.state.FailoverStatus = status
}
func (c *Cache) FinishCommand(failed bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.state.CommandInProgress = false
	c.state.CommandFailed = failed
	if failed {
		c.state.FailoverStatus = "command_failed"
	} else {
		c.state.FailoverStatus = "idle"
	}
}
