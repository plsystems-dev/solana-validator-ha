package ha

import (
	"context"
	"fmt"
	"net/http"
	"time"

	"github.com/sol-strategies/solana-validator-ha/internal/config"
)

func (m *Manager) commandContext() (context.Context, context.CancelFunc) {
	timeout := m.cfg.Failover.CommandTimeoutDuration
	if timeout <= 0 {
		timeout = 2 * time.Minute
	}
	return context.WithTimeout(m.ctx, timeout)
}
func (m *Manager) reconcileOwnership() {
	if m.cfg.Failover.Reconcile.Command == "" {
		return
	}
	interval := m.cfg.Failover.ReconcileIntervalDuration
	if interval <= 0 {
		interval = 15 * time.Second
	}
	if time.Since(m.lastReconciledAt) < interval {
		return
	}
	m.lastReconciledAt = time.Now()
	ctx, cancel := m.commandContext()
	defer cancel()
	m.cache.StartCommand("reconciling")
	m.metrics.RefreshMetrics()
	err := m.cfg.Failover.Reconcile.RunCommand(config.RoleCommandRunOptions{Context: ctx, DryRun: m.cfg.Failover.DryRun, LoggerPrefix: m.logPrefix})
	m.cache.FinishCommand(err != nil)
	m.metrics.RefreshMetrics()
	if err != nil {
		m.logger.Warn("state reconciliation unavailable; retaining current identity", "error", err)
	}
}

// Health reports protection readiness, not merely whether an HTTP goroutine lives.
func (m *Manager) handleHealth(w http.ResponseWriter, r *http.Request) {
	m.writeHealth(w, m.ctx, time.Now())
}
func (m *Manager) writeHealth(w http.ResponseWriter, ctx context.Context, now time.Time) {
	reason := m.healthReason(ctx, now)
	if reason != "healthy" {
		w.WriteHeader(http.StatusServiceUnavailable)
	}
	_, _ = fmt.Fprintln(w, reason)
}
func (m *Manager) healthReason(ctx context.Context, now time.Time) string {
	state := m.cache.GetState()
	freshness := max(30*time.Second, 4*m.cfg.Failover.PollIntervalDuration)
	switch {
	case ctx.Err() != nil:
		return "stopping"
	case state.CommandInProgress:
		return "command_in_progress"
	case state.CommandFailed:
		return "command_failed_outcome_requires_verification"
	case state.LoopCompletedAt.IsZero() || now.Sub(state.LoopCompletedAt) > freshness:
		return "decision_loop_stale"
	case !state.ObservationOK || state.ObservationAt.IsZero() || now.Sub(state.ObservationAt) > freshness:
		return "observations_unavailable_or_stale"
	case state.Alpenglow != nil && !state.Alpenglow.ClusterLive:
		return "observed_finalization_stalled"
	}
	return "healthy"
}
