package recording

import (
	"encoding/json"
	"fmt"
	"github.com/stretchr/testify/require"
	"runtime"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func TestLongOutageKeepsInitialContextAndRecentTailWithExactOmissionCounts(t *testing.T) {
	var ring Ring
	for i := range ringSize {
		ring.Add(GossipSample{LeaderlessSamplesCount: i})
	}
	r := New(NodeInfo{}, ConfigSnapshot{}, time.Now(), ring.Snapshot())
	const samples = 20000
	detail := strings.Repeat("d", maxDetailBytes+123)
	for i := range samples {
		r.AddSample(GossipSample{LeaderlessSamplesCount: ringSize + i, RPCError: true})
		r.AddEvent(fmt.Sprintf("sample-%d", i), detail)
	}
	require.Len(t, r.event.GossipSamples, maxIncidentSamples)
	require.Equal(t, maxIncidentSamples, cap(r.event.GossipSamples))
	require.Len(t, r.event.Timeline, maxIncidentTimeline)
	require.Equal(t, maxIncidentTimeline, cap(r.event.Timeline))
	require.EqualValues(t, ringSize+samples-maxIncidentSamples, r.event.DroppedGossipSamples)
	require.EqualValues(t, samples-maxIncidentTimeline, r.event.DroppedTimelineEntries)
	require.EqualValues(t, samples*123, r.event.TruncatedDetailBytes)
	require.Equal(t, ring.Snapshot(), r.event.GossipSamples[:ringSize])
	require.Equal(t, ringSize+samples-1, r.event.GossipSamples[len(r.event.GossipSamples)-1].LeaderlessSamplesCount)
	require.Equal(t, "sample-0", r.event.Timeline[0].Event)
	require.Equal(t, "sample-19999", r.event.Timeline[len(r.event.Timeline)-1].Event)
	encoded, err := json.Marshal(r.event)
	require.NoError(t, err)
	require.Less(t, len(encoded), 1024*1024, "serialized incident must remain bounded after a prolonged outage")
}

func TestBlockedWriterDropsAllJobKindsWithoutBlockingOrSpawningWaiters(t *testing.T) {
	q := make(chan writeJob, writeQueueSize)
	blocked, release, done := make(chan struct{}), make(chan struct{}), make(chan struct{})
	go func() { <-q; close(blocked); <-release; close(done) }()
	defer func() { close(release); <-done }()
	r := makeRecorder()
	r.queue = q
	r.CheckpointAsync("unused", nil)
	<-blocked
	beforeGoroutines := runtime.NumGoroutine()
	beforeDrops := DroppedWrites()
	var failed atomic.Uint64
	onError := func(err error) {
		if err == nil {
			t.Error("queue drop lacked an error")
		}
		failed.Add(1)
	}
	const rounds = 1000
	loopDone := make(chan struct{})
	go func() {
		defer close(loopDone)
		for i := range rounds {
			r.AddSample(GossipSample{LeaderlessSamplesCount: i, RPCError: true})
			r.CheckpointAsync("unused", onError)
			finished := makeRecorder()
			finished.queue = q
			finished.FinishAsync("unused", Outcome{Result: "activation_failed"}, onError)
			discarded := makeRecorder()
			discarded.queue = q
			discarded.DiscardAsync("unused", onError)
		}
	}()
	select {
	case <-loopDone:
	case <-time.After(5 * time.Second):
		t.Fatal("blocked recording writer held the control path")
	}
	wantDropped := uint64(3*rounds - writeQueueSize)
	require.Equal(t, wantDropped, DroppedWrites()-beforeDrops)
	require.Equal(t, wantDropped, failed.Load())
	require.Equal(t, writeQueueSize, len(q))
	require.LessOrEqual(t, runtime.NumGoroutine(), beforeGoroutines+1, "full final/discard queues must not spawn waiting goroutines")
	retainedBytes := 0
	for range writeQueueSize {
		retainedBytes += len((<-q).data)
	}
	require.Less(t, retainedBytes, writeQueueSize*1024*1024, "queued snapshots must have a fixed memory bound")
	require.Len(t, r.event.GossipSamples, maxIncidentSamples)
}
