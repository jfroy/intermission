// Package gate holds the intermission's pure decision logic: no Kubernetes or
// HTTP calls, so every rule can be tested with plain values.
package gate

import (
	"sort"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	gatev1 "github.com/jfroy/intermission/api/v1alpha1"
	"github.com/jfroy/intermission/internal/tracearr"
)

// Poll is one round of calls to Tracearr. Err is set when any call failed.
type Poll struct {
	Err     error
	Server  *tracearr.Server // nil when the server id is not in Tracearr's list
	Streams []tracearr.Stream
}

// SignalPolicy is the part of the policy that decides which streams count.
type SignalPolicy struct {
	CountPaused      bool
	PausedStaleAfter time.Duration
}

// SignalResult is the outcome of Evaluate.
type SignalResult struct {
	Signal          gatev1.Signal
	CountingStreams int
	// Paused is the updated pause bookkeeping to store in status.
	Paused []gatev1.PausedStream
	Reason string
}

// Evaluate turns a Tracearr poll into Active, Idle or Unknown.
//
// prev holds when each stream was first seen paused; Tracearr does not report
// a pause timestamp, so the gate keeps its own. A stream that resumes or ends
// drops out of the bookkeeping.
func Evaluate(now time.Time, p Poll, prev []gatev1.PausedStream, pol SignalPolicy) SignalResult {
	if p.Err != nil {
		// Keep pause bookkeeping across a failed poll so a Tracearr blip does not
		// reset a 30-minute pause to zero.
		return SignalResult{Signal: gatev1.SignalUnknown, Paused: prev, Reason: "TracearrError"}
	}

	since := make(map[string]metav1.Time, len(prev))
	for _, ps := range prev {
		since[ps.ID] = ps.Since
	}

	var paused []gatev1.PausedStream
	counting := 0
	for _, s := range p.Streams {
		switch s.State {
		case tracearr.StatePaused:
			t, ok := since[s.ID]
			if !ok {
				t = metav1.NewTime(now)
			}
			paused = append(paused, gatev1.PausedStream{ID: s.ID, Since: t})
			if pol.CountPaused && now.Sub(t.Time) < pol.PausedStaleAfter {
				counting++
			}
		default:
			// playing, and any state a future Tracearr adds (e.g. buffering),
			// counts: guessing idle risks a viewer's stream.
			counting++
		}
	}
	sort.Slice(paused, func(i, j int) bool { return paused[i].ID < paused[j].ID })

	res := SignalResult{CountingStreams: counting, Paused: paused}
	switch {
	case counting > 0:
		// A stream is proof of playback whatever the link status says.
		res.Signal, res.Reason = gatev1.SignalActive, "Playback"
	case p.Server == nil:
		res.Signal, res.Reason = gatev1.SignalUnknown, "ServerNotInTracearr"
	case p.Server.Historical:
		res.Signal, res.Reason = gatev1.SignalUnknown, "ServerHistorical"
	case p.Server.Status != "up":
		// down or unknown: an empty list from a server Tracearr cannot see is not idle.
		res.Signal, res.Reason = gatev1.SignalUnknown, "ServerLink"+titleCase(p.Server.Status)
	default:
		res.Signal, res.Reason = gatev1.SignalIdle, "NoPlayback"
	}
	return res
}

func titleCase(s string) string {
	if s == "" {
		return "Missing"
	}
	b := []byte(s)
	if b[0] >= 'a' && b[0] <= 'z' {
		b[0] -= 'a' - 'A'
	}
	return string(b)
}
