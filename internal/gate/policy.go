package gate

import (
	"fmt"
	"time"

	gatev1 "github.com/jfroy/intermission/api/v1alpha1"
)

// Policy is the resolved, defaulted policy.
type Policy struct {
	SignalPolicy
	QuietPeriod             time.Duration
	PollInterval            time.Duration
	MaxHold                 time.Duration
	Window                  Window
	UnknownHolds            bool
	OpenWhenWorkloadUnready time.Duration
	RolloutTimeout          time.Duration
}

// Inputs is everything Decide needs to know about the world.
type Inputs struct {
	Now    time.Time
	Signal gatev1.Signal
	// IdleSince is when the signal last turned Idle (nil when not Idle).
	IdleSince *time.Time
	// Phase is the gate's current phase.
	Phase gatev1.Phase
	// ManualSuspend is true when someone other than the gate suspended the HelmRelease.
	ManualSuspend bool
	// BypassUntil, when in the future, opens the gate.
	BypassUntil *time.Time
	// WorkloadUnreadyFor is how long the workload has been unavailable (0 when available).
	WorkloadUnreadyFor time.Duration
	// PendingSince is when the first held change was seen (nil when nothing is pending).
	PendingSince *time.Time
	// ReleaseStartedAt is set while Phase is Releasing.
	ReleaseStartedAt *time.Time
	// RolloutDone is true once the HelmRelease is Ready at its generation and the Deployment rolled out.
	RolloutDone bool
}

// Decision is what the gate should do now.
type Decision struct {
	// Hold is whether the gate should suspend the HelmRelease.
	Hold bool
	// Backstop is whether the admission backstop should be armed (held=true).
	Backstop bool
	// Phase is the phase the gate should be in after acting.
	Phase  gatev1.Phase
	Reason string
	// MayRestart is true when a config restart may happen now.
	MayRestart bool
	// Requeue is when to look again.
	Requeue time.Duration
}

// Decide applies the gate's rules in priority order.
func Decide(in Inputs, pol Policy) Decision {
	poll := pol.PollInterval

	// 1. Someone else's suspend: hands off the HelmRelease. Keep the backstop
	//    in step with playback so manual work still can't restart a stream.
	if in.ManualSuspend {
		return Decision{Phase: gatev1.PhaseManualSuspend, Reason: "ManualSuspend",
			Backstop: in.Signal != gatev1.SignalIdle, Requeue: poll}
	}

	// 2. Never re-hold mid-rollout: a hold now would leave a half-applied release.
	if in.Phase == gatev1.PhaseReleasing && !in.RolloutDone && in.ReleaseStartedAt != nil &&
		in.Now.Sub(*in.ReleaseStartedAt) < pol.RolloutTimeout {
		return Decision{Hold: false, Phase: gatev1.PhaseReleasing, Reason: "RolloutInProgress", Requeue: 5 * time.Second}
	}

	open := func(reason string) Decision {
		d := Decision{Hold: false, Phase: gatev1.PhaseOpen, Reason: reason, MayRestart: true, Requeue: poll}
		if in.Phase == gatev1.PhaseHeld {
			// Leaving a hold goes through Releasing so the rollout is watched.
			d.Phase = gatev1.PhaseReleasing
			d.MayRestart = false
			d.Requeue = 5 * time.Second
		}
		return d
	}
	hold := func(reason string) Decision {
		return Decision{Hold: true, Backstop: true, Phase: gatev1.PhaseHeld, Reason: reason, Requeue: poll}
	}

	// 3. Escape hatches, then the fail-open cases.
	if in.BypassUntil != nil && in.Now.Before(*in.BypassUntil) {
		return open("Bypass")
	}
	if pol.OpenWhenWorkloadUnready > 0 && in.WorkloadUnreadyFor >= pol.OpenWhenWorkloadUnready {
		return open("WorkloadUnready")
	}
	if in.PendingSince != nil && in.Now.Sub(*in.PendingSince) >= pol.MaxHold && pol.Window.Contains(in.Now) {
		return open("MaxHold")
	}

	// 4. Playback.
	signal := in.Signal
	if signal == gatev1.SignalUnknown && !pol.UnknownHolds {
		signal = gatev1.SignalIdle
	}
	switch signal {
	case gatev1.SignalActive:
		return hold("Playback")
	case gatev1.SignalUnknown:
		return hold("SignalUnknown")
	}

	// 5. Idle. Release a hold only after the quiet period; an open gate stays open.
	held := in.Phase == gatev1.PhaseHeld
	quiet := in.IdleSince != nil && in.Now.Sub(*in.IdleSince) >= pol.QuietPeriod
	if held && !quiet {
		d := hold("QuietPeriod")
		if in.IdleSince != nil {
			if left := pol.QuietPeriod - in.Now.Sub(*in.IdleSince); left < d.Requeue {
				d.Requeue = left
			}
		}
		return d
	}
	if !held && !quiet {
		// Open and idle, but not for the quiet period yet: no hold, no restart.
		return Decision{Hold: false, Phase: gatev1.PhaseOpen, Reason: "Idle", Requeue: poll}
	}
	return open("Idle")
}

// Window is a daily wall-clock window in a time zone. End before Start wraps midnight.
type Window struct {
	Start, End time.Duration // since midnight
	Loc        *time.Location
}

// ParseWindow parses "HH:MM" bounds in a named time zone.
func ParseWindow(start, end, tz string) (Window, error) {
	loc, err := time.LoadLocation(tz)
	if err != nil {
		return Window{}, fmt.Errorf("time zone %q: %w", tz, err)
	}
	s, err := parseClock(start)
	if err != nil {
		return Window{}, err
	}
	e, err := parseClock(end)
	if err != nil {
		return Window{}, err
	}
	return Window{Start: s, End: e, Loc: loc}, nil
}

func parseClock(s string) (time.Duration, error) {
	t, err := time.Parse("15:04", s)
	if err != nil {
		return 0, fmt.Errorf("clock %q: %w", s, err)
	}
	return time.Duration(t.Hour())*time.Hour + time.Duration(t.Minute())*time.Minute, nil
}

// Contains reports whether t falls in the window.
func (w Window) Contains(t time.Time) bool {
	if w.Loc == nil {
		return false
	}
	lt := t.In(w.Loc)
	tod := time.Duration(lt.Hour())*time.Hour + time.Duration(lt.Minute())*time.Minute + time.Duration(lt.Second())*time.Second
	if w.Start <= w.End {
		return tod >= w.Start && tod < w.End
	}
	return tod >= w.Start || tod < w.End
}
