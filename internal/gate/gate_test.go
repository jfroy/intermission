package gate

import (
	"errors"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	gatev1 "github.com/jfroy/intermission/api/v1alpha1"
	"github.com/jfroy/intermission/internal/tracearr"
)

var t0 = time.Date(2026, 12, 12, 20, 0, 0, 0, time.UTC) // 12:00 in Los Angeles

func up() *tracearr.Server { return &tracearr.Server{ID: "s", Status: "up"} }

var sigPol = SignalPolicy{CountPaused: true, PausedStaleAfter: 30 * time.Minute}

func TestEvaluate(t *testing.T) {
	tests := []struct {
		name string
		poll Poll
		prev []gatev1.PausedStream
		want gatev1.Signal
		n    int
	}{
		{"error", Poll{Err: errors.New("x")}, nil, gatev1.SignalUnknown, 0},
		{"idle", Poll{Server: up()}, nil, gatev1.SignalIdle, 0},
		{"playing", Poll{Server: up(), Streams: []tracearr.Stream{{ID: "a", State: "playing"}}}, nil, gatev1.SignalActive, 1},
		{"unknown state counts", Poll{Server: up(), Streams: []tracearr.Stream{{ID: "a", State: "buffering"}}}, nil, gatev1.SignalActive, 1},
		{"fresh pause counts", Poll{Server: up(), Streams: []tracearr.Stream{{ID: "a", State: "paused"}}}, nil, gatev1.SignalActive, 1},
		{"stale pause idle", Poll{Server: up(), Streams: []tracearr.Stream{{ID: "a", State: "paused"}}},
			[]gatev1.PausedStream{{ID: "a", Since: metav1.NewTime(t0.Add(-31 * time.Minute))}}, gatev1.SignalIdle, 0},
		{"link down", Poll{Server: &tracearr.Server{ID: "s", Status: "down"}}, nil, gatev1.SignalUnknown, 0},
		{"link unknown", Poll{Server: &tracearr.Server{ID: "s", Status: "unknown"}}, nil, gatev1.SignalUnknown, 0},
		{"server missing", Poll{}, nil, gatev1.SignalUnknown, 0},
		{"historical", Poll{Server: &tracearr.Server{ID: "s", Status: "up", Historical: true}}, nil, gatev1.SignalUnknown, 0},
		{"stream beats link down", Poll{Server: &tracearr.Server{ID: "s", Status: "down"},
			Streams: []tracearr.Stream{{ID: "a", State: "playing"}}}, nil, gatev1.SignalActive, 1},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := Evaluate(t0, tt.poll, tt.prev, sigPol)
			if got.Signal != tt.want || got.CountingStreams != tt.n {
				t.Fatalf("got %s/%d (%s), want %s/%d", got.Signal, got.CountingStreams, got.Reason, tt.want, tt.n)
			}
		})
	}
}

func TestEvaluatePauseBookkeeping(t *testing.T) {
	since := metav1.NewTime(t0.Add(-5 * time.Minute))
	prev := []gatev1.PausedStream{{ID: "a", Since: since}, {ID: "gone", Since: since}}
	p := Poll{Server: up(), Streams: []tracearr.Stream{{ID: "a", State: "paused"}, {ID: "b", State: "paused"}, {ID: "c", State: "playing"}}}
	got := Evaluate(t0, p, prev, sigPol)
	if len(got.Paused) != 2 || got.Paused[0].ID != "a" || !got.Paused[0].Since.Equal(&since) ||
		got.Paused[1].ID != "b" || !got.Paused[1].Since.Time.Equal(t0) {
		t.Fatalf("paused = %+v", got.Paused)
	}
	// A failed poll keeps the bookkeeping.
	if got := Evaluate(t0, Poll{Err: errors.New("x")}, prev, sigPol); len(got.Paused) != 2 {
		t.Fatalf("failed poll dropped bookkeeping: %+v", got.Paused)
	}
	// countPaused=false: paused never counts.
	if got := Evaluate(t0, Poll{Server: up(), Streams: []tracearr.Stream{{ID: "a", State: "paused"}}}, nil,
		SignalPolicy{CountPaused: false, PausedStaleAfter: time.Hour}); got.Signal != gatev1.SignalIdle {
		t.Fatalf("countPaused=false: %s", got.Signal)
	}
}

func testPolicy(t *testing.T) Policy {
	w, err := ParseWindow("03:00", "06:00", "America/Los_Angeles")
	if err != nil {
		t.Fatal(err)
	}
	return Policy{
		SignalPolicy: sigPol, QuietPeriod: 10 * time.Minute, PollInterval: 30 * time.Second,
		MaxHold: 24 * time.Hour, Window: w, UnknownHolds: true,
		OpenWhenWorkloadUnready: 2 * time.Minute, RolloutTimeout: 30 * time.Minute,
	}
}

func at(d time.Duration) *time.Time { t := t0.Add(d); return &t }

func TestDecide(t *testing.T) {
	pol := testPolicy(t)
	// 04:00 Los Angeles on Dec 13 = 12:00 UTC.
	inWindow := time.Date(2026, 12, 13, 12, 0, 0, 0, time.UTC)

	tests := []struct {
		name       string
		in         Inputs
		hold       bool
		phase      gatev1.Phase
		reason     string
		mayRestart bool
	}{
		{"active holds preemptively", Inputs{Now: t0, Signal: gatev1.SignalActive, Phase: gatev1.PhaseOpen},
			true, gatev1.PhaseHeld, "Playback", false},
		{"unknown holds", Inputs{Now: t0, Signal: gatev1.SignalUnknown, Phase: gatev1.PhaseOpen},
			true, gatev1.PhaseHeld, "SignalUnknown", false},
		{"held, idle 5m: keep holding", Inputs{Now: t0, Signal: gatev1.SignalIdle, IdleSince: at(-5 * time.Minute), Phase: gatev1.PhaseHeld},
			true, gatev1.PhaseHeld, "QuietPeriod", false},
		{"held, idle 10m: release", Inputs{Now: t0, Signal: gatev1.SignalIdle, IdleSince: at(-10 * time.Minute), Phase: gatev1.PhaseHeld},
			false, gatev1.PhaseReleasing, "Idle", false},
		{"open, idle 1m: stay open, no restart", Inputs{Now: t0, Signal: gatev1.SignalIdle, IdleSince: at(-time.Minute), Phase: gatev1.PhaseOpen},
			false, gatev1.PhaseOpen, "Idle", false},
		{"open, quiet: restart allowed", Inputs{Now: t0, Signal: gatev1.SignalIdle, IdleSince: at(-time.Hour), Phase: gatev1.PhaseOpen},
			false, gatev1.PhaseOpen, "Idle", true},
		{"releasing: never re-hold", Inputs{Now: t0, Signal: gatev1.SignalActive, Phase: gatev1.PhaseReleasing, ReleaseStartedAt: at(-time.Minute)},
			false, gatev1.PhaseReleasing, "RolloutInProgress", false},
		{"releasing done, active: hold", Inputs{Now: t0, Signal: gatev1.SignalActive, Phase: gatev1.PhaseReleasing, ReleaseStartedAt: at(-time.Minute), RolloutDone: true},
			true, gatev1.PhaseHeld, "Playback", false},
		{"releasing timed out, active: hold", Inputs{Now: t0, Signal: gatev1.SignalActive, Phase: gatev1.PhaseReleasing, ReleaseStartedAt: at(-time.Hour)},
			true, gatev1.PhaseHeld, "Playback", false},
		{"bypass", Inputs{Now: t0, Signal: gatev1.SignalActive, Phase: gatev1.PhaseHeld, BypassUntil: at(time.Hour)},
			false, gatev1.PhaseReleasing, "Bypass", false},
		{"expired bypass", Inputs{Now: t0, Signal: gatev1.SignalActive, Phase: gatev1.PhaseHeld, BypassUntil: at(-time.Second)},
			true, gatev1.PhaseHeld, "Playback", false},
		{"workload unready 3m: open", Inputs{Now: t0, Signal: gatev1.SignalUnknown, Phase: gatev1.PhaseHeld, WorkloadUnreadyFor: 3 * time.Minute},
			false, gatev1.PhaseReleasing, "WorkloadUnready", false},
		{"workload unready 1m: hold", Inputs{Now: t0, Signal: gatev1.SignalUnknown, Phase: gatev1.PhaseHeld, WorkloadUnreadyFor: time.Minute},
			true, gatev1.PhaseHeld, "SignalUnknown", false},
		{"max hold outside window: hold", Inputs{Now: t0, Signal: gatev1.SignalActive, Phase: gatev1.PhaseHeld, PendingSince: at(-25 * time.Hour)},
			true, gatev1.PhaseHeld, "Playback", false},
		{"max hold in window: release", Inputs{Now: inWindow, Signal: gatev1.SignalActive, Phase: gatev1.PhaseHeld, PendingSince: ptr(inWindow.Add(-25 * time.Hour))},
			false, gatev1.PhaseReleasing, "MaxHold", false},
		{"in window but under max hold: hold", Inputs{Now: inWindow, Signal: gatev1.SignalActive, Phase: gatev1.PhaseHeld, PendingSince: ptr(inWindow.Add(-time.Hour))},
			true, gatev1.PhaseHeld, "Playback", false},
		{"manual suspend: hands off", Inputs{Now: t0, Signal: gatev1.SignalActive, Phase: gatev1.PhaseHeld, ManualSuspend: true},
			false, gatev1.PhaseManualSuspend, "ManualSuspend", false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			d := Decide(tt.in, pol)
			if d.Hold != tt.hold || d.Phase != tt.phase || d.Reason != tt.reason || d.MayRestart != tt.mayRestart {
				t.Fatalf("got hold=%v phase=%s reason=%s restart=%v; want %v %s %s %v",
					d.Hold, d.Phase, d.Reason, d.MayRestart, tt.hold, tt.phase, tt.reason, tt.mayRestart)
			}
			if d.Hold && !d.Backstop {
				t.Fatal("hold without backstop")
			}
		})
	}
}

func TestDecideUnknownRelease(t *testing.T) {
	pol := testPolicy(t)
	pol.UnknownHolds = false
	d := Decide(Inputs{Now: t0, Signal: gatev1.SignalUnknown, IdleSince: at(-time.Hour), Phase: gatev1.PhaseHeld}, pol)
	if d.Hold || d.Phase != gatev1.PhaseReleasing {
		t.Fatalf("unknownSignal=release: %+v", d)
	}
}

func TestDecideManualBackstop(t *testing.T) {
	pol := testPolicy(t)
	if d := Decide(Inputs{Now: t0, Signal: gatev1.SignalActive, ManualSuspend: true}, pol); !d.Backstop {
		t.Fatal("manual suspend during playback must arm the backstop")
	}
	if d := Decide(Inputs{Now: t0, Signal: gatev1.SignalIdle, ManualSuspend: true}, pol); d.Backstop {
		t.Fatal("manual suspend while idle must not arm the backstop")
	}
}

func ptr(t time.Time) *time.Time { return &t }

func TestWindow(t *testing.T) {
	w, _ := ParseWindow("03:00", "06:00", "America/Los_Angeles")
	for _, c := range []struct {
		utc  string
		want bool
	}{
		{"2026-12-13T10:59:59Z", false}, // 02:59 PST
		{"2026-12-13T11:00:00Z", true},  // 03:00 PST
		{"2026-12-13T13:59:00Z", true},  // 05:59 PST
		{"2026-12-13T14:00:00Z", false}, // 06:00 PST
		{"2026-07-13T10:30:00Z", true},  // 03:30 PDT
	} {
		tm, _ := time.Parse(time.RFC3339, c.utc)
		if got := w.Contains(tm); got != c.want {
			t.Errorf("%s: got %v", c.utc, got)
		}
	}
	wrap, _ := ParseWindow("23:00", "02:00", "UTC")
	if !wrap.Contains(time.Date(2026, 1, 1, 1, 0, 0, 0, time.UTC)) || wrap.Contains(time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC)) {
		t.Error("wrapping window")
	}
	if _, err := ParseWindow("3am", "06:00", "UTC"); err == nil {
		t.Error("bad clock accepted")
	}
}

func TestFindConfigRefs(t *testing.T) {
	spec := &corev1.PodSpec{
		Volumes: []corev1.Volume{
			{VolumeSource: corev1.VolumeSource{Secret: &corev1.SecretVolumeSource{SecretName: "silo-pg"}}},
			{VolumeSource: corev1.VolumeSource{ConfigMap: &corev1.ConfigMapVolumeSource{LocalObjectReference: corev1.LocalObjectReference{Name: "cluster-ca.crt"}}}},
			{VolumeSource: corev1.VolumeSource{Projected: &corev1.ProjectedVolumeSource{Sources: []corev1.VolumeProjection{
				{Secret: &corev1.SecretProjection{LocalObjectReference: corev1.LocalObjectReference{Name: "proj"}}}}}}},
			{VolumeSource: corev1.VolumeSource{PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: "x"}}},
		},
		InitContainers: []corev1.Container{{EnvFrom: []corev1.EnvFromSource{{ConfigMapRef: &corev1.ConfigMapEnvSource{LocalObjectReference: corev1.LocalObjectReference{Name: "init-cm"}}}}}},
		Containers: []corev1.Container{{
			EnvFrom: []corev1.EnvFromSource{{SecretRef: &corev1.SecretEnvSource{LocalObjectReference: corev1.LocalObjectReference{Name: "silo"}}}},
			Env: []corev1.EnvVar{{Name: "K", ValueFrom: &corev1.EnvVarSource{SecretKeyRef: &corev1.SecretKeySelector{
				LocalObjectReference: corev1.LocalObjectReference{Name: "silo-litellm"}, Key: "k"}}}},
		}},
	}
	got := FindConfigRefs(spec, []string{"extra"}, nil, []string{"proj"}, nil)
	wantS := []string{"extra", "silo", "silo-litellm", "silo-pg"}
	wantC := []string{"cluster-ca.crt", "init-cm"}
	if !equal(got.Secrets, wantS) || !equal(got.ConfigMaps, wantC) {
		t.Fatalf("got %+v", got)
	}
}

func equal(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

func TestHashes(t *testing.T) {
	a := []ConfigObject{{Kind: "Secret", Name: "a", Data: map[string][]byte{"k": []byte("1")}}, {Kind: "ConfigMap", Name: "b", StringData: map[string]string{"x": "y"}}}
	b := []ConfigObject{a[1], a[0]}
	if HashConfig(a) != HashConfig(b) {
		t.Fatal("order changes config hash")
	}
	c := []ConfigObject{{Kind: "Secret", Name: "a", Data: map[string][]byte{"k": []byte("2")}}, a[1]}
	if HashConfig(a) == HashConfig(c) {
		t.Fatal("data change not detected")
	}
	s1 := map[string]any{"interval": "1h", "suspend": true}
	s2 := map[string]any{"interval": "1h", "suspend": false}
	s3 := map[string]any{"interval": "1h"}
	if HashSpecWithoutSuspend(s1) != HashSpecWithoutSuspend(s2) || HashSpecWithoutSuspend(s2) != HashSpecWithoutSuspend(s3) {
		t.Fatal("suspend affects spec hash")
	}
	if HashSpecWithoutSuspend(s3) == HashSpecWithoutSuspend(map[string]any{"interval": "2h"}) {
		t.Fatal("spec change not detected")
	}
}
