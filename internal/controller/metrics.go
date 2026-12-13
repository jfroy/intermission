package controller

import (
	"github.com/prometheus/client_golang/prometheus"
	"sigs.k8s.io/controller-runtime/pkg/metrics"

	gatev1 "github.com/jfroy/intermission/api/v1alpha1"
)

var (
	labels = []string{"namespace", "name"}

	mHeld = prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Name: "intermission_held", Help: "1 while the gate holds its HelmRelease.",
	}, labels)
	mSignal = prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Name: "intermission_signal", Help: "1 for the current playback signal (Active, Idle, Unknown).",
	}, append(labels, "signal"))
	mPhase = prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Name: "intermission_phase", Help: "1 for the gate's current phase.",
	}, append(labels, "phase"))
	mPending = prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Name: "intermission_pending", Help: "Number of kinds of change held (values, chart, config).",
	}, labels)
	mPendingSince = prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Name: "intermission_pending_since_timestamp_seconds", Help: "When the first held change was seen; 0 when none.",
	}, labels)
	mTracearrUp = prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Name: "intermission_tracearr_up", Help: "1 when the last Tracearr poll succeeded.",
	}, labels)
	mLastPoll = prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Name: "intermission_last_poll_timestamp_seconds", Help: "When the gate last polled Tracearr.",
	}, labels)
	mStreams = prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Name: "intermission_counting_streams", Help: "Streams that count as playing under the policy.",
	}, labels)
)

func init() {
	metrics.Registry.MustRegister(mHeld, mSignal, mPhase, mPending, mPendingSince, mTracearrUp, mLastPoll, mStreams)
}

func b2f(b bool) float64 {
	if b {
		return 1
	}
	return 0
}

func recordMetrics(g *gatev1.PlaybackGate) {
	l := prometheus.Labels{"namespace": g.Namespace, "name": g.Name}
	st := g.Status
	mHeld.With(l).Set(b2f(st.Held))
	for _, s := range []gatev1.Signal{gatev1.SignalActive, gatev1.SignalIdle, gatev1.SignalUnknown} {
		mSignal.With(prometheus.Labels{"namespace": g.Namespace, "name": g.Name, "signal": string(s)}).Set(b2f(st.Signal == s))
	}
	for _, p := range []gatev1.Phase{gatev1.PhaseOpen, gatev1.PhaseHeld, gatev1.PhaseReleasing, gatev1.PhaseManualSuspend} {
		mPhase.With(prometheus.Labels{"namespace": g.Namespace, "name": g.Name, "phase": string(p)}).Set(b2f(st.Phase == p))
	}
	mPending.With(l).Set(float64(len(st.Pending)))
	if st.PendingSince != nil {
		mPendingSince.With(l).Set(float64(st.PendingSince.Unix()))
	} else {
		mPendingSince.With(l).Set(0)
	}
	mTracearrUp.With(l).Set(b2f(st.Tracearr.Healthy))
	if st.Tracearr.LastPoll != nil {
		mLastPoll.With(l).Set(float64(st.Tracearr.LastPoll.Unix()))
	}
	mStreams.With(l).Set(float64(st.Tracearr.CountingStreams))
}

func forgetMetrics(g *gatev1.PlaybackGate) {
	l := prometheus.Labels{"namespace": g.Namespace, "name": g.Name}
	for _, v := range []*prometheus.GaugeVec{mHeld, mSignal, mPhase, mPending, mPendingSince, mTracearrUp, mLastPoll, mStreams} {
		v.DeletePartialMatch(l)
	}
}
