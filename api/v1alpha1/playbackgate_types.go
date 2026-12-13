package v1alpha1

import (
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// Signal is what Tracearr says about playback on one media server.
// +kubebuilder:validation:Enum=Active;Idle;Unknown
type Signal string

const (
	// SignalActive means Tracearr is healthy and lists at least one stream that counts.
	SignalActive Signal = "Active"
	// SignalIdle means Tracearr is healthy, its link to the server is up, and no stream counts.
	SignalIdle Signal = "Idle"
	// SignalUnknown means anything else: Tracearr down, slow, erroring, or its link to the server down.
	SignalUnknown Signal = "Unknown"
)

// Phase is what the gate is doing to the HelmRelease.
// +kubebuilder:validation:Enum=Open;Held;Releasing;ManualSuspend
type Phase string

const (
	// PhaseOpen means the gate does not hold the HelmRelease.
	PhaseOpen Phase = "Open"
	// PhaseHeld means the gate suspended the HelmRelease.
	PhaseHeld Phase = "Held"
	// PhaseReleasing means the gate released the hold and waits for the rollout to finish.
	PhaseReleasing Phase = "Releasing"
	// PhaseManualSuspend means someone else suspended the HelmRelease; the gate leaves it alone.
	PhaseManualSuspend Phase = "ManualSuspend"
)

// UnknownSignalAction says what the gate does when the signal is Unknown.
// +kubebuilder:validation:Enum=hold;release
type UnknownSignalAction string

const (
	UnknownSignalHold    UnknownSignalAction = "hold"
	UnknownSignalRelease UnknownSignalAction = "release"
)

// Pending reasons.
const (
	PendingValues = "values"
	PendingChart  = "chart"
	PendingConfig = "config"
)

// ObjectRef names a namespaced object.
type ObjectRef struct {
	// +kubebuilder:validation:MinLength=1
	Name string `json:"name"`
	// +kubebuilder:validation:MinLength=1
	Namespace string `json:"namespace"`
}

// SecretKeyRef names a key in a Secret in the PlaybackGate's namespace.
type SecretKeyRef struct {
	// +kubebuilder:validation:MinLength=1
	Name string `json:"name"`
	// +kubebuilder:validation:MinLength=1
	Key string `json:"key"`
}

// TracearrSpec says how to reach Tracearr and which media server to watch.
type TracearrSpec struct {
	// URL of Tracearr, e.g. the in-cluster Service http://tracearr.default.svc:3000.
	// +kubebuilder:validation:Pattern=`^https?://`
	URL string `json:"url"`
	// ServerID is the Tracearr server id (a UUID) of the media server to watch,
	// as GET /api/v2/public/servers lists it.
	// +kubebuilder:validation:Pattern=`^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$`
	ServerID string `json:"serverId"`
	// TokenSecretRef holds a Tracearr public API token (trr_pub_...).
	TokenSecretRef SecretKeyRef `json:"tokenSecretRef"`
	// Timeout for each call to Tracearr. A slower answer reads as Unknown.
	// +kubebuilder:default="10s"
	// +optional
	Timeout *metav1.Duration `json:"timeout,omitempty"`
}

// ConfigRestartSpec controls the gate-owned restarts on Secret and ConfigMap changes.
//
// The gate hashes every Secret and ConfigMap the workload's pod template references
// (volumes, projected volumes, envFrom, env valueFrom), plus the extra names below,
// and restarts the pod only while playback is idle.
type ConfigRestartSpec struct {
	// +kubebuilder:default=true
	// +optional
	Enabled *bool `json:"enabled,omitempty"`
	// +optional
	ExtraSecrets []string `json:"extraSecrets,omitempty"`
	// +optional
	ExtraConfigMaps []string `json:"extraConfigMaps,omitempty"`
	// +optional
	ExcludeSecrets []string `json:"excludeSecrets,omitempty"`
	// +optional
	ExcludeConfigMaps []string `json:"excludeConfigMaps,omitempty"`
}

// ForceWindow is the daily window in which a hold past maxHold is released.
type ForceWindow struct {
	// +kubebuilder:validation:Pattern=`^([01][0-9]|2[0-3]):[0-5][0-9]$`
	// +kubebuilder:default="03:00"
	Start string `json:"start"`
	// +kubebuilder:validation:Pattern=`^([01][0-9]|2[0-3]):[0-5][0-9]$`
	// +kubebuilder:default="06:00"
	End string `json:"end"`
	// +kubebuilder:default="America/Los_Angeles"
	TimeZone string `json:"timeZone"`
}

// PolicySpec holds the gate's knobs.
type PolicySpec struct {
	// CountPaused makes a paused stream count as playing.
	// +kubebuilder:default=true
	// +optional
	CountPaused *bool `json:"countPaused,omitempty"`
	// PausedStaleAfter is how long a stream may stay paused and still count.
	// +kubebuilder:default="30m"
	// +optional
	PausedStaleAfter *metav1.Duration `json:"pausedStaleAfter,omitempty"`
	// QuietPeriod is how long the signal must stay Idle before the gate releases.
	// +kubebuilder:default="10m"
	// +optional
	QuietPeriod *metav1.Duration `json:"quietPeriod,omitempty"`
	// PollInterval is how often the gate polls Tracearr.
	// +kubebuilder:default="30s"
	// +optional
	PollInterval *metav1.Duration `json:"pollInterval,omitempty"`
	// MaxHold is the longest a change may wait, from the first pending change.
	// Past it, the gate releases in the next force window, even during playback.
	// +kubebuilder:default="24h"
	// +optional
	MaxHold *metav1.Duration `json:"maxHold,omitempty"`
	// +optional
	ForceWindow *ForceWindow `json:"forceWindow,omitempty"`
	// UnknownSignal says whether an Unknown signal holds (fail closed) or releases (fail open).
	// +kubebuilder:default=hold
	// +optional
	UnknownSignal UnknownSignalAction `json:"unknownSignal,omitempty"`
	// OpenWhenWorkloadUnready releases the hold once the workload has not been
	// available for this long: nobody can be watching a pod that is down.
	// +kubebuilder:default="2m"
	// +optional
	OpenWhenWorkloadUnready *metav1.Duration `json:"openWhenWorkloadUnready,omitempty"`
	// RolloutTimeout is how long the gate waits for a released rollout before it may hold again.
	// +kubebuilder:default="30m"
	// +optional
	RolloutTimeout *metav1.Duration `json:"rolloutTimeout,omitempty"`
}

// PlaybackGateSpec defines one gated app.
type PlaybackGateSpec struct {
	// HelmRelease to suspend while playback is active.
	HelmRelease ObjectRef `json:"helmRelease"`
	// Workload is the app's Deployment.
	Workload ObjectRef    `json:"workload"`
	Tracearr TracearrSpec `json:"tracearr"`
	// +optional
	ConfigRestart ConfigRestartSpec `json:"configRestart,omitempty"`
	// +optional
	Policy PolicySpec `json:"policy,omitempty"`
	// BypassUntil opens the gate until this time. The annotation
	// gate.kantai.xyz/bypass-until (RFC 3339) does the same.
	// +optional
	BypassUntil *metav1.Time `json:"bypassUntil,omitempty"`
}

// TracearrStatus is the last poll's result.
type TracearrStatus struct {
	// +optional
	Healthy bool `json:"healthy"`
	// ServerStatus is Tracearr's view of the media server: up, down or unknown.
	// +optional
	ServerStatus string `json:"serverStatus,omitempty"`
	// +optional
	Streams int `json:"streams"`
	// CountingStreams is the number of streams that count as playing under the policy.
	// +optional
	CountingStreams int `json:"countingStreams"`
	// +optional
	LastPoll *metav1.Time `json:"lastPoll,omitempty"`
	// +optional
	Error string `json:"error,omitempty"`
}

// PausedStream records when the gate first saw a stream paused.
type PausedStream struct {
	ID    string      `json:"id"`
	Since metav1.Time `json:"since"`
}

// HoldBaseline is the HelmRelease as the gate found it when it took the hold.
type HoldBaseline struct {
	// SpecHash is a hash of the HelmRelease spec without spec.suspend.
	SpecHash string `json:"specHash"`
	// InSync is whether helm-controller had reconciled the HelmRelease's generation.
	InSync bool `json:"inSync"`
}

// PlaybackGateStatus is the gate's observed state.
type PlaybackGateStatus struct {
	// +optional
	ObservedGeneration int64 `json:"observedGeneration,omitempty"`
	// +optional
	Signal Signal `json:"signal,omitempty"`
	// +optional
	Phase Phase `json:"phase,omitempty"`
	// Held mirrors the held key of the gate's ConfigMap.
	// +optional
	Held bool `json:"held"`
	// +optional
	Reason string `json:"reason,omitempty"`
	// +optional
	Pending []string `json:"pending,omitempty"`
	// +optional
	PendingSince *metav1.Time `json:"pendingSince,omitempty"`
	// +optional
	HeldSince *metav1.Time `json:"heldSince,omitempty"`
	// +optional
	IdleSince *metav1.Time `json:"idleSince,omitempty"`
	// +optional
	ReleaseStartedAt *metav1.Time `json:"releaseStartedAt,omitempty"`
	// ReleaseTemplateHash is a hash of the Deployment's pod template when the
	// release started; a different template afterwards means the pod was replaced.
	// +optional
	ReleaseTemplateHash string `json:"releaseTemplateHash,omitempty"`
	// +optional
	Baseline *HoldBaseline `json:"baseline,omitempty"`
	// +optional
	Tracearr TracearrStatus `json:"tracearr,omitempty"`
	// +optional
	PausedStreams []PausedStream `json:"pausedStreams,omitempty"`
	// +optional
	// +listType=map
	// +listMapKey=type
	Conditions []metav1.Condition `json:"conditions,omitempty"`
}

// PlaybackGate holds a HelmRelease while Tracearr shows playback on its media server.
// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:resource:shortName=pbg
// +kubebuilder:printcolumn:name="Signal",type=string,JSONPath=`.status.signal`
// +kubebuilder:printcolumn:name="Phase",type=string,JSONPath=`.status.phase`
// +kubebuilder:printcolumn:name="Pending",type=string,JSONPath=`.status.pending`
// +kubebuilder:printcolumn:name="Reason",type=string,JSONPath=`.status.reason`,priority=1
// +kubebuilder:printcolumn:name="Age",type=date,JSONPath=`.metadata.creationTimestamp`
type PlaybackGate struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`

	Spec   PlaybackGateSpec   `json:"spec,omitempty"`
	Status PlaybackGateStatus `json:"status,omitempty"`
}

// PlaybackGateList is a list of PlaybackGates.
// +kubebuilder:object:root=true
type PlaybackGateList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []PlaybackGate `json:"items"`
}
