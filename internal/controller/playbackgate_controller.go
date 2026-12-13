// Package controller reconciles PlaybackGates.
package controller

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"slices"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/events"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	"sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/predicate"

	gatev1 "github.com/jfroy/intermission/api/v1alpha1"
	"github.com/jfroy/intermission/internal/gate"
	"github.com/jfroy/intermission/internal/tracearr"
)

const (
	// FieldManager owns every field the gate writes.
	FieldManager = "intermission"
	// Finalizer unsuspends the HelmRelease when a PlaybackGate is deleted.
	Finalizer = "gate.kantai.xyz/finalizer"
	// AnnotationConfigHash holds the applied config hash: on the Deployment's
	// metadata (bookkeeping, never restarts) and on its pod template (the restart).
	AnnotationConfigHash = "gate.kantai.xyz/config-hash"
	// AnnotationBypassUntil opens the gate until an RFC 3339 time.
	AnnotationBypassUntil = "gate.kantai.xyz/bypass-until"
	// ConfigMapPrefix names the backstop's param ConfigMap: intermission-<gate name>.
	ConfigMapPrefix = "intermission-"
)

// Reconciler reconciles a PlaybackGate.
type Reconciler struct {
	client.Client
	// APIReader reads Secrets, ConfigMaps, Deployments and Flux objects without a cache,
	// so the gate needs only get access to them.
	APIReader client.Reader
	Recorder  events.EventRecorder
	HTTP      *http.Client
	Now       func() time.Time
}

// SetupWithManager registers the reconciler. It only watches PlaybackGates;
// everything else is polled on the gate's own interval.
func (r *Reconciler) SetupWithManager(mgr ctrl.Manager) error {
	if r.Now == nil {
		r.Now = time.Now
	}
	return ctrl.NewControllerManagedBy(mgr).
		For(&gatev1.PlaybackGate{}, builder.WithPredicates(predicate.Or(
			predicate.GenerationChangedPredicate{}, predicate.AnnotationChangedPredicate{}))).
		Named("playbackgate").
		Complete(r)
}

// Reconcile runs one round: poll, decide, act, record.
func (r *Reconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	logger := log.FromContext(ctx)
	now := r.Now().UTC()

	var g gatev1.PlaybackGate
	if err := r.Get(ctx, req.NamespacedName, &g); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	if !g.DeletionTimestamp.IsZero() {
		return ctrl.Result{}, r.finalize(ctx, &g)
	}
	if controllerutil.AddFinalizer(&g, Finalizer) {
		if err := r.Update(ctx, &g); err != nil {
			return ctrl.Result{}, err
		}
	}

	orig := g.DeepCopy()
	defer func() { recordMetrics(&g) }()

	pol, err := resolvePolicy(&g.Spec)
	if err != nil {
		setCondition(&g, metav1.ConditionFalse, "InvalidSpec", err.Error())
		return ctrl.Result{RequeueAfter: 5 * time.Minute}, r.patchStatus(ctx, orig, &g)
	}

	hr := &unstructured.Unstructured{}
	hr.SetGroupVersionKind(helmReleaseGVK)
	if err := r.APIReader.Get(ctx, key(g.Spec.HelmRelease), hr); err != nil {
		setCondition(&g, metav1.ConditionFalse, "HelmReleaseUnavailable", err.Error())
		return ctrl.Result{RequeueAfter: pol.PollInterval}, errors.Join(err, r.patchStatus(ctx, orig, &g))
	}
	var deploy appsv1.Deployment
	if err := r.APIReader.Get(ctx, key(g.Spec.Workload), &deploy); err != nil {
		setCondition(&g, metav1.ConditionFalse, "WorkloadUnavailable", err.Error())
		return ctrl.Result{RequeueAfter: pol.PollInterval}, errors.Join(err, r.patchStatus(ctx, orig, &g))
	}

	// Signal.
	poll := r.poll(ctx, &g, pol)
	sig := gate.Evaluate(now, poll, g.Status.PausedStreams, pol.SignalPolicy)
	g.Status.Signal = sig.Signal
	g.Status.PausedStreams = sig.Paused
	g.Status.Tracearr.Healthy = poll.Err == nil
	g.Status.Tracearr.LastPoll = ptrTime(now)
	g.Status.Tracearr.Streams = len(poll.Streams)
	g.Status.Tracearr.CountingStreams = sig.CountingStreams
	g.Status.Tracearr.ServerStatus = ""
	if poll.Server != nil {
		g.Status.Tracearr.ServerStatus = poll.Server.Status
	}
	g.Status.Tracearr.Error = ""
	if poll.Err != nil {
		g.Status.Tracearr.Error = truncate(poll.Err.Error(), 300)
	}
	idleish := sig.Signal == gatev1.SignalIdle || (sig.Signal == gatev1.SignalUnknown && !pol.UnknownHolds)
	if !idleish {
		g.Status.IdleSince = nil
	} else if g.Status.IdleSince == nil {
		g.Status.IdleSince = ptrTime(now)
	}

	// HelmRelease suspend ownership.
	suspended, ours := suspendState(hr)
	manual := suspended && !ours
	phase := g.Status.Phase
	if phase == "" || (phase == gatev1.PhaseManualSuspend && !manual) {
		phase = gatev1.PhaseOpen
	}
	if suspended && ours && phase == gatev1.PhaseOpen {
		phase = gatev1.PhaseHeld // status lost (e.g. restored object); the hold is ours
	}

	// Config hash.
	cfgEnabled := g.Spec.ConfigRestart.Enabled == nil || *g.Spec.ConfigRestart.Enabled
	cfgHash, err := r.configHash(ctx, &g, &deploy)
	if err != nil {
		setCondition(&g, metav1.ConditionFalse, "ConfigUnavailable", err.Error())
		return ctrl.Result{RequeueAfter: pol.PollInterval}, errors.Join(err, r.patchStatus(ctx, orig, &g))
	}
	appliedHash := deploy.Annotations[AnnotationConfigHash]
	if cfgEnabled && appliedHash == "" {
		// First sight: adopt the running config without a restart.
		if err := r.applyDeployment(ctx, &deploy, cfgHash, false); err != nil {
			return ctrl.Result{}, err
		}
		appliedHash = cfgHash
	}

	// Pending changes.
	var pending []string
	if phase == gatev1.PhaseHeld && g.Status.Baseline != nil {
		if !g.Status.Baseline.InSync || gate.HashSpecWithoutSuspend(hrSpec(hr)) != g.Status.Baseline.SpecHash {
			pending = append(pending, gatev1.PendingValues)
		}
	}
	if phase == gatev1.PhaseHeld || phase == gatev1.PhaseManualSuspend {
		if chartPending, err := r.chartPending(ctx, hr); err != nil {
			logger.Error(err, "reading chart source")
		} else if chartPending {
			pending = append(pending, gatev1.PendingChart)
		}
	}
	if cfgEnabled && cfgHash != appliedHash {
		pending = append(pending, gatev1.PendingConfig)
	}
	g.Status.Pending = pending
	if len(pending) == 0 {
		g.Status.PendingSince = nil
	} else if g.Status.PendingSince == nil {
		g.Status.PendingSince = ptrTime(now)
	}

	// Decide.
	in := gate.Inputs{
		Now:                now,
		Signal:             sig.Signal,
		IdleSince:          timePtr(g.Status.IdleSince),
		Phase:              phase,
		ManualSuspend:      manual,
		BypassUntil:        bypassUntil(&g),
		WorkloadUnreadyFor: unreadyFor(&deploy, now),
		PendingSince:       timePtr(g.Status.PendingSince),
		ReleaseStartedAt:   timePtr(g.Status.ReleaseStartedAt),
	}
	if phase == gatev1.PhaseReleasing {
		in.RolloutDone = hrReady(hr) && deploymentRolledOut(&deploy)
	}
	d := gate.Decide(in, pol)

	// A finished release: if the rollout replaced the pod, the new pod already
	// read the current config, so record it as applied instead of restarting again.
	if phase == gatev1.PhaseReleasing && d.Phase != gatev1.PhaseReleasing {
		if cfgEnabled && templateHash(&deploy) != g.Status.ReleaseTemplateHash && cfgHash != appliedHash {
			if err := r.applyDeployment(ctx, &deploy, cfgHash, false); err != nil {
				return ctrl.Result{}, err
			}
			appliedHash = cfgHash
			g.Status.Pending = slices.DeleteFunc(g.Status.Pending, func(s string) bool { return s == gatev1.PendingConfig })
		}
		g.Status.ReleaseStartedAt = nil
		g.Status.ReleaseTemplateHash = ""
		r.event(&g, corev1.EventTypeNormal, "RolloutFinished", "rollout of %s finished", g.Spec.Workload.Name)
	}

	// Act. The backstop goes first in both directions: armed before the hold,
	// disarmed before the release, so the Helm upgrade is never denied.
	if err := r.applyBackstop(ctx, &g, d.Backstop); err != nil {
		return ctrl.Result{}, err
	}
	g.Status.Held = d.Backstop

	switch {
	case manual:
		// Not our suspend: leave it alone.
	case d.Hold && !(suspended && ours):
		g.Status.Baseline = &gatev1.HoldBaseline{
			SpecHash: gate.HashSpecWithoutSuspend(hrSpec(hr)),
			InSync:   hrInSync(hr),
		}
		if err := r.applySuspend(ctx, hr, true); err != nil {
			return ctrl.Result{}, err
		}
		g.Status.HeldSince = ptrTime(now)
		r.event(&g, corev1.EventTypeNormal, "Held", "suspended HelmRelease %s: %s", g.Spec.HelmRelease.Name, d.Reason)
	case d.Hold && g.Status.Baseline == nil:
		// Our hold, but the baseline was lost: assume a change may be waiting.
		g.Status.Baseline = &gatev1.HoldBaseline{SpecHash: gate.HashSpecWithoutSuspend(hrSpec(hr)), InSync: false}
	case !d.Hold && suspended && ours:
		if err := r.applySuspend(ctx, hr, false); err != nil {
			return ctrl.Result{}, err
		}
		d.Phase = gatev1.PhaseReleasing
		d.Requeue = 5 * time.Second
		g.Status.ReleaseStartedAt = ptrTime(now)
		g.Status.ReleaseTemplateHash = templateHash(&deploy)
		g.Status.Baseline = nil
		g.Status.HeldSince = nil
		g.Status.PendingSince = nil
		g.Status.Pending = slices.DeleteFunc(g.Status.Pending, func(s string) bool { return s != gatev1.PendingConfig })
		r.event(&g, corev1.EventTypeNormal, "Released", "resumed HelmRelease %s: %s", g.Spec.HelmRelease.Name, d.Reason)
	}

	// Gate-owned config restart: only while open and quiet.
	if cfgEnabled && d.MayRestart && d.Phase == gatev1.PhaseOpen && cfgHash != appliedHash {
		if err := r.applyDeployment(ctx, &deploy, cfgHash, true); err != nil {
			return ctrl.Result{}, err
		}
		d.Phase = gatev1.PhaseReleasing
		d.Requeue = 5 * time.Second
		g.Status.ReleaseStartedAt = ptrTime(now)
		g.Status.ReleaseTemplateHash = templateHash(&deploy)
		g.Status.Pending = nil
		g.Status.PendingSince = nil
		r.event(&g, corev1.EventTypeNormal, "ConfigRestart", "restarting %s for a Secret or ConfigMap change", g.Spec.Workload.Name)
	}

	if d.Phase == gatev1.PhaseReleasing && g.Status.ReleaseStartedAt == nil {
		// Leaving a hold someone else already lifted: still watch the rollout.
		g.Status.ReleaseStartedAt = ptrTime(now)
		g.Status.ReleaseTemplateHash = templateHash(&deploy)
		g.Status.Baseline, g.Status.HeldSince = nil, nil
	}
	g.Status.Phase = d.Phase
	g.Status.Reason = d.Reason
	g.Status.ObservedGeneration = g.Generation
	setCondition(&g, metav1.ConditionTrue, d.Reason, fmt.Sprintf("signal %s, phase %s", g.Status.Signal, g.Status.Phase))
	if err := r.patchStatus(ctx, orig, &g); err != nil {
		return ctrl.Result{}, err
	}
	return ctrl.Result{RequeueAfter: d.Requeue}, nil
}

func (r *Reconciler) poll(ctx context.Context, g *gatev1.PlaybackGate, pol gate.Policy) gate.Poll {
	token, err := r.secretValue(ctx, g.Namespace, g.Spec.Tracearr.TokenSecretRef)
	if err != nil {
		return gate.Poll{Err: fmt.Errorf("token: %w", err)}
	}
	timeout := 10 * time.Second
	if g.Spec.Tracearr.Timeout != nil && g.Spec.Tracearr.Timeout.Duration > 0 {
		timeout = g.Spec.Tracearr.Timeout.Duration
	}
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	c := &tracearr.Client{BaseURL: g.Spec.Tracearr.URL, Token: token, HTTP: r.HTTP}
	if err := c.Health(ctx); err != nil {
		return gate.Poll{Err: fmt.Errorf("health: %w", err)}
	}
	servers, err := c.Servers(ctx)
	if err != nil {
		return gate.Poll{Err: err}
	}
	var p gate.Poll
	for i := range servers {
		if servers[i].ID == g.Spec.Tracearr.ServerID {
			p.Server = &servers[i]
		}
	}
	if p.Streams, err = c.Streams(ctx, g.Spec.Tracearr.ServerID); err != nil {
		return gate.Poll{Err: err}
	}
	return p
}

func (r *Reconciler) secretValue(ctx context.Context, ns string, ref gatev1.SecretKeyRef) (string, error) {
	var s corev1.Secret
	if err := r.APIReader.Get(ctx, types.NamespacedName{Namespace: ns, Name: ref.Name}, &s); err != nil {
		return "", err
	}
	v, ok := s.Data[ref.Key]
	if !ok || len(v) == 0 {
		return "", fmt.Errorf("secret %s/%s has no key %q", ns, ref.Name, ref.Key)
	}
	return string(v), nil
}

func (r *Reconciler) configHash(ctx context.Context, g *gatev1.PlaybackGate, deploy *appsv1.Deployment) (string, error) {
	cr := g.Spec.ConfigRestart
	refs := gate.FindConfigRefs(&deploy.Spec.Template.Spec, cr.ExtraSecrets, cr.ExtraConfigMaps, cr.ExcludeSecrets, cr.ExcludeConfigMaps)
	var objs []gate.ConfigObject
	for _, n := range refs.Secrets {
		var s corev1.Secret
		err := r.APIReader.Get(ctx, types.NamespacedName{Namespace: deploy.Namespace, Name: n}, &s)
		switch {
		case apierrors.IsNotFound(err):
			objs = append(objs, gate.ConfigObject{Kind: "Secret", Name: n, Missing: true})
		case err != nil:
			return "", fmt.Errorf("secret %s: %w", n, err)
		default:
			objs = append(objs, gate.ConfigObject{Kind: "Secret", Name: n, Data: s.Data})
		}
	}
	for _, n := range refs.ConfigMaps {
		var cm corev1.ConfigMap
		err := r.APIReader.Get(ctx, types.NamespacedName{Namespace: deploy.Namespace, Name: n}, &cm)
		switch {
		case apierrors.IsNotFound(err):
			objs = append(objs, gate.ConfigObject{Kind: "ConfigMap", Name: n, Missing: true})
		case err != nil:
			return "", fmt.Errorf("configmap %s: %w", n, err)
		default:
			objs = append(objs, gate.ConfigObject{Kind: "ConfigMap", Name: n, Data: cm.BinaryData, StringData: cm.Data})
		}
	}
	return gate.HashConfig(objs), nil
}

func (r *Reconciler) chartPending(ctx context.Context, hr *unstructured.Unstructured) (bool, error) {
	name, ns, ok := hrChartRef(hr)
	if !ok {
		return false, nil
	}
	oci := &unstructured.Unstructured{}
	oci.SetGroupVersionKind(ociRepositoryGVK)
	if err := r.APIReader.Get(ctx, types.NamespacedName{Namespace: ns, Name: name}, oci); err != nil {
		return false, err
	}
	want := ociRevisionDigest(oci)
	return want != "" && want != hrLastAttemptedDigest(hr), nil
}

// applySuspend sets spec.suspend with server-side apply under the gate's field manager.
func (r *Reconciler) applySuspend(ctx context.Context, hr *unstructured.Unstructured, suspend bool) error {
	u := &unstructured.Unstructured{}
	u.SetGroupVersionKind(helmReleaseGVK)
	u.SetName(hr.GetName())
	u.SetNamespace(hr.GetNamespace())
	if err := unstructured.SetNestedField(u.Object, suspend, "spec", "suspend"); err != nil {
		return err
	}
	return r.Apply(ctx, client.ApplyConfigurationFromUnstructured(u), client.FieldOwner(FieldManager), client.ForceOwnership)
}

// relinquishSuspend drops the gate's ownership of spec.suspend. With no other
// owner the field is removed, which Flux reads as not suspended.
func (r *Reconciler) relinquishSuspend(ctx context.Context, ref gatev1.ObjectRef) error {
	u := &unstructured.Unstructured{}
	u.SetGroupVersionKind(helmReleaseGVK)
	u.SetName(ref.Name)
	u.SetNamespace(ref.Namespace)
	return r.Apply(ctx, client.ApplyConfigurationFromUnstructured(u), client.FieldOwner(FieldManager), client.ForceOwnership)
}

// applyDeployment records hash as the applied config hash on the Deployment's
// metadata. With restart, it also writes hash to the pod template, which rolls
// the pod. An apply states every field the manager owns, so a template
// annotation set by an earlier restart is carried forward unchanged; dropping
// it would itself restart the pod.
func (r *Reconciler) applyDeployment(ctx context.Context, deploy *appsv1.Deployment, hash string, restart bool) error {
	u := &unstructured.Unstructured{}
	u.SetAPIVersion("apps/v1")
	u.SetKind("Deployment")
	u.SetName(deploy.Name)
	u.SetNamespace(deploy.Namespace)
	u.SetAnnotations(map[string]string{AnnotationConfigHash: hash})
	tmpl := deploy.Spec.Template.Annotations[AnnotationConfigHash]
	if restart {
		tmpl = hash
	}
	if tmpl != "" {
		if err := unstructured.SetNestedField(u.Object, tmpl, "spec", "template", "metadata", "annotations", AnnotationConfigHash); err != nil {
			return err
		}
	}
	return r.Apply(ctx, client.ApplyConfigurationFromUnstructured(u), client.FieldOwner(FieldManager), client.ForceOwnership)
}

func (r *Reconciler) applyBackstop(ctx context.Context, g *gatev1.PlaybackGate, held bool) error {
	u := &unstructured.Unstructured{}
	u.SetAPIVersion("v1")
	u.SetKind("ConfigMap")
	u.SetName(ConfigMapPrefix + g.Name)
	u.SetNamespace(g.Namespace)
	u.SetLabels(map[string]string{
		"app.kubernetes.io/managed-by": FieldManager,
		"gate.kantai.xyz/gate":         g.Name,
	})
	u.SetOwnerReferences([]metav1.OwnerReference{{
		APIVersion: gatev1.GroupVersion.String(), Kind: "PlaybackGate", Name: g.Name, UID: g.UID,
	}})
	v := "false"
	if held {
		v = "true"
	}
	if err := unstructured.SetNestedStringMap(u.Object, map[string]string{"held": v}, "data"); err != nil {
		return err
	}
	return r.Apply(ctx, client.ApplyConfigurationFromUnstructured(u), client.FieldOwner(FieldManager), client.ForceOwnership)
}

func (r *Reconciler) finalize(ctx context.Context, g *gatev1.PlaybackGate) error {
	if !controllerutil.ContainsFinalizer(g, Finalizer) {
		return nil
	}
	hr := &unstructured.Unstructured{}
	hr.SetGroupVersionKind(helmReleaseGVK)
	err := r.APIReader.Get(ctx, key(g.Spec.HelmRelease), hr)
	switch {
	case apierrors.IsNotFound(err) || meta.IsNoMatchError(err):
	case err != nil:
		return err
	default:
		if _, ours := suspendState(hr); ours {
			if err := r.relinquishSuspend(ctx, g.Spec.HelmRelease); err != nil {
				return err
			}
		}
	}
	cm := &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: ConfigMapPrefix + g.Name, Namespace: g.Namespace}}
	if err := r.Delete(ctx, cm); client.IgnoreNotFound(err) != nil {
		return err
	}
	forgetMetrics(g)
	controllerutil.RemoveFinalizer(g, Finalizer)
	return r.Update(ctx, g)
}

func (r *Reconciler) patchStatus(ctx context.Context, orig, g *gatev1.PlaybackGate) error {
	return r.Status().Patch(ctx, g, client.MergeFrom(orig))
}

func (r *Reconciler) event(g *gatev1.PlaybackGate, typ, reason, msg string, args ...any) {
	if r.Recorder != nil {
		r.Recorder.Eventf(g, nil, typ, reason, reason, msg, args...)
	}
}

func setCondition(g *gatev1.PlaybackGate, status metav1.ConditionStatus, reason, msg string) {
	meta.SetStatusCondition(&g.Status.Conditions, metav1.Condition{
		Type: "Ready", Status: status, Reason: reason, Message: truncate(msg, 1000), ObservedGeneration: g.Generation,
	})
}

// unreadyFor is how long the Deployment has lacked availability.
func unreadyFor(d *appsv1.Deployment, now time.Time) time.Duration {
	for _, c := range d.Status.Conditions {
		if c.Type == appsv1.DeploymentAvailable && c.Status != corev1.ConditionTrue {
			return now.Sub(c.LastTransitionTime.Time)
		}
	}
	return 0
}

// deploymentRolledOut mirrors kubectl rollout status for a Deployment.
func deploymentRolledOut(d *appsv1.Deployment) bool {
	want := int32(1)
	if d.Spec.Replicas != nil {
		want = *d.Spec.Replicas
	}
	s := d.Status
	return s.ObservedGeneration >= d.Generation &&
		s.UpdatedReplicas == want && s.Replicas == want && s.AvailableReplicas == want
}

// templateHash hashes the pod template, minus the gate's own restart annotation.
func templateHash(d *appsv1.Deployment) string {
	t := d.Spec.Template.DeepCopy()
	delete(t.Annotations, AnnotationConfigHash)
	b, _ := json.Marshal(t)
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:])
}

func bypassUntil(g *gatev1.PlaybackGate) *time.Time {
	var best *time.Time
	if g.Spec.BypassUntil != nil {
		t := g.Spec.BypassUntil.Time
		best = &t
	}
	if v, ok := g.Annotations[AnnotationBypassUntil]; ok {
		if t, err := time.Parse(time.RFC3339, v); err == nil && (best == nil || t.After(*best)) {
			best = &t
		}
	}
	return best
}

func resolvePolicy(spec *gatev1.PlaybackGateSpec) (gate.Policy, error) {
	p := spec.Policy
	dur := func(d *metav1.Duration, def time.Duration) time.Duration {
		if d == nil || d.Duration <= 0 {
			return def
		}
		return d.Duration
	}
	fw := gatev1.ForceWindow{Start: "03:00", End: "06:00", TimeZone: "America/Los_Angeles"}
	if p.ForceWindow != nil {
		fw = *p.ForceWindow
	}
	w, err := gate.ParseWindow(fw.Start, fw.End, fw.TimeZone)
	if err != nil {
		return gate.Policy{}, err
	}
	return gate.Policy{
		SignalPolicy: gate.SignalPolicy{
			CountPaused:      p.CountPaused == nil || *p.CountPaused,
			PausedStaleAfter: dur(p.PausedStaleAfter, 30*time.Minute),
		},
		QuietPeriod:             dur(p.QuietPeriod, 10*time.Minute),
		PollInterval:            dur(p.PollInterval, 30*time.Second),
		MaxHold:                 dur(p.MaxHold, 24*time.Hour),
		Window:                  w,
		UnknownHolds:            p.UnknownSignal != gatev1.UnknownSignalRelease,
		OpenWhenWorkloadUnready: dur(p.OpenWhenWorkloadUnready, 2*time.Minute),
		RolloutTimeout:          dur(p.RolloutTimeout, 30*time.Minute),
	}, nil
}

func key(ref gatev1.ObjectRef) types.NamespacedName {
	return types.NamespacedName{Namespace: ref.Namespace, Name: ref.Name}
}

func ptrTime(t time.Time) *metav1.Time { mt := metav1.NewTime(t); return &mt }

func timePtr(t *metav1.Time) *time.Time {
	if t == nil {
		return nil
	}
	v := t.Time
	return &v
}

func truncate(s string, n int) string {
	if len(s) <= n {
		return s
	}
	return s[:n]
}
