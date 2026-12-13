package controller

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/rest"
	"k8s.io/utils/ptr"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/envtest"
	"sigs.k8s.io/yaml"

	gatev1 "github.com/jfroy/intermission/api/v1alpha1"
	"github.com/jfroy/intermission/internal/tracearr"
)

var (
	testCfg    *rest.Config
	testClient client.Client
	testScheme = runtime.NewScheme()
)

const (
	gateNS   = "intermission"
	appNS    = "default"
	serverID = "11111111-2222-3333-4444-555555555555"
	gateSA   = "system:serviceaccount:intermission:intermission"
)

func TestMain(m *testing.M) {
	if os.Getenv("KUBEBUILDER_ASSETS") == "" {
		home, _ := os.UserHomeDir()
		matches, _ := filepath.Glob(filepath.Join(home, ".local/share/kubebuilder-envtest/k8s/*"))
		if len(matches) == 0 {
			// No control plane binaries: skip the envtest suite rather than fail.
			os.Exit(0)
		}
		_ = os.Setenv("KUBEBUILDER_ASSETS", matches[len(matches)-1])
	}
	_ = clientgoscheme.AddToScheme(testScheme)
	_ = gatev1.AddToScheme(testScheme)

	env := &envtest.Environment{
		CRDDirectoryPaths:     []string{"../../config/crd", "testdata"},
		ErrorIfCRDPathMissing: true,
	}
	cfg, err := env.Start()
	if err != nil {
		panic(err)
	}
	testCfg = cfg
	testClient, err = client.New(cfg, client.Options{Scheme: testScheme})
	if err != nil {
		panic(err)
	}
	ctx := context.Background()
	for _, ns := range []string{gateNS, "flux-system"} {
		must(testClient.Create(ctx, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: ns}}))
	}
	code := m.Run()
	_ = env.Stop()
	os.Exit(code)
}

func must(err error) {
	if err != nil {
		panic(err)
	}
}

// fakeTracearr serves the three endpoints the gate calls.
type fakeTracearr struct {
	mu      sync.Mutex
	status  string
	streams []tracearr.Stream
	down    bool
}

func (f *fakeTracearr) set(status string, streams ...tracearr.Stream) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.status, f.streams = status, streams
}

func (f *fakeTracearr) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.down {
		http.Error(w, "down", http.StatusServiceUnavailable)
		return
	}
	if r.URL.Path != "/health" && r.Header.Get("Authorization") != "Bearer trr_pub_test" {
		http.Error(w, "unauthorized", http.StatusUnauthorized)
		return
	}
	switch r.URL.Path {
	case "/health":
		_, _ = w.Write([]byte(`{"status":"ok"}`))
	case "/api/v2/public/servers":
		_ = json.NewEncoder(w).Encode(map[string]any{"data": []tracearr.Server{{ID: serverID, Name: "silo", Status: f.status, Type: "silo"}}})
	case "/api/v2/public/streams":
		s := f.streams
		if s == nil {
			s = []tracearr.Stream{}
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"data": s})
	default:
		http.NotFound(w, r)
	}
}

type harness struct {
	t    *testing.T
	ctx  context.Context
	r    *Reconciler
	tr   *fakeTracearr
	now  time.Time
	name string
	// rolledTemplate is the pod template the fake Deployment controller last rolled out.
	rolledTemplate string
}

var runSeq atomic.Int32

// uniq makes names unique across -count reruns against the shared apiserver.
func uniq(name string) string { return fmt.Sprintf("%s-%d", name, runSeq.Add(1)) }

func newHarness(t *testing.T, name string) *harness {
	t.Helper()
	name = uniq(name)
	ctx := context.Background()
	tr := &fakeTracearr{status: "up"}
	srv := httptest.NewServer(tr)
	t.Cleanup(srv.Close)

	h := &harness{t: t, ctx: ctx, tr: tr, name: name,
		now: time.Date(2026, 12, 12, 20, 0, 0, 0, time.UTC)}
	h.r = &Reconciler{Client: testClient, APIReader: testClient, Now: func() time.Time { return h.now }}

	h.create(&corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: name + "-tracearr", Namespace: gateNS},
		Data: map[string][]byte{"token": []byte("trr_pub_test")}})
	h.create(&corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: appNS},
		Data: map[string][]byte{"KEY": []byte("v1")}})

	labels := map[string]string{"app.kubernetes.io/name": name}
	d := &appsv1.Deployment{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: appNS, Labels: labels},
		Spec: appsv1.DeploymentSpec{
			Replicas: ptr.To[int32](1),
			Selector: &metav1.LabelSelector{MatchLabels: labels},
			Strategy: appsv1.DeploymentStrategy{Type: appsv1.RecreateDeploymentStrategyType},
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{Labels: labels},
				Spec: corev1.PodSpec{Containers: []corev1.Container{{
					Name: "app", Image: "example/app:1",
					EnvFrom: []corev1.EnvFromSource{{SecretRef: &corev1.SecretEnvSource{
						LocalObjectReference: corev1.LocalObjectReference{Name: name}}}},
				}}},
			},
		},
	}
	h.create(d)
	h.markRolledOut()

	oci := &unstructured.Unstructured{}
	oci.SetGroupVersionKind(ociRepositoryGVK)
	oci.SetName(name + "-chart")
	oci.SetNamespace("flux-system")
	oci.Object["spec"] = map[string]any{"url": "oci://example/app-template"}
	h.create(oci)
	h.setOCIDigest("sha256:aaa")

	hr := &unstructured.Unstructured{}
	hr.SetGroupVersionKind(helmReleaseGVK)
	hr.SetName(name)
	hr.SetNamespace(appNS)
	hr.Object["spec"] = map[string]any{
		"interval": "1h",
		"chartRef": map[string]any{"kind": "OCIRepository", "name": name + "-chart", "namespace": "flux-system"},
		"values":   map[string]any{"a": int64(1)},
	}
	h.create(hr)
	h.markHRReady("sha256:aaa")

	g := &gatev1.PlaybackGate{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: gateNS},
		Spec: gatev1.PlaybackGateSpec{
			HelmRelease: gatev1.ObjectRef{Name: name, Namespace: appNS},
			Workload:    gatev1.ObjectRef{Name: name, Namespace: appNS},
			Tracearr: gatev1.TracearrSpec{
				URL: srv.URL, ServerID: serverID,
				TokenSecretRef: gatev1.SecretKeyRef{Name: name + "-tracearr", Key: "token"},
			},
		},
	}
	h.create(g)
	return h
}

func (h *harness) create(o client.Object) {
	h.t.Helper()
	if err := testClient.Create(h.ctx, o); err != nil {
		h.t.Fatalf("create %T: %v", o, err)
	}
}

func (h *harness) reconcile() *gatev1.PlaybackGate {
	h.t.Helper()
	if _, err := h.r.Reconcile(h.ctx, ctrl.Request{NamespacedName: types.NamespacedName{Namespace: gateNS, Name: h.name}}); err != nil {
		h.t.Fatalf("reconcile: %v", err)
	}
	// Play the Deployment controller for generation bumps that leave the pod
	// template alone (metadata annotations): it just observes them.
	if d := h.deploy(); d.Status.ObservedGeneration < d.Generation && templateHash(d) == h.rolledTemplate {
		d.Status.ObservedGeneration = d.Generation
		if err := testClient.Status().Update(h.ctx, d); err != nil {
			h.t.Fatal(err)
		}
	}
	return h.gate()
}

func (h *harness) gate() *gatev1.PlaybackGate {
	h.t.Helper()
	var g gatev1.PlaybackGate
	if err := testClient.Get(h.ctx, types.NamespacedName{Namespace: gateNS, Name: h.name}, &g); err != nil {
		h.t.Fatalf("get gate: %v", err)
	}
	return &g
}

func (h *harness) hr() *unstructured.Unstructured {
	h.t.Helper()
	hr := &unstructured.Unstructured{}
	hr.SetGroupVersionKind(helmReleaseGVK)
	if err := testClient.Get(h.ctx, types.NamespacedName{Namespace: appNS, Name: h.name}, hr); err != nil {
		h.t.Fatalf("get hr: %v", err)
	}
	return hr
}

func (h *harness) deploy() *appsv1.Deployment {
	h.t.Helper()
	var d appsv1.Deployment
	if err := testClient.Get(h.ctx, types.NamespacedName{Namespace: appNS, Name: h.name}, &d); err != nil {
		h.t.Fatalf("get deployment: %v", err)
	}
	return &d
}

func (h *harness) held() string {
	h.t.Helper()
	var cm corev1.ConfigMap
	err := testClient.Get(h.ctx, types.NamespacedName{Namespace: gateNS, Name: ConfigMapPrefix + h.name}, &cm)
	if apierrors.IsNotFound(err) {
		return "<missing>"
	}
	if err != nil {
		h.t.Fatal(err)
	}
	return cm.Data["held"]
}

// markRolledOut plays the Deployment controller: status catches up with spec.
func (h *harness) markRolledOut() {
	h.t.Helper()
	d := h.deploy()
	h.rolledTemplate = templateHash(d)
	d.Status = appsv1.DeploymentStatus{
		ObservedGeneration: d.Generation, Replicas: 1, UpdatedReplicas: 1, ReadyReplicas: 1, AvailableReplicas: 1,
		Conditions: []appsv1.DeploymentCondition{{Type: appsv1.DeploymentAvailable, Status: corev1.ConditionTrue,
			LastTransitionTime: metav1.NewTime(h.now.Add(-time.Hour)), LastUpdateTime: metav1.NewTime(h.now)}},
	}
	if err := testClient.Status().Update(h.ctx, d); err != nil {
		h.t.Fatal(err)
	}
}

// markHRReady plays helm-controller: Ready at the current generation.
func (h *harness) markHRReady(digest string) {
	h.t.Helper()
	hr := h.hr()
	hr.Object["status"] = map[string]any{
		"observedGeneration":          hr.GetGeneration(),
		"lastAttemptedRevisionDigest": digest,
		"conditions": []any{map[string]any{
			"type": "Ready", "status": "True", "reason": "UpgradeSucceeded", "message": "ok",
			"lastTransitionTime": h.now.Format(time.RFC3339),
		}},
	}
	if err := testClient.Status().Update(h.ctx, hr); err != nil {
		h.t.Fatal(err)
	}
}

func (h *harness) setOCIDigest(digest string) {
	h.t.Helper()
	oci := &unstructured.Unstructured{}
	oci.SetGroupVersionKind(ociRepositoryGVK)
	if err := testClient.Get(h.ctx, types.NamespacedName{Namespace: "flux-system", Name: h.name + "-chart"}, oci); err != nil {
		h.t.Fatal(err)
	}
	// artifact.digest is the tarball digest and must not be compared.
	oci.Object["status"] = map[string]any{"artifact": map[string]any{
		"revision": "5.4.0@" + digest, "digest": "sha256:tarball",
	}}
	if err := testClient.Status().Update(h.ctx, oci); err != nil {
		h.t.Fatal(err)
	}
}

// mergePatchHR patches the HelmRelease as another field manager (kustomize-controller, flux CLI).
func (h *harness) mergePatchHR(manager string, patch map[string]any) {
	h.t.Helper()
	b, _ := json.Marshal(patch)
	if err := testClient.Patch(h.ctx, h.hr(), client.RawPatch(types.MergePatchType, b), client.FieldOwner(manager)); err != nil {
		h.t.Fatal(err)
	}
}

func (h *harness) advance(d time.Duration) { h.now = h.now.Add(d) }

func (h *harness) expect(g *gatev1.PlaybackGate, phase gatev1.Phase, suspended bool, held string) {
	h.t.Helper()
	s, _, _ := unstructured.NestedBool(h.hr().Object, "spec", "suspend")
	if g.Status.Phase != phase || s != suspended || h.held() != held {
		h.t.Fatalf("phase=%s (reason %s) suspend=%v held=%s; want %s %v %s (status %+v)",
			g.Status.Phase, g.Status.Reason, s, h.held(), phase, suspended, held, g.Status)
	}
}

func playing(id string) tracearr.Stream {
	return tracearr.Stream{ID: id, ServerID: serverID, State: tracearr.StatePlaying}
}

func TestHoldAndRelease(t *testing.T) {
	h := newHarness(t, "silo")

	// Idle from the start: open, config adopted without a restart.
	g := h.reconcile()
	h.expect(g, gatev1.PhaseOpen, false, "false")
	d := h.deploy()
	if d.Annotations[AnnotationConfigHash] == "" || d.Spec.Template.Annotations[AnnotationConfigHash] != "" {
		t.Fatalf("adoption: meta=%q template=%q", d.Annotations[AnnotationConfigHash], d.Spec.Template.Annotations[AnnotationConfigHash])
	}

	// Playback: hold preemptively, backstop first.
	h.tr.set("up", playing("a"))
	h.advance(30 * time.Second)
	g = h.reconcile()
	h.expect(g, gatev1.PhaseHeld, true, "true")
	if _, ours := suspendState(h.hr()); !ours {
		t.Fatal("gate does not own spec.suspend")
	}
	if len(g.Status.Pending) != 0 {
		t.Fatalf("own suspend reads as pending: %v", g.Status.Pending)
	}

	// A Git change and a chart bump land while held.
	h.mergePatchHR("kustomize-controller", map[string]any{"spec": map[string]any{"values": map[string]any{"a": 2}}})
	h.setOCIDigest("sha256:bbb")
	h.advance(30 * time.Second)
	g = h.reconcile()
	h.expect(g, gatev1.PhaseHeld, true, "true")
	if want := []string{gatev1.PendingValues, gatev1.PendingChart}; !sameSet(g.Status.Pending, want) || g.Status.PendingSince == nil {
		t.Fatalf("pending = %v since %v", g.Status.Pending, g.Status.PendingSince)
	}
	if s, _, _ := unstructured.NestedBool(h.hr().Object, "spec", "suspend"); !s {
		t.Fatal("kustomize-controller patch undid the hold")
	}

	// Idle, but not for the quiet period.
	h.tr.set("up")
	h.advance(30 * time.Second)
	h.reconcile()
	h.advance(9 * time.Minute)
	g = h.reconcile()
	h.expect(g, gatev1.PhaseHeld, true, "true")
	if g.Status.Reason != "QuietPeriod" {
		t.Fatalf("reason %s", g.Status.Reason)
	}

	// Quiet period over: disarm, then resume.
	h.advance(61 * time.Second)
	g = h.reconcile()
	h.expect(g, gatev1.PhaseReleasing, false, "false")

	// Playback starts mid-rollout: no re-hold.
	h.tr.set("up", playing("b"))
	h.advance(5 * time.Second)
	g = h.reconcile()
	h.expect(g, gatev1.PhaseReleasing, false, "false")

	// helm-controller upgrades: template changes, HR Ready at new generation.
	dep := h.deploy()
	dep.Spec.Template.Labels["rev"] = "2"
	must(testClient.Update(h.ctx, dep))
	h.markHRReady("sha256:bbb")
	h.advance(5 * time.Second)
	g = h.reconcile()
	h.expect(g, gatev1.PhaseReleasing, false, "false") // Deployment not rolled out yet
	h.markRolledOut()
	h.advance(5 * time.Second)
	g = h.reconcile()
	// Rollout done and someone is watching: hold again.
	h.expect(g, gatev1.PhaseHeld, true, "true")
	if len(g.Status.Pending) != 0 {
		t.Fatalf("pending after release = %v", g.Status.Pending)
	}
}

func TestConfigRestartWaitsForIdle(t *testing.T) {
	h := newHarness(t, "plex")
	h.reconcile() // adopt

	h.tr.set("up", playing("a"))
	h.advance(30 * time.Second)
	h.reconcile()

	// A Secret rotates during playback: no restart, config pending.
	var s corev1.Secret
	must(testClient.Get(h.ctx, types.NamespacedName{Namespace: appNS, Name: h.name}, &s))
	s.Data["KEY"] = []byte("v2")
	must(testClient.Update(h.ctx, &s))
	h.advance(30 * time.Second)
	g := h.reconcile()
	h.expect(g, gatev1.PhaseHeld, true, "true")
	if !sameSet(g.Status.Pending, []string{gatev1.PendingConfig}) {
		t.Fatalf("pending = %v", g.Status.Pending)
	}
	if h.deploy().Spec.Template.Annotations[AnnotationConfigHash] != "" {
		t.Fatal("restarted during playback")
	}
	oldHash := h.deploy().Annotations[AnnotationConfigHash]

	// Idle past the quiet period: release (nothing else pending), then restart once.
	h.tr.set("up")
	h.advance(30 * time.Second)
	h.reconcile()
	h.advance(11 * time.Minute)
	g = h.reconcile()
	h.expect(g, gatev1.PhaseReleasing, false, "false")
	h.markHRReady("sha256:aaa") // the unsuspend bumped the generation; no upgrade needed
	h.advance(5 * time.Second)
	g = h.reconcile()
	d := h.deploy()
	newHash := d.Annotations[AnnotationConfigHash]
	if newHash == oldHash || d.Spec.Template.Annotations[AnnotationConfigHash] != newHash || g.Status.Phase != gatev1.PhaseReleasing {
		t.Fatalf("restart: phase=%s meta=%s template=%s old=%s", g.Status.Phase, newHash, d.Spec.Template.Annotations[AnnotationConfigHash], oldHash)
	}
	h.markRolledOut()
	h.advance(5 * time.Second)
	g = h.reconcile()
	h.expect(g, gatev1.PhaseOpen, false, "false")
	if len(g.Status.Pending) != 0 {
		t.Fatalf("pending = %v", g.Status.Pending)
	}

	// A later adopt-style apply must keep the template annotation (no second restart).
	gen := h.deploy().Generation
	h.advance(time.Minute)
	h.reconcile()
	if h.deploy().Generation != gen {
		t.Fatal("deployment template changed without a config change")
	}
}

func TestManualSuspendAndFinalizer(t *testing.T) {
	h := newHarness(t, "manual")
	h.reconcile()

	// flux suspend while idle: the gate leaves it alone.
	h.mergePatchHR("flux", map[string]any{"spec": map[string]any{"suspend": true}})
	h.tr.set("up", playing("a"))
	h.advance(30 * time.Second)
	g := h.reconcile()
	h.expect(g, gatev1.PhaseManualSuspend, true, "true")
	if _, ours := suspendState(h.hr()); ours {
		t.Fatal("gate took over a manual suspend")
	}

	// flux resume during playback: the gate holds.
	h.mergePatchHR("flux", map[string]any{"spec": map[string]any{"suspend": false}})
	h.advance(30 * time.Second)
	g = h.reconcile()
	h.expect(g, gatev1.PhaseHeld, true, "true")

	// Delete the gate: the finalizer drops the hold and the backstop.
	must(testClient.Delete(h.ctx, h.gate()))
	if _, err := h.r.Reconcile(h.ctx, ctrl.Request{NamespacedName: types.NamespacedName{Namespace: gateNS, Name: h.name}}); err != nil {
		t.Fatal(err)
	}
	if _, found, _ := unstructured.NestedBool(h.hr().Object, "spec", "suspend"); found {
		t.Fatal("finalizer left spec.suspend set")
	}
	if h.held() != "<missing>" {
		t.Fatal("finalizer left the backstop ConfigMap")
	}
	err := testClient.Get(h.ctx, types.NamespacedName{Namespace: gateNS, Name: h.name}, &gatev1.PlaybackGate{})
	if !apierrors.IsNotFound(err) {
		t.Fatalf("gate not deleted: %v", err)
	}
}

func TestTracearrDownHoldsAndUnreadyOpens(t *testing.T) {
	h := newHarness(t, "down")
	h.reconcile()

	h.tr.mu.Lock()
	h.tr.down = true
	h.tr.mu.Unlock()
	h.advance(30 * time.Second)
	g := h.reconcile()
	h.expect(g, gatev1.PhaseHeld, true, "true")
	if g.Status.Signal != gatev1.SignalUnknown || g.Status.Tracearr.Healthy {
		t.Fatalf("signal %s healthy %v", g.Status.Signal, g.Status.Tracearr.Healthy)
	}

	// The workload goes unavailable for more than 2 minutes: fail open.
	d := h.deploy()
	d.Status.AvailableReplicas, d.Status.ReadyReplicas = 0, 0
	d.Status.Conditions = []appsv1.DeploymentCondition{{Type: appsv1.DeploymentAvailable, Status: corev1.ConditionFalse,
		LastTransitionTime: metav1.NewTime(h.now), LastUpdateTime: metav1.NewTime(h.now)}}
	must(testClient.Status().Update(h.ctx, d))
	h.advance(time.Minute)
	h.expect(h.reconcile(), gatev1.PhaseHeld, true, "true")
	h.advance(90 * time.Second)
	h.expect(h.reconcile(), gatev1.PhaseReleasing, false, "false")
}

func TestAdmissionBackstop(t *testing.T) {
	ctx := context.Background()
	name := uniq("vap")
	b, err := os.ReadFile("../../config/admission/validatingadmissionpolicy.yaml")
	must(err)
	vap := &unstructured.Unstructured{}
	must(yaml.Unmarshal(b, &vap.Object))
	if err := testClient.Create(ctx, vap); !apierrors.IsAlreadyExists(err) {
		must(err)
	}
	binding := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "admissionregistration.k8s.io/v1",
		"kind":       "ValidatingAdmissionPolicyBinding",
		"metadata":   map[string]any{"name": "intermission-" + name},
		"spec": map[string]any{
			"policyName":        "intermission",
			"validationActions": []any{"Deny"},
			"paramRef": map[string]any{
				"name": ConfigMapPrefix + name, "namespace": gateNS, "parameterNotFoundAction": "Allow",
			},
			"matchResources": map[string]any{
				"namespaceSelector": map[string]any{"matchLabels": map[string]any{"kubernetes.io/metadata.name": appNS}},
				"objectSelector":    map[string]any{"matchLabels": map[string]any{"app.kubernetes.io/name": name}},
			},
		},
	}}
	must(testClient.Create(ctx, binding))
	must(client.IgnoreAlreadyExists(testClient.Create(ctx, &rbacv1.ClusterRoleBinding{
		ObjectMeta: metav1.ObjectMeta{Name: "gate-sa-admin"},
		RoleRef:    rbacv1.RoleRef{APIGroup: rbacv1.GroupName, Kind: "ClusterRole", Name: "cluster-admin"},
		Subjects:   []rbacv1.Subject{{Kind: rbacv1.UserKind, APIGroup: rbacv1.GroupName, Name: gateSA}},
	})))

	labels := map[string]string{"app.kubernetes.io/name": name}
	dep := &appsv1.Deployment{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: appNS, Labels: labels},
		Spec: appsv1.DeploymentSpec{
			Selector: &metav1.LabelSelector{MatchLabels: labels},
			Template: corev1.PodTemplateSpec{ObjectMeta: metav1.ObjectMeta{Labels: labels},
				Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "app", Image: "example/app:1"}}}},
		},
	}
	must(testClient.Create(ctx, dep))

	restart := func(c client.Client, v string) error {
		var d appsv1.Deployment
		if err := c.Get(ctx, client.ObjectKeyFromObject(dep), &d); err != nil {
			return err
		}
		if d.Spec.Template.Annotations == nil {
			d.Spec.Template.Annotations = map[string]string{}
		}
		d.Spec.Template.Annotations["kubectl.kubernetes.io/restartedAt"] = v
		return c.Update(ctx, &d)
	}

	// No ConfigMap yet: parameterNotFoundAction Allow.
	must(restart(testClient, "1"))

	cm := &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: ConfigMapPrefix + name, Namespace: gateNS},
		Data: map[string]string{"held": "true"}}
	must(testClient.Create(ctx, cm))

	// The policy and its params take a moment to reach the admission plugin.
	deadline := time.Now().Add(15 * time.Second)
	for {
		err := restart(testClient, time.Now().String())
		if apierrors.IsForbidden(err) || apierrors.IsInvalid(err) {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("restart while held was not denied (last err %v)", err)
		}
		time.Sleep(200 * time.Millisecond)
	}

	// Metadata-only changes pass while held.
	var d appsv1.Deployment
	must(testClient.Get(ctx, client.ObjectKeyFromObject(dep), &d))
	d.Annotations = map[string]string{"note": "x"}
	if err := testClient.Update(ctx, &d); err != nil {
		t.Fatalf("metadata change denied: %v", err)
	}

	// The gate's ServiceAccount may restart while held.
	saCfg := rest.CopyConfig(testCfg)
	saCfg.Impersonate = rest.ImpersonationConfig{UserName: gateSA}
	saClient, err := client.New(saCfg, client.Options{Scheme: testScheme})
	must(err)
	if err := restart(saClient, "gate"); err != nil {
		t.Fatalf("gate restart denied: %v", err)
	}

	// Released: anyone may restart.
	cm.Data["held"] = "false"
	must(testClient.Update(ctx, cm))
	deadline = time.Now().Add(15 * time.Second)
	for {
		err := restart(testClient, time.Now().String())
		if err == nil {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("restart after release denied: %v", err)
		}
		time.Sleep(200 * time.Millisecond)
	}
}

func sameSet(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	m := map[string]bool{}
	for _, s := range a {
		m[s] = true
	}
	for _, s := range b {
		if !m[s] {
			return false
		}
	}
	return true
}
