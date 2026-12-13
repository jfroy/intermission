package controller

import (
	"encoding/json"
	"strings"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
)

// Flux objects are read as unstructured so the gate does not pin Flux API modules.
var (
	helmReleaseGVK   = schema.GroupVersionKind{Group: "helm.toolkit.fluxcd.io", Version: "v2", Kind: "HelmRelease"}
	ociRepositoryGVK = schema.GroupVersionKind{Group: "source.toolkit.fluxcd.io", Version: "v1", Kind: "OCIRepository"}
)

// suspendState reports whether the HelmRelease is suspended and whether the
// gate's field manager owns spec.suspend.
func suspendState(hr *unstructured.Unstructured) (suspended, ours bool) {
	suspended, _, _ = unstructured.NestedBool(hr.Object, "spec", "suspend")
	for _, mf := range hr.GetManagedFields() {
		if mf.Manager != FieldManager || mf.Operation != metav1.ManagedFieldsOperationApply || mf.FieldsV1 == nil {
			continue
		}
		var fields map[string]any
		if err := json.Unmarshal(mf.FieldsV1.GetRawBytes(), &fields); err != nil {
			continue
		}
		if spec, ok := fields["f:spec"].(map[string]any); ok {
			if _, ok := spec["f:suspend"]; ok {
				ours = true
			}
		}
	}
	return suspended, ours
}

// hrSpec returns the HelmRelease spec map.
func hrSpec(hr *unstructured.Unstructured) map[string]any {
	spec, _, _ := unstructured.NestedMap(hr.Object, "spec")
	return spec
}

// hrInSync reports whether helm-controller reconciled the current generation.
func hrInSync(hr *unstructured.Unstructured) bool {
	og, _, _ := unstructured.NestedInt64(hr.Object, "status", "observedGeneration")
	return og == hr.GetGeneration()
}

// hrReady reports whether the HelmRelease is Ready at its current generation.
func hrReady(hr *unstructured.Unstructured) bool {
	if !hrInSync(hr) {
		return false
	}
	conds, _, _ := unstructured.NestedSlice(hr.Object, "status", "conditions")
	for _, c := range conds {
		m, ok := c.(map[string]any)
		if !ok || m["type"] != "Ready" {
			continue
		}
		return m["status"] == "True"
	}
	return false
}

// hrChartRef returns the OCIRepository a HelmRelease's chartRef points at, if any.
func hrChartRef(hr *unstructured.Unstructured) (name, namespace string, ok bool) {
	ref, found, _ := unstructured.NestedMap(hr.Object, "spec", "chartRef")
	if !found || ref["kind"] != "OCIRepository" {
		return "", "", false
	}
	name, _ = ref["name"].(string)
	namespace, _ = ref["namespace"].(string)
	if namespace == "" {
		namespace = hr.GetNamespace()
	}
	return name, namespace, name != ""
}

// ociRevisionDigest returns the manifest digest from an OCIRepository's
// status.artifact.revision ("5.4.0@sha256:..."). This is the value helm-controller
// records as status.lastAttemptedRevisionDigest. status.artifact.digest is the
// tarball's digest and never matches it.
func ociRevisionDigest(oci *unstructured.Unstructured) string {
	rev, _, _ := unstructured.NestedString(oci.Object, "status", "artifact", "revision")
	if i := strings.LastIndex(rev, "@"); i >= 0 {
		return rev[i+1:]
	}
	return ""
}

// hrLastAttemptedDigest returns status.lastAttemptedRevisionDigest.
func hrLastAttemptedDigest(hr *unstructured.Unstructured) string {
	d, _, _ := unstructured.NestedString(hr.Object, "status", "lastAttemptedRevisionDigest")
	return d
}
