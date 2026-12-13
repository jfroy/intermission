// Package v1alpha1 contains the gate.kantai.xyz/v1alpha1 API.
// +kubebuilder:object:generate=true
// +groupName=gate.kantai.xyz
package v1alpha1

import (
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
)

var (
	// GroupVersion is the group and version of this API.
	GroupVersion = schema.GroupVersion{Group: "gate.kantai.xyz", Version: "v1alpha1"}

	schemeBuilder = runtime.NewSchemeBuilder(func(s *runtime.Scheme) error {
		s.AddKnownTypes(GroupVersion, &PlaybackGate{}, &PlaybackGateList{})
		metav1.AddToGroupVersion(s, GroupVersion)
		return nil
	})

	// AddToScheme adds this API's types to a scheme.
	AddToScheme = schemeBuilder.AddToScheme
)
