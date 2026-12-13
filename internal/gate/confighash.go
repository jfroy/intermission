package gate

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"sort"

	corev1 "k8s.io/api/core/v1"
)

// ConfigRefs is the set of Secrets and ConfigMaps a pod template uses.
type ConfigRefs struct {
	Secrets    []string
	ConfigMaps []string
}

// FindConfigRefs lists the Secrets and ConfigMaps a pod spec references
// through volumes, projected volumes, envFrom and env valueFrom, in all
// containers, init containers and ephemeral containers. It covers what
// Reloader's auto mode watches. Image pull secrets are left out: they do not
// change what the running pod sees.
func FindConfigRefs(spec *corev1.PodSpec, extraSecrets, extraConfigMaps, excludeSecrets, excludeConfigMaps []string) ConfigRefs {
	secrets := map[string]bool{}
	cms := map[string]bool{}

	for _, v := range spec.Volumes {
		switch {
		case v.Secret != nil:
			secrets[v.Secret.SecretName] = true
		case v.ConfigMap != nil:
			cms[v.ConfigMap.Name] = true
		case v.Projected != nil:
			for _, src := range v.Projected.Sources {
				if src.Secret != nil {
					secrets[src.Secret.Name] = true
				}
				if src.ConfigMap != nil {
					cms[src.ConfigMap.Name] = true
				}
			}
		}
	}

	scan := func(envFrom []corev1.EnvFromSource, env []corev1.EnvVar) {
		for _, ef := range envFrom {
			if ef.SecretRef != nil {
				secrets[ef.SecretRef.Name] = true
			}
			if ef.ConfigMapRef != nil {
				cms[ef.ConfigMapRef.Name] = true
			}
		}
		for _, e := range env {
			if e.ValueFrom == nil {
				continue
			}
			if e.ValueFrom.SecretKeyRef != nil {
				secrets[e.ValueFrom.SecretKeyRef.Name] = true
			}
			if e.ValueFrom.ConfigMapKeyRef != nil {
				cms[e.ValueFrom.ConfigMapKeyRef.Name] = true
			}
		}
	}
	for _, c := range spec.InitContainers {
		scan(c.EnvFrom, c.Env)
	}
	for _, c := range spec.Containers {
		scan(c.EnvFrom, c.Env)
	}
	for _, c := range spec.EphemeralContainers {
		scan(c.EnvFrom, c.Env)
	}

	for _, n := range extraSecrets {
		secrets[n] = true
	}
	for _, n := range extraConfigMaps {
		cms[n] = true
	}
	for _, n := range excludeSecrets {
		delete(secrets, n)
	}
	for _, n := range excludeConfigMaps {
		delete(cms, n)
	}
	delete(secrets, "")
	delete(cms, "")
	return ConfigRefs{Secrets: sortedKeys(secrets), ConfigMaps: sortedKeys(cms)}
}

func sortedKeys(m map[string]bool) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}

// ConfigObject is the content of one referenced Secret or ConfigMap.
// Missing is true when the object does not exist (an optional reference).
type ConfigObject struct {
	Kind       string            `json:"kind"`
	Name       string            `json:"name"`
	Missing    bool              `json:"missing,omitempty"`
	Data       map[string][]byte `json:"data,omitempty"`
	StringData map[string]string `json:"stringData,omitempty"`
}

// HashConfig hashes the data of the referenced objects. It hashes content, not
// resourceVersion, so a metadata-only update (labels, ESO annotations) does not
// restart the pod. encoding/json sorts map keys, so the hash is stable.
func HashConfig(objs []ConfigObject) string {
	sorted := append([]ConfigObject(nil), objs...)
	sort.Slice(sorted, func(i, j int) bool {
		if sorted[i].Kind != sorted[j].Kind {
			return sorted[i].Kind < sorted[j].Kind
		}
		return sorted[i].Name < sorted[j].Name
	})
	b, _ := json.Marshal(sorted)
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:])
}

// HashSpecWithoutSuspend hashes a HelmRelease spec with spec.suspend removed,
// so the gate's own suspend toggles do not read as pending changes.
func HashSpecWithoutSuspend(spec map[string]any) string {
	cp := make(map[string]any, len(spec))
	for k, v := range spec {
		if k != "suspend" {
			cp[k] = v
		}
	}
	b, _ := json.Marshal(cp)
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:])
}
