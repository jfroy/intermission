# intermission

Rollouts wait for the intermission. A small Kubernetes controller that holds a
Flux HelmRelease while someone is watching media, and lets it roll out once
playback has been idle for a while.
It exists because a Recreate rollout of a media server (one GPU claim, RWO
volumes, a hostPort) is always an outage, and an outage mid-movie is the worst
time for one.

The playback signal comes only from [Tracearr](https://github.com/connorgallopo/Tracearr),
which already talks to every media server (Plex, Jellyfin, Emby, silo).

## How it works

One `PlaybackGate` (`gate.kantai.xyz/v1alpha1`) per app. Every 30 seconds the gate
polls Tracearr's public API and works out a signal:

| Signal  | When |
| ------- | ---- |
| Active  | Tracearr lists at least one counting stream for the server (playing, or paused less than 30 minutes) |
| Idle    | Tracearr is healthy, reports the server `up`, and lists no counting stream |
| Unknown | anything else: Tracearr down, slow (>10s), erroring, or the server `down`/`unknown`/missing |

Calls: `GET /health`, `GET /api/v2/public/servers` (per-server `up|down|unknown`,
which accounts for Tracearr's live event links) and
`GET /api/v2/public/streams?server_id=…`, with `Authorization: Bearer trr_pub_…`.
Tracearr does not report when a stream paused, so the gate keeps that in status.

While the signal is Active or Unknown the gate **holds**, preemptively:

1. writes `held: "true"` to ConfigMap `intermission-<name>` (arms the admission backstop),
2. server-side applies `spec.suspend: true` on the HelmRelease, field manager `intermission`.

After 10 minutes Idle it **releases**: `held: "false"`, then `spec.suspend: false`.
helm-controller runs one upgrade for everything that queued. The gate then waits
for the HelmRelease to be Ready at its new generation and the Deployment to roll
out, and never re-holds during that window.

While held, `status.pending` says what is waiting:

- `values`: the HelmRelease spec (minus `suspend`) changed since the hold began, or
  helm-controller had not reconciled it yet when the hold began. Generation is not
  used: the gate's own suspend toggle bumps it.
- `chart`: the chart OCIRepository's `status.artifact.revision` digest differs from
  the HelmRelease's `status.lastAttemptedRevisionDigest`.
- `config`: a referenced Secret or ConfigMap changed.

### Config restarts (instead of Reloader)

The gate hashes the data of every Secret and ConfigMap the pod template references
(volumes, projected volumes, `envFrom`, `env.valueFrom`), stores the applied hash in
the Deployment's `metadata.annotations["gate.kantai.xyz/config-hash"]`, and restarts
the pod (by writing the same annotation on the pod template) only when the gate is
open and playback has been quiet for the quiet period. A first sight adopts the running
config without a restart. If a Helm rollout already replaced the pod, the new hash is
recorded without a second restart. Remove `reloader.stakater.com/auto` from gated
Deployments.

### Exits

- **Workload down**: the Deployment unavailable for more than 2 minutes releases the hold.
- **Max hold**: 24 hours after the first pending change, the gate releases in the next
  03:00–06:00 America/Los_Angeles window, even during playback.
- **Bypass**: `spec.bypassUntil` or annotation `gate.kantai.xyz/bypass-until` (RFC 3339).
- **Manual suspend**: a `spec.suspend: true` the gate's field manager does not own is
  left alone (`phase: ManualSuspend`).
- **Delete**: the finalizer drops the gate's ownership of `spec.suspend` and deletes
  the ConfigMap.
- `policy.unknownSignal: release` makes Unknown fail open instead of closed.

### Admission backstop

[`config/admission/validatingadmissionpolicy.yaml`](config/admission/validatingadmissionpolicy.yaml)
denies a Deployment UPDATE that changes `spec.template` while the bound ConfigMap says
`held: "true"`, except from `system:serviceaccount:intermission:intermission`.
Bind it per app with `paramRef.parameterNotFoundAction: Allow`; `failurePolicy: Ignore`.

## Metrics

`intermission_held`, `intermission_signal{signal}`, `intermission_phase{phase}`,
`intermission_pending`, `intermission_pending_since_timestamp_seconds`,
`intermission_tracearr_up`, `intermission_last_poll_timestamp_seconds`,
`intermission_counting_streams`, all labelled `namespace`, `name`.

## Development

```sh
make generate manifests   # deepcopy + config/crd
make test                 # unit tests + envtest suite (real kube-apiserver, incl. the VAP)
make image
```

## Releases

Releases are automatic. Renovate merges minor, patch and digest updates once CI
passes. release-please keeps a release pull request open for everything merged
since the last tag and merges it every Monday; the tag it pushes builds
`ghcr.io/jfroy/intermission` for amd64 and arm64, signed with cosign keyless.
Use conventional commits: `feat` and `fix` (including `fix(deps)` for anything
that ships in the image) cut a release, `chore`, `ci` and `docs` do not. Run the
release-please workflow by hand to release before Monday.
