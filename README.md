# pvc-resizer

Grows the PersistentVolumeClaims of StatefulSets during a Helm upgrade. Helm keeps owning the StatefulSets: a `pre-upgrade`/`pre-rollback` hook Job expands the PVCs, then orphan-deletes the StatefulSet so Helm recreates it with the new `volumeClaimTemplates`.

Tracking issue: https://github.com/StackVista/helm-charts-internal/issues/481

## Status

Proof of concept.

| Part | State |
|---|---|
| Target loading, live snapshot, planner, pre-flight, events | implemented |
| `resize --dry-run` | implemented; exits 1 when changes are planned |
| `resize` executor (Lease, expand, await, pod restart, orphan delete) | implemented |
| StorageClass expansion check | placeholder, always `Unknown` |
| `controller` | not implemented |

## Build and test

```sh
mise install
go vet ./...
golangci-lint run
go test -race ./...
docker build --build-arg VERSION=dev -t pvc-resizer:dev .
docker run --rm pvc-resizer:dev version
```

## Run locally

```sh
NAMESPACE=my-ns RELEASE_REVISION=7 \
  go run ./cmd/pvc-resizer resize --mode=upgrade --dry-run --kubeconfig ~/.kube/config
```

In-cluster config is used when available; otherwise the standard kubeconfig rules apply (`--kubeconfig`, `KUBECONFIG`, `~/.kube/config`). Dry run only reads from the cluster and writes Events.

| Env | Flag | Meaning |
|---|---|---|
| `NAMESPACE` | `--namespace` | release namespace |
| `RELEASE_REVISION` | `--release-revision` | only target ConfigMaps with this revision label are used |
| `DRY_RUN` | `--dry-run` | plan only |
| `STORAGECLASS_CHECK` | `--storageclass-check` | enable the StorageClass check (placeholder) |
| `FS_RESTART_AFTER` | `--fs-restart-after` | seconds (or a Go duration) before a pod with a pending filesystem resize is restarted |
| `POD_NAME` | | Lease holder identity; defaults to the hostname |
| `DEADLINE` | `--deadline` | seconds (or a Go duration); 30s is reserved as margin |

## Execution

`resize` first takes the Lease `pvc-resizer` (holder `POD_NAME`, falling back to the hostname), waits for it if another run holds it, and renews it while running. Losing the Lease cancels the run. Dry run takes it too.

Per StatefulSet, in order, stopping at the first error:

1. Annotate the StatefulSet (`phase=Expanding`, `desired`, `run-id`); skipped if it is absent.
2. Patch each PVC below the desired size, then wait for it: capacity reached and no pending resize condition, or a pod restart is needed, or no pod mounts it.
3. Restart pods whose filesystem resize is still pending after `FS_RESTART_AFTER`, highest ordinal first, one at a time, each until Ready.
4. Orphan-delete the StatefulSet when the template changed, with UID and resourceVersion preconditions.

Rollback mode only does step 4 and never patches PVCs.

### Exit codes

| Code | Meaning |
|---|---|
| 0 | done, or nothing to do |
| 1 | pre-flight failure, dry run with planned changes, resize failure, rate limit (`VolumeModificationRateExceeded`, retry after `requested-at` + 6h), interruption by SIGTERM or deadline ("interrupted; re-run helm upgrade to resume"), Lease lost |
| 2 | invalid configuration |

### Events

Written to `events.k8s.io/v1` on exit, also when interrupted.

| Reason | Type | On |
|---|---|---|
| `VolumeResized` | Normal | PVC, old to new size |
| `PodRestartedForResize` | Normal | Pod |
| `StatefulSetOrphaned` | Normal | StatefulSet |
| `VolumeResizeFailed` | Warning | PVC or StatefulSet |
| `VolumeResizeRateLimited` | Warning | PVC |
| `VolumeResizePlanned`, `PreflightFailed` and planner findings | Normal / Warning | dry run and pre-flight |

A one-line summary per StatefulSet goes to stdout: `statefulset/<name> expanded=<n> restarted=<n> recreated=<bool>`.

## Target contract

The chart renders one hook ConfigMap per StatefulSet that has volume claim templates:

```yaml
apiVersion: v1
kind: ConfigMap
metadata:
  name: suse-observability-kafka-volume-resizer-target
  labels:
    observability.suse.com/volume-resizer-target: "true"
    observability.suse.com/release-revision: "7"
data:
  statefulset: suse-observability-kafka
  volumeClaimTemplates: |
    - name: data
      storageClassName: gp3
      accessModes: [ReadWriteOnce]
      storage: 60Gi
```

`storageClassName` is optional. ConfigMaps whose revision label differs from `RELEASE_REVISION` are ignored.

## Planner rules

- Desired size below the live StatefulSet template: failure (shrink).
- Change of storage class or access modes, or a missing template: failure.
- Desired above the template: expand PVCs below it, then recreate the StatefulSet.
- PVC already larger than desired: warning `VolumeLargerThanDesired`, PVC untouched.
- StatefulSet absent: only PVCs below the desired size are expanded.
- Rollback mode never patches PVCs; it only recreates a StatefulSet whose template differs, with warning `TemplateSmallerThanPVC`.

State annotations use the prefix `volume-resizer.observability.suse.com/`.
