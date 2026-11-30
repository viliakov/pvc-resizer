# pvc-resizer

Grows the PersistentVolumeClaims of StatefulSets during a Helm upgrade. Helm keeps owning the StatefulSets: a `pre-upgrade`/`pre-rollback` hook Job expands the PVCs, then orphan-deletes the StatefulSet so Helm recreates it with the new `volumeClaimTemplates`.

Tracking issue: https://github.com/StackVista/helm-charts-internal/issues/481

## Status

Proof of concept.

| Part | State |
|---|---|
| Target loading, live snapshot, planner, pre-flight, events | implemented |
| `resize --dry-run` | implemented; exits 1 when changes are planned |
| `resize` executor (expand, await, restart, orphan delete) | not implemented; exits with "executor not implemented" when changes are planned |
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
| `DEADLINE` | `--deadline` | seconds (or a Go duration); 30s is reserved as margin |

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
