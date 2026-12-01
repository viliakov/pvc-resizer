package execute

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"strings"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes"

	"github.com/viliakov/pvc-resizer/internal/clock"
	"github.com/viliakov/pvc-resizer/internal/events"
	"github.com/viliakov/pvc-resizer/internal/state"
)

const (
	DefaultPoll = 5 * time.Second

	ReasonPodRestarted    = "PodRestartedForResize"
	ReasonSTSOrphaned     = "StatefulSetOrphaned"
	conditionNodeResizeNP = corev1.PersistentVolumeClaimConditionType("NodeResizePending")
)

type K8s struct {
	Client         kubernetes.Interface
	Clock          clock.Clock
	Poll           time.Duration
	FSRestartAfter time.Duration
	Recorder       events.Recorder
	Log            *slog.Logger
}

func (k *K8s) poll() time.Duration {
	if k.Poll <= 0 {
		return DefaultPoll
	}
	return k.Poll
}

func (k *K8s) sleep(ctx context.Context) error {
	t := time.NewTimer(k.poll())
	defer t.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-t.C:
		return nil
	}
}

func (k *K8s) Expand(ctx context.Context, pvc *corev1.PersistentVolumeClaim, size resource.Quantity) error {
	if cur := pvc.Spec.Resources.Requests[corev1.ResourceStorage]; cur.Cmp(size) >= 0 {
		return nil
	}
	meta := &metav1.ObjectMeta{}
	state.SetRequested(meta, size, k.Clock.Now())
	body, err := json.Marshal(map[string]any{
		"metadata": map[string]any{"annotations": meta.Annotations},
		"spec":     map[string]any{"resources": map[string]any{"requests": map[string]string{"storage": size.String()}}},
	})
	if err != nil {
		return err
	}
	_, err = k.Client.CoreV1().PersistentVolumeClaims(pvc.Namespace).Patch(ctx, pvc.Name, types.MergePatchType, body, metav1.PatchOptions{})
	if err != nil {
		return fmt.Errorf("expand pvc %s: %w", pvc.Name, err)
	}
	k.Log.Info("pvc expansion requested", "pvc", pvc.Name, "size", size.String())
	return nil
}

func storageOf(l corev1.ResourceList) resource.Quantity { return l[corev1.ResourceStorage] }

func fsPending(pvc *corev1.PersistentVolumeClaim) (metav1.Time, bool) {
	for _, c := range pvc.Status.Conditions {
		if c.Type == corev1.PersistentVolumeClaimFileSystemResizePending || c.Type == conditionNodeResizeNP {
			return c.LastTransitionTime, true
		}
	}
	if pvc.Status.AllocatedResourceStatuses[corev1.ResourceStorage] == corev1.PersistentVolumeClaimNodeResizePending {
		return metav1.Time{}, true
	}
	return metav1.Time{}, false
}

func anyResizeActivity(pvc *corev1.PersistentVolumeClaim) bool {
	for _, c := range pvc.Status.Conditions {
		switch c.Type {
		case corev1.PersistentVolumeClaimResizing, corev1.PersistentVolumeClaimFileSystemResizePending,
			conditionNodeResizeNP, corev1.PersistentVolumeClaimControllerResizeError:
			return true
		}
	}
	_, set := pvc.Status.AllocatedResourceStatuses[corev1.ResourceStorage]
	return set
}

// NeedsAwait reports whether the PVC still has an unfinished resize to size.
func NeedsAwait(pvc *corev1.PersistentVolumeClaim, size resource.Quantity) bool {
	c := storageOf(pvc.Status.Capacity)
	return c.Cmp(size) < 0 || anyResizeActivity(pvc)
}

func (k *K8s) rateLimited(ctx context.Context, pvc *corev1.PersistentVolumeClaim) (*ErrRateLimited, error) {
	msg := ""
	for _, c := range pvc.Status.Conditions {
		if c.Type == corev1.PersistentVolumeClaimControllerResizeError && IsRateLimit(c.Message) {
			msg = strings.TrimSpace(c.Message)
		}
	}
	if msg == "" && pvc.Status.AllocatedResourceStatuses[corev1.ResourceStorage] == corev1.PersistentVolumeClaimControllerResizeInfeasible {
		msg = string(corev1.PersistentVolumeClaimControllerResizeInfeasible)
	}
	if msg == "" {
		evs, err := k.Client.CoreV1().Events(pvc.Namespace).List(ctx, metav1.ListOptions{FieldSelector: "involvedObject.name=" + pvc.Name})
		if err != nil {
			return nil, fmt.Errorf("list events for pvc %s: %w", pvc.Name, err)
		}
		reqAt, _ := state.GetRequestedAt(pvc)
		for _, e := range evs.Items {
			if e.InvolvedObject.Name != pvc.Name || e.Type != corev1.EventTypeWarning || !IsRateLimit(e.Message) {
				continue
			}
			if t := eventTime(e); !t.IsZero() && t.Before(reqAt) {
				continue
			}
			msg = strings.TrimSpace(e.Message)
		}
	}
	if msg == "" {
		return nil, nil
	}
	at, ok := state.GetRequestedAt(pvc)
	if !ok {
		at = k.Clock.Now()
	}
	return &ErrRateLimited{PVC: pvc.Name, RequestedAt: at, RetryAfter: at.Add(RetryWindow), Message: msg}, nil
}

func eventTime(e corev1.Event) time.Time {
	switch {
	case !e.LastTimestamp.IsZero():
		return e.LastTimestamp.Time
	case !e.EventTime.IsZero():
		return e.EventTime.Time
	}
	return e.CreationTimestamp.Time
}

func mounts(p *corev1.Pod, claim string) bool {
	if p.Status.Phase == corev1.PodSucceeded || p.Status.Phase == corev1.PodFailed {
		return false
	}
	for _, v := range p.Spec.Volumes {
		if v.PersistentVolumeClaim != nil && v.PersistentVolumeClaim.ClaimName == claim {
			return true
		}
	}
	return false
}

func (k *K8s) mountingPod(ctx context.Context, ns, claim string) (*corev1.Pod, error) {
	pods, err := k.Client.CoreV1().Pods(ns).List(ctx, metav1.ListOptions{})
	if err != nil {
		return nil, fmt.Errorf("list pods: %w", err)
	}
	for i := range pods.Items {
		if mounts(&pods.Items[i], claim) {
			return &pods.Items[i], nil
		}
	}
	return nil, nil
}

func (k *K8s) pvReflects(ctx context.Context, pvc *corev1.PersistentVolumeClaim, size resource.Quantity) bool {
	if pvc.Spec.VolumeName == "" {
		return false
	}
	pv, err := k.Client.CoreV1().PersistentVolumes().Get(ctx, pvc.Spec.VolumeName, metav1.GetOptions{})
	if err != nil {
		return false
	}
	c := storageOf(pv.Spec.Capacity)
	return c.Cmp(size) >= 0
}

func (k *K8s) AwaitResize(ctx context.Context, pvc *corev1.PersistentVolumeClaim, size resource.Quantity) (Outcome, error) {
	seen := map[corev1.PersistentVolumeClaimConditionType]time.Time{}
	for {
		if err := ctx.Err(); err != nil {
			return "", err
		}
		cur, err := k.Client.CoreV1().PersistentVolumeClaims(pvc.Namespace).Get(ctx, pvc.Name, metav1.GetOptions{})
		if err != nil {
			return "", fmt.Errorf("get pvc %s: %w", pvc.Name, err)
		}
		if rl, err := k.rateLimited(ctx, cur); err != nil {
			return "", err
		} else if rl != nil {
			return "", rl
		}
		if !NeedsAwait(cur, size) {
			return Done, nil
		}

		ltt, pending := fsPending(cur)
		pod, err := k.mountingPod(ctx, cur.Namespace, cur.Name)
		if err != nil {
			return "", err
		}
		switch {
		case pod == nil && (pending || k.pvReflects(ctx, cur, size)):
			return Unattached, nil
		case pod != nil && pending:
			since := ltt.Time
			if since.IsZero() {
				if _, ok := seen[conditionNodeResizeNP]; !ok {
					seen[conditionNodeResizeNP] = k.Clock.Now()
				}
				since = seen[conditionNodeResizeNP]
			}
			if at, ok := state.GetRestartedAt(cur); ok && at.After(since) {
				since = at
			}
			if k.Clock.Now().Sub(since) >= k.FSRestartAfter {
				return NeedsRestart, nil
			}
		}
		if err := k.sleep(ctx); err != nil {
			return "", err
		}
	}
}

func (k *K8s) RestartPod(ctx context.Context, pod *corev1.Pod) error {
	pods := k.Client.CoreV1().Pods(pod.Namespace)
	uid := pod.UID
	err := pods.Delete(ctx, pod.Name, metav1.DeleteOptions{Preconditions: &metav1.Preconditions{UID: &uid}})
	if err != nil && !apierrors.IsNotFound(err) {
		return fmt.Errorf("delete pod %s: %w", pod.Name, err)
	}
	k.Log.Info("pod deleted for filesystem resize", "pod", pod.Name)
	for {
		np, err := pods.Get(ctx, pod.Name, metav1.GetOptions{})
		switch {
		case err == nil && np.UID != uid && podReady(np):
			return k.markRestarted(ctx, np)
		case err != nil && !apierrors.IsNotFound(err):
			return fmt.Errorf("get pod %s: %w", pod.Name, err)
		}
		if err := k.sleep(ctx); err != nil {
			return err
		}
	}
}

func podReady(p *corev1.Pod) bool {
	for _, c := range p.Status.Conditions {
		if c.Type == corev1.PodReady {
			return c.Status == corev1.ConditionTrue
		}
	}
	return false
}

func (k *K8s) markRestarted(ctx context.Context, pod *corev1.Pod) error {
	meta := &metav1.ObjectMeta{}
	state.SetRestarted(meta, k.Clock.Now())
	body, err := json.Marshal(map[string]any{"metadata": map[string]any{"annotations": meta.Annotations}})
	if err != nil {
		return err
	}
	for _, v := range pod.Spec.Volumes {
		if v.PersistentVolumeClaim == nil {
			continue
		}
		_, err := k.Client.CoreV1().PersistentVolumeClaims(pod.Namespace).
			Patch(ctx, v.PersistentVolumeClaim.ClaimName, types.MergePatchType, body, metav1.PatchOptions{})
		if err != nil {
			return fmt.Errorf("annotate pvc %s: %w", v.PersistentVolumeClaim.ClaimName, err)
		}
	}
	k.Recorder.Normal(podRef(pod), ReasonPodRestarted, fmt.Sprintf("pod %s restarted to finish the filesystem resize", pod.Name))
	return nil
}

func podRef(p *corev1.Pod) corev1.ObjectReference {
	return corev1.ObjectReference{APIVersion: "v1", Kind: "Pod", Namespace: p.Namespace, Name: p.Name, UID: p.UID}
}

// OrphanDelete deletes sts without its pods. A different UID or spec generation
// than the snapshot is a conflict. Status-only churn bumps resourceVersion, so
// the delete is preconditioned on the version returned by the phase patch.
func (k *K8s) OrphanDelete(ctx context.Context, sts *appsv1.StatefulSet) error {
	api := k.Client.AppsV1().StatefulSets(sts.Namespace)
	live, err := api.Get(ctx, sts.Name, metav1.GetOptions{})
	if err != nil {
		return fmt.Errorf("get statefulset %s: %w", sts.Name, err)
	}
	if live.UID != sts.UID || live.Generation != sts.Generation {
		return apierrors.NewConflict(appsv1.Resource("statefulsets"), sts.Name,
			fmt.Errorf("spec changed since it was read (generation %d, now %d)", sts.Generation, live.Generation))
	}
	meta := &metav1.ObjectMeta{}
	meta.SetAnnotations(map[string]string{state.KeyPhase: string(state.PhaseRecreating)})
	body, err := json.Marshal(map[string]any{"metadata": map[string]any{
		"resourceVersion": live.ResourceVersion, "annotations": meta.Annotations,
	}})
	if err != nil {
		return err
	}
	patched, err := api.Patch(ctx, sts.Name, types.MergePatchType, body, metav1.PatchOptions{})
	if err != nil {
		return fmt.Errorf("mark statefulset %s recreating: %w", sts.Name, err)
	}
	policy := metav1.DeletePropagationOrphan
	uid, rv := patched.UID, patched.ResourceVersion
	err = api.Delete(ctx, sts.Name, metav1.DeleteOptions{
		PropagationPolicy: &policy,
		Preconditions:     &metav1.Preconditions{UID: &uid, ResourceVersion: &rv},
	})
	if err != nil {
		return fmt.Errorf("orphan-delete statefulset %s: %w", sts.Name, err)
	}
	for {
		_, err := api.Get(ctx, sts.Name, metav1.GetOptions{})
		if apierrors.IsNotFound(err) {
			break
		}
		if err != nil {
			return fmt.Errorf("get statefulset %s: %w", sts.Name, err)
		}
		if err := k.sleep(ctx); err != nil {
			return err
		}
	}
	k.Recorder.Normal(events.StatefulSetRef(sts.Namespace, sts.Name), ReasonSTSOrphaned,
		fmt.Sprintf("StatefulSet %s deleted with orphaned pods; Helm recreates it with the new volumeClaimTemplates", sts.Name))
	return nil
}
