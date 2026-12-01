package app

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"sort"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"

	"github.com/viliakov/pvc-resizer/internal/events"
	"github.com/viliakov/pvc-resizer/internal/execute"
	"github.com/viliakov/pvc-resizer/internal/live"
	"github.com/viliakov/pvc-resizer/internal/plan"
	"github.com/viliakov/pvc-resizer/internal/state"
	"github.com/viliakov/pvc-resizer/internal/target"
)

func newRunID() string {
	b := make([]byte, 4)
	_, _ = rand.Read(b)
	return hex.EncodeToString(b)
}

type claim struct {
	pvc     *corev1.PersistentVolumeClaim
	ordinal int
	vct     string
	desired resource.Quantity
	from    *resource.Quantity
}

func runItem(ctx context.Context, cfg Config, d Deps, it plan.Item, ts []target.Target, ls live.State, runID string) (err error) {
	defer func() {
		var rl *execute.ErrRateLimited
		if err != nil && ctx.Err() == nil && !errors.As(err, &rl) {
			d.Recorder.Warning(events.StatefulSetRef(cfg.Namespace, it.StatefulSet), ReasonResizeFail, err.Error())
		}
	}()
	sts := ls.StatefulSets[it.StatefulSet]
	var tgt *target.Target
	for i := range ts {
		if ts[i].StatefulSet == it.StatefulSet {
			tgt = &ts[i]
		}
	}
	if tgt == nil {
		return fmt.Errorf("no target for statefulset %s", it.StatefulSet)
	}

	restarted := 0
	if cfg.Mode == plan.ModeUpgrade {
		if sts != nil {
			if sts, err = markExpanding(ctx, d, sts, tgt, runID); err != nil {
				return err
			}
		}
		claims := collect(it, tgt, ls)
		for _, c := range claims {
			if c.from == nil {
				continue
			}
			if err := d.Executor.Expand(ctx, c.pvc, c.desired); err != nil {
				return err
			}
		}
		if restarted, err = settle(ctx, cfg, d, claims); err != nil {
			return err
		}
	}
	if it.Recreate && sts != nil {
		if err := d.Executor.OrphanDelete(ctx, sts); err != nil {
			return err
		}
	}
	_, _ = fmt.Fprintf(d.Out, "statefulset/%s expanded=%d restarted=%d recreated=%t\n",
		it.StatefulSet, len(it.Expand), restarted, it.Recreate && sts != nil)
	return nil
}

func collect(it plan.Item, tgt *target.Target, ls live.State) []claim {
	expand := map[string]resource.Quantity{}
	for _, e := range it.Expand {
		expand[e.Name] = e.From
	}
	var out []claim
	for _, v := range tgt.VCTs {
		for _, c := range ls.ClaimsFor(v.Name, tgt.StatefulSet) {
			cl := claim{pvc: c.PVC, ordinal: c.Ordinal, vct: v.Name, desired: v.Storage}
			if from, ok := expand[c.PVC.Name]; ok {
				cl.from = &from
				out = append(out, cl)
				continue
			}
			req := c.PVC.Spec.Resources.Requests[corev1.ResourceStorage]
			if req.Cmp(v.Storage) == 0 && execute.NeedsAwait(c.PVC, v.Storage) {
				out = append(out, cl)
			}
		}
	}
	return out
}

func markExpanding(ctx context.Context, d Deps, sts *appsv1.StatefulSet, tgt *target.Target, runID string) (*appsv1.StatefulSet, error) {
	var largest resource.Quantity
	for _, v := range tgt.VCTs {
		if v.Storage.Cmp(largest) > 0 {
			largest = v.Storage
		}
	}
	meta := &metav1.ObjectMeta{}
	state.SetStatefulSet(meta, state.PhaseExpanding, largest, runID)
	body, err := json.Marshal(map[string]any{"metadata": map[string]any{"annotations": meta.Annotations}})
	if err != nil {
		return nil, err
	}
	out, err := d.Client.AppsV1().StatefulSets(sts.Namespace).Patch(ctx, sts.Name, types.MergePatchType, body, metav1.PatchOptions{})
	if err != nil {
		return nil, fmt.Errorf("annotate statefulset %s: %w", sts.Name, err)
	}
	return out, nil
}

func settle(ctx context.Context, cfg Config, d Deps, claims []claim) (int, error) {
	var needRestart []claim
	for _, c := range claims {
		out, err := d.Executor.AwaitResize(ctx, c.pvc, c.desired)
		if err != nil {
			return 0, resizeErr(cfg, d, c, err)
		}
		if out == execute.NeedsRestart {
			needRestart = append(needRestart, c)
			continue
		}
		resized(cfg, d, c)
	}
	sort.SliceStable(needRestart, func(i, j int) bool { return needRestart[i].ordinal > needRestart[j].ordinal })
	restarts := 0
	for _, c := range needRestart {
		for attempt := 0; ; attempt++ {
			fresh, err := d.Client.CoreV1().PersistentVolumeClaims(cfg.Namespace).Get(ctx, c.pvc.Name, metav1.GetOptions{})
			if err != nil {
				return restarts, err
			}
			if state.RestartedSinceRequest(fresh) && !execute.NeedsAwait(fresh, c.desired) {
				break
			}
			out, err := d.Executor.AwaitResize(ctx, fresh, c.desired)
			if err != nil {
				return restarts, resizeErr(cfg, d, c, err)
			}
			if out != execute.NeedsRestart {
				break
			}
			if attempt >= maxRestarts {
				return restarts, fmt.Errorf("pvc/%s still needs a filesystem resize after %d pod restarts", c.pvc.Name, maxRestarts)
			}
			pod, err := mountingPod(ctx, cfg, d, c.pvc.Name)
			if err != nil {
				return restarts, err
			}
			if err := d.Executor.RestartPod(ctx, pod); err != nil {
				return restarts, resizeErr(cfg, d, c, err)
			}
			restarts++
		}
		resized(cfg, d, c)
	}
	return restarts, nil
}

func mountingPod(ctx context.Context, cfg Config, d Deps, pvc string) (*corev1.Pod, error) {
	pods, err := d.Client.CoreV1().Pods(cfg.Namespace).List(ctx, metav1.ListOptions{})
	if err != nil {
		return nil, err
	}
	for i := range pods.Items {
		for _, v := range pods.Items[i].Spec.Volumes {
			if v.PersistentVolumeClaim != nil && v.PersistentVolumeClaim.ClaimName == pvc {
				return &pods.Items[i], nil
			}
		}
	}
	return nil, fmt.Errorf("no pod mounts pvc/%s", pvc)
}

func resized(cfg Config, d Deps, c claim) {
	if c.from == nil {
		return
	}
	d.Recorder.Normal(events.PVCRef(cfg.Namespace, c.pvc.Name), ReasonResized,
		fmt.Sprintf("PVC %s resized from %s to %s", c.pvc.Name, c.from.String(), c.desired.String()))
}

func resizeErr(cfg Config, d Deps, c claim, err error) error {
	var rl *execute.ErrRateLimited
	if errors.As(err, &rl) {
		d.Recorder.Warning(events.PVCRef(cfg.Namespace, c.pvc.Name), ReasonRateLimited, rl.Error())
	}
	return err
}
