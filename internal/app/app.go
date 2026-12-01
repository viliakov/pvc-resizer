package app

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/client-go/kubernetes"

	"github.com/viliakov/pvc-resizer/internal/events"
	"github.com/viliakov/pvc-resizer/internal/execute"
	"github.com/viliakov/pvc-resizer/internal/lease"
	"github.com/viliakov/pvc-resizer/internal/live"
	"github.com/viliakov/pvc-resizer/internal/plan"
	"github.com/viliakov/pvc-resizer/internal/preflight"
	"github.com/viliakov/pvc-resizer/internal/storageclass"
	"github.com/viliakov/pvc-resizer/internal/target"
)

const (
	ReasonPlanned = "VolumeResizePlanned"
	ReasonFailed  = "PreflightFailed"
)

type Config struct {
	Namespace         string
	ReleaseRevision   int
	Mode              plan.Mode
	DryRun            bool
	StorageClassCheck bool
	FSRestartAfter    time.Duration
	Deadline          time.Duration
	PodName           string
}

var (
	ErrPreflight      = errors.New("pre-flight failed")
	ErrChangesPlanned = errors.New("dry run: changes are planned")
	ErrInterrupted    = errors.New("interrupted; re-run helm upgrade to resume")
	ErrRollbackExpand = errors.New("rollback plan contains a PVC expansion")
)

const (
	ReasonResized     = "VolumeResized"
	ReasonResizeFail  = "VolumeResizeFailed"
	ReasonRateLimited = "VolumeResizeRateLimited"
	flushTimeout      = 10 * time.Second
	maxRestarts       = 3
)

type Deps struct {
	Client   kubernetes.Interface
	Targets  target.Source
	Planner  plan.Planner
	Checker  storageclass.Checker
	Executor execute.Executor
	Recorder events.Recorder
	Out      io.Writer
	Log      *slog.Logger
	Lease    lease.Options
}

func Resize(ctx context.Context, cfg Config, d Deps) (err error) {
	holder := cfg.PodName
	if holder == "" {
		holder = lease.DefaultName
	}
	held, runCtx, err := lease.Acquire(ctx, d.Client, cfg.Namespace, holder, d.Lease)
	if err != nil {
		if ctx.Err() != nil {
			return ErrInterrupted
		}
		return err
	}
	defer held.Release()
	defer func() {
		fc, cancel := context.WithTimeout(context.Background(), flushTimeout)
		defer cancel()
		d.Recorder.Flush(fc)
	}()
	err = resize(runCtx, cfg, d)
	if err != nil && runCtx.Err() != nil {
		if cause := context.Cause(runCtx); errors.Is(cause, lease.ErrLost) {
			return cause
		}
		return ErrInterrupted
	}
	return err
}

func resize(ctx context.Context, cfg Config, d Deps) error {
	targets, err := d.Targets.Load(ctx, cfg.Namespace, cfg.ReleaseRevision)
	if err != nil {
		return err
	}
	d.Log.Info("targets loaded", "count", len(targets), "revision", cfg.ReleaseRevision)

	ls, err := live.Snapshot(ctx, d.Client, cfg.Namespace, targets)
	if err != nil {
		return err
	}
	p := d.Planner.Plan(targets, ls, cfg.Mode)
	for _, w := range p.Warnings {
		d.Recorder.Warning(ref(cfg.Namespace, w), w.Reason, w.Message)
	}

	failures, err := preflight.Check(ctx, p, targets, ls, d.Checker)
	if err != nil {
		return err
	}
	if cfg.Mode == plan.ModeRollback {
		for _, it := range p.Items {
			if len(it.Expand) > 0 {
				return fmt.Errorf("%w: statefulset/%s", ErrRollbackExpand, it.StatefulSet)
			}
		}
	}
	printPlan(d.Out, cfg, p, failures)
	if len(failures) > 0 {
		for _, f := range failures {
			d.Recorder.Warning(ref(cfg.Namespace, f), f.Reason, f.Message)
		}
		return fmt.Errorf("%w: %d failure(s)", ErrPreflight, len(failures))
	}

	if cfg.DryRun {
		for _, it := range p.Items {
			sts := events.StatefulSetRef(cfg.Namespace, it.StatefulSet)
			for _, e := range it.Expand {
				d.Recorder.Normal(events.PVCRef(cfg.Namespace, e.Name), ReasonPlanned,
					fmt.Sprintf("would expand PVC %s from %s to %s", e.Name, e.From.String(), e.To.String()))
			}
			if it.Recreate {
				d.Recorder.Normal(sts, ReasonPlanned, fmt.Sprintf("would recreate StatefulSet %s with the new volumeClaimTemplates", it.StatefulSet))
			}
		}
		if p.HasChanges() {
			return ErrChangesPlanned
		}
		return nil
	}

	if !p.HasChanges() {
		d.Log.Info("no volume changes needed")
		return nil
	}
	runID := newRunID()
	for _, it := range p.Items {
		if err := runItem(ctx, cfg, d, it, targets, ls, runID); err != nil {
			return err
		}
	}
	return nil
}

func ref(ns string, f plan.Finding) corev1.ObjectReference {
	if f.Kind == "PersistentVolumeClaim" {
		return events.PVCRef(ns, f.Name)
	}
	return events.StatefulSetRef(ns, f.Name)
}

func printPlan(w io.Writer, cfg Config, p plan.Plan, failures []plan.Finding) {
	var b strings.Builder
	fmt.Fprintf(&b, "mode=%s namespace=%s revision=%d dry-run=%t\n", cfg.Mode, cfg.Namespace, cfg.ReleaseRevision, cfg.DryRun)
	if !p.HasChanges() {
		fmt.Fprintln(&b, "plan: no changes")
	}
	for _, it := range p.Items {
		fmt.Fprintf(&b, "statefulset/%s\n", it.StatefulSet)
		for _, e := range it.Expand {
			fmt.Fprintf(&b, "  expand pvc/%s %s -> %s\n", e.Name, e.From.String(), e.To.String())
		}
		for _, c := range it.TemplateChanges {
			fmt.Fprintf(&b, "  template %s %s -> %s\n", c.VCT, c.From.String(), c.To.String())
		}
		if it.Recreate {
			fmt.Fprintln(&b, "  recreate statefulset (orphan delete)")
		}
	}
	for _, x := range p.Warnings {
		fmt.Fprintf(&b, "warning: %s/%s %s: %s\n", x.Kind, x.Name, x.Reason, x.Message)
	}
	for _, x := range failures {
		fmt.Fprintf(&b, "failure: %s/%s %s: %s\n", x.Kind, x.Name, x.Reason, x.Message)
	}
	_, _ = io.WriteString(w, b.String())
}
