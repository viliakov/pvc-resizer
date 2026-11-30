package app_test

import (
	"bytes"
	"context"
	"errors"
	"io"
	"log/slog"
	"testing"

	"k8s.io/client-go/kubernetes/fake"

	"github.com/viliakov/pvc-resizer/internal/app"
	"github.com/viliakov/pvc-resizer/internal/clock"
	"github.com/viliakov/pvc-resizer/internal/events"
	"github.com/viliakov/pvc-resizer/internal/execute"
	"github.com/viliakov/pvc-resizer/internal/plan"
	"github.com/viliakov/pvc-resizer/internal/storageclass"
	"github.com/viliakov/pvc-resizer/internal/target"
	. "github.com/viliakov/pvc-resizer/internal/testutil"
)

func setup(desired string, rev string) (*fake.Clientset, app.Deps, *events.Fake, *bytes.Buffer) {
	c := fake.NewSimpleClientset(
		TargetCM("kafka-t", "kafka", rev, VCTYAML("data", "gp3", desired)),
		STS("kafka", "data", "50Gi", "gp3"),
		PVC("data", "kafka", 0, "50Gi"),
	)
	rec := &events.Fake{}
	out := &bytes.Buffer{}
	return c, app.Deps{
		Client: c, Targets: target.ConfigMapSource{Client: c}, Planner: plan.Default{},
		Checker: storageclass.NoopChecker{}, Executor: execute.Stub{}, Recorder: rec, Out: out,
		Log: slog.New(slog.NewTextHandler(io.Discard, nil)),
	}, rec, out
}

func cfg(mode plan.Mode, dry bool) app.Config {
	return app.Config{Namespace: NS, ReleaseRevision: 7, Mode: mode, DryRun: dry}
}

func TestResize(t *testing.T) {
	ctx := context.Background()
	t.Run("dry run with changes emits planned events and signals", func(t *testing.T) {
		_, d, rec, out := setup("60Gi", "7")
		err := app.Resize(ctx, cfg(plan.ModeUpgrade, true), d)
		if !errors.Is(err, app.ErrChangesPlanned) {
			t.Fatalf("err = %v", err)
		}
		if got := rec.Reasons(); len(got) != 2 || got[0] != app.ReasonPlanned {
			t.Errorf("reasons = %v", got)
		}
		if rec.Flushes != 1 {
			t.Errorf("flushes = %d", rec.Flushes)
		}
		if !bytes.Contains(out.Bytes(), []byte("expand pvc/data-kafka-0 50Gi -> 60Gi")) {
			t.Errorf("plan output: %s", out)
		}
	})
	t.Run("dry run without changes succeeds", func(t *testing.T) {
		_, d, _, _ := setup("50Gi", "7")
		if err := app.Resize(ctx, cfg(plan.ModeUpgrade, true), d); err != nil {
			t.Fatal(err)
		}
	})
	t.Run("non-dry run with changes reports executor not implemented", func(t *testing.T) {
		_, d, rec, _ := setup("60Gi", "7")
		err := app.Resize(ctx, cfg(plan.ModeUpgrade, false), d)
		if !errors.Is(err, execute.ErrNotImplemented) {
			t.Fatalf("err = %v", err)
		}
		if rec.Flushes != 1 {
			t.Errorf("flushes = %d", rec.Flushes)
		}
	})
	t.Run("non-dry run without changes succeeds", func(t *testing.T) {
		_, d, _, _ := setup("50Gi", "7")
		if err := app.Resize(ctx, cfg(plan.ModeUpgrade, false), d); err != nil {
			t.Fatal(err)
		}
	})
	t.Run("stale revision is ignored", func(t *testing.T) {
		_, d, _, out := setup("60Gi", "6")
		if err := app.Resize(ctx, cfg(plan.ModeUpgrade, false), d); err != nil {
			t.Fatal(err)
		}
		if !bytes.Contains(out.Bytes(), []byte("plan: no changes")) {
			t.Errorf("output: %s", out)
		}
	})
	t.Run("preflight failure emits warning events, flushes and makes no writes", func(t *testing.T) {
		c, d, rec, _ := setup("40Gi", "7")
		c.ClearActions()
		err := app.Resize(ctx, cfg(plan.ModeUpgrade, false), d)
		if !errors.Is(err, app.ErrPreflight) {
			t.Fatalf("err = %v", err)
		}
		if rec.Flushes != 1 || len(rec.Events) == 0 || rec.Events[len(rec.Events)-1].Type != "Warning" {
			t.Errorf("events: %+v flushes %d", rec.Events, rec.Flushes)
		}
		for _, a := range c.Actions() {
			if a.GetVerb() != "get" && a.GetVerb() != "list" {
				t.Errorf("write action %s %s", a.GetVerb(), a.GetResource().Resource)
			}
		}
	})
}

func TestK8sRecorderWritesOnFlush(t *testing.T) {
	c := fake.NewSimpleClientset()
	r := events.NewK8s(c, clock.NewFake(clock.Real{}.Now()), slog.New(slog.NewTextHandler(io.Discard, nil)))
	r.Normal(events.PVCRef(NS, "p"), "VolumeResized", "ok")
	r.Warning(events.StatefulSetRef(NS, "s"), "X", "bad")
	if len(c.Actions()) != 0 {
		t.Fatal("events must be buffered until Flush")
	}
	r.Flush()
	if len(c.Actions()) != 2 {
		t.Fatalf("actions = %d", len(c.Actions()))
	}
	r.Flush()
	if len(c.Actions()) != 2 {
		t.Fatal("second flush must be empty")
	}
}
