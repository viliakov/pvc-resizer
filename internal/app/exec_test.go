package app_test

import (
	"bytes"
	"context"
	"errors"
	"io"
	"log/slog"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	coordv1 "k8s.io/api/coordination/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"

	"github.com/viliakov/pvc-resizer/internal/app"
	"github.com/viliakov/pvc-resizer/internal/clock"
	"github.com/viliakov/pvc-resizer/internal/events"
	"github.com/viliakov/pvc-resizer/internal/execute"
	"github.com/viliakov/pvc-resizer/internal/lease"
	"github.com/viliakov/pvc-resizer/internal/live"
	"github.com/viliakov/pvc-resizer/internal/plan"
	"github.com/viliakov/pvc-resizer/internal/state"
	"github.com/viliakov/pvc-resizer/internal/storageclass"
	"github.com/viliakov/pvc-resizer/internal/target"
	. "github.com/viliakov/pvc-resizer/internal/testutil"
)

var t0 = time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)

type env struct {
	c   *fake.Clientset
	sim *Sim
	clk *clock.Fake
	rec *events.Fake
	out *bytes.Buffer
	d   app.Deps
}

func quiet() *slog.Logger { return slog.New(slog.NewTextHandler(io.Discard, nil)) }

func newEnv(objs ...runtime.Object) *env {
	c := fake.NewSimpleClientset(objs...)
	clk := clock.NewFake(t0)
	rec := &events.Fake{}
	e := &env{c: c, clk: clk, rec: rec, out: &bytes.Buffer{}}
	e.sim = NewSim(c, clk)
	e.d = app.Deps{
		Client: c, Targets: target.ConfigMapSource{Client: c}, Planner: plan.Default{},
		Checker: storageclass.NoopChecker{}, Recorder: rec, Out: e.out, Log: quiet(),
		Executor: &execute.K8s{Client: c, Clock: clk, Poll: time.Millisecond, FSRestartAfter: 2 * time.Minute, Recorder: rec, Log: quiet()},
		Lease:    lease.Options{Clock: clk, RetryEvery: time.Millisecond, RenewEvery: time.Millisecond},
	}
	return e
}

func (e *env) run(ctx context.Context, mode plan.Mode) error {
	return app.Resize(ctx, app.Config{Namespace: NS, ReleaseRevision: 7, Mode: mode, PodName: "job-1"}, e.d)
}

func objs(sts string, replicas int, tmpl, desired string, pods bool) []runtime.Object {
	o := []runtime.Object{
		TargetCM(sts+"-t", sts, "7", VCTYAML("data", "gp3", desired)),
		STS(sts, "data", tmpl, "gp3"),
	}
	for i := 0; i < replicas; i++ {
		o = append(o, PVC("data", sts, i, tmpl))
		if pods {
			o = append(o, Pod(sts, i, "data"))
		}
	}
	return o
}

func writes(c *fake.Clientset, resources ...string) []k8stesting.Action {
	var out []k8stesting.Action
	for _, a := range c.Actions() {
		switch a.GetVerb() {
		case "get", "list", "watch":
			continue
		}
		r := a.GetResource().Resource
		if len(resources) == 0 {
			if r != "leases" && r != "events" {
				out = append(out, a)
			}
			continue
		}
		for _, w := range resources {
			if r == w {
				out = append(out, a)
			}
		}
	}
	return out
}

func idx(l []string, v string) int {
	for i, x := range l {
		if x == v {
			return i
		}
	}
	return -1
}

func holder(t *testing.T, c *fake.Clientset) string {
	t.Helper()
	l, err := c.CoordinationV1().Leases(NS).Get(context.Background(), lease.DefaultName, metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if l.Spec.HolderIdentity == nil {
		return ""
	}
	return *l.Spec.HolderIdentity
}

func getSTS(c *fake.Clientset, name string) (*appsv1.StatefulSet, error) {
	return c.AppsV1().StatefulSets(NS).Get(context.Background(), name, metav1.GetOptions{})
}

func TestT1OnlineGrow(t *testing.T) {
	e := newEnv(objs("kafka", 1, "50Gi", "60Gi", true)...)
	var delOpts metav1.DeleteOptions
	e.c.PrependReactor("delete", "statefulsets", func(a k8stesting.Action) (bool, runtime.Object, error) {
		delOpts = a.(k8stesting.DeleteActionImpl).DeleteOptions
		return false, nil, nil
	})
	if err := e.run(context.Background(), plan.ModeUpgrade); err != nil {
		t.Fatal(err)
	}
	p := writes(e.c, "persistentvolumeclaims")
	if len(p) != 1 {
		t.Fatalf("pvc writes = %d", len(p))
	}
	pvc, _ := e.c.CoreV1().PersistentVolumeClaims(NS).Get(context.Background(), "data-kafka-0", metav1.GetOptions{})
	rs := pvc.Spec.Resources.Requests[corev1.ResourceStorage]
	if rs.Cmp(Q("60Gi")) != 0 {
		t.Errorf("requests = %s", rs.String())
	}
	if sz, ok := state.GetRequestedSize(pvc); !ok || sz.Cmp(Q("60Gi")) != 0 {
		t.Errorf("requested-size = %v %v", sz, ok)
	}
	if at, ok := state.GetRequestedAt(pvc); !ok || at.Before(t0) {
		t.Errorf("requested-at = %v %v", at, ok)
	}
	if delOpts.PropagationPolicy == nil || *delOpts.PropagationPolicy != metav1.DeletePropagationOrphan ||
		delOpts.Preconditions == nil || delOpts.Preconditions.UID == nil || delOpts.Preconditions.ResourceVersion == nil {
		t.Errorf("delete options = %+v", delOpts)
	}
	if _, err := getSTS(e.c, "kafka"); !apierrors.IsNotFound(err) {
		t.Errorf("sts still present: %v", err)
	}
	if n := len(writes(e.c, "pods")); n != 0 {
		t.Errorf("pod writes = %d", n)
	}
	if !contains(e.rec.Reasons(), "VolumeResized") || !contains(e.rec.Reasons(), "StatefulSetOrphaned") {
		t.Errorf("reasons = %v", e.rec.Reasons())
	}
	if !strings.Contains(e.out.String(), "statefulset/kafka expanded=1 restarted=0 recreated=true") {
		t.Errorf("summary: %s", e.out)
	}
	if holder(t, e.c) != "" {
		t.Error("lease not released")
	}
}

func contains(l []string, v string) bool { return idx(l, v) >= 0 }

func TestT2RestartsHighestFirstOneAtATime(t *testing.T) {
	e := newEnv(objs("kafka", 3, "50Gi", "60Gi", true)...)
	e.sim.Tick = 30 * time.Second
	for i := 0; i < 3; i++ {
		e.sim.SetMode("data-kafka-"+string(rune('0'+i)), FSPending)
	}
	if err := e.run(context.Background(), plan.ModeUpgrade); err != nil {
		t.Fatal(err)
	}
	log := e.sim.Events()
	want := []string{"delete:kafka-2", "ready:kafka-2", "delete:kafka-1", "ready:kafka-1", "delete:kafka-0", "ready:kafka-0"}
	got := log
	if strings.Join(got, ",") != strings.Join(want, ",") {
		t.Fatalf("order = %v", got)
	}
	for i := 0; i < 3; i++ {
		pvc, _ := e.c.CoreV1().PersistentVolumeClaims(NS).Get(context.Background(), "data-kafka-"+string(rune('0'+i)), metav1.GetOptions{})
		if !state.RestartedSinceRequest(pvc) {
			t.Errorf("pvc %d: restarted-at not after requested-at: %v", i, pvc.Annotations)
		}
	}
	if _, err := getSTS(e.c, "kafka"); !apierrors.IsNotFound(err) {
		t.Errorf("sts still present")
	}
	if !contains(e.rec.Reasons(), "PodRestartedForResize") {
		t.Errorf("reasons = %v", e.rec.Reasons())
	}
	if !strings.Contains(e.out.String(), "expanded=3 restarted=3 recreated=true") {
		t.Errorf("summary: %s", e.out)
	}
}

func TestT3RestartDeduplication(t *testing.T) {
	o := objs("kafka", 1, "60Gi", "60Gi", true)
	pvc := o[2].(*corev1.PersistentVolumeClaim)
	state.SetRequested(pvc, Q("60Gi"), t0.Add(-time.Hour))
	state.SetRestarted(pvc, t0.Add(-time.Minute))
	e := newEnv(o...)
	e.d.Planner = fixedPlanner{plan.Plan{Items: []plan.Item{{
		StatefulSet: "kafka",
		Expand:      []plan.PVCExpand{{Name: pvc.Name, VCT: "data", From: Q("50Gi"), To: Q("60Gi")}},
	}}}}
	pvc.Status.Capacity = corev1.ResourceList{corev1.ResourceStorage: Q("60Gi")}
	if err := e.run(context.Background(), plan.ModeUpgrade); err != nil {
		t.Fatal(err)
	}
	if n := len(writes(e.c, "pods")); n != 0 {
		t.Errorf("pod writes = %d", n)
	}
}

type fixedPlanner struct{ p plan.Plan }

func (f fixedPlanner) Plan([]target.Target, live.State, plan.Mode) plan.Plan { return f.p }

func TestT4Unattached(t *testing.T) {
	o := objs("kafka", 3, "50Gi", "60Gi", false)
	o = append(o, Pod("kafka", 0, "data"))
	e := newEnv(o...)
	e.sim.SetMode("data-kafka-1", Online)
	e.sim.SetMode("data-kafka-2", FSPending)
	if err := e.run(context.Background(), plan.ModeUpgrade); err != nil {
		t.Fatal(err)
	}
	if n := len(writes(e.c, "pods")); n != 0 {
		t.Errorf("pod writes = %d", n)
	}
	if _, err := getSTS(e.c, "kafka"); !apierrors.IsNotFound(err) {
		t.Errorf("sts not orphaned")
	}
}

func twoSTS(rateMode Mode) *env {
	o := append(objs("a", 1, "50Gi", "60Gi", true), objs("b", 1, "50Gi", "60Gi", true)...)
	e := newEnv(o...)
	e.sim.SetMode("data-a-0", rateMode)
	return e
}

func assertRateLimited(t *testing.T, e *env, err error) {
	t.Helper()
	var rl *execute.ErrRateLimited
	if !errors.As(err, &rl) {
		t.Fatalf("err = %v", err)
	}
	if rl.PVC != "data-a-0" || !rl.RetryAfter.Equal(t0.Add(6*time.Hour)) || !rl.RequestedAt.Equal(t0) {
		t.Errorf("rate limit = %+v", rl)
	}
	if _, gerr := getSTS(e.c, "a"); gerr != nil {
		t.Errorf("sts a deleted: %v", gerr)
	}
	for _, a := range writes(e.c) {
		if strings.HasSuffix(a.GetResource().Resource, "statefulsets") && a.GetVerb() == "delete" {
			t.Errorf("unexpected delete")
		}
		if pa, ok := a.(k8stesting.PatchAction); ok && strings.Contains(pa.GetName(), "-b-") {
			t.Errorf("b was touched: %s", pa.GetName())
		}
	}
	if !contains(e.rec.Reasons(), "VolumeResizeRateLimited") {
		t.Errorf("reasons = %v", e.rec.Reasons())
	}
}

func TestT5T14RateLimitConditionFailsFast(t *testing.T) {
	e := twoSTS(RateCond)
	err := e.run(context.Background(), plan.ModeUpgrade)
	assertRateLimited(t, e, err)
	for _, a := range writes(e.c) {
		if a.GetResource().Resource == "statefulsets" && a.GetVerb() == "patch" && a.(k8stesting.PatchAction).GetName() == "b" {
			t.Error("sts b annotated")
		}
	}
}

func TestT6RateLimitEvent(t *testing.T) {
	e := twoSTS(Stuck)
	_, _ = e.c.CoreV1().Events(NS).Create(context.Background(), &corev1.Event{
		ObjectMeta:     metav1.ObjectMeta{Name: "ev1", Namespace: NS},
		InvolvedObject: corev1.ObjectReference{Kind: "PersistentVolumeClaim", Name: "data-a-0", Namespace: NS},
		Type:           corev1.EventTypeWarning, Reason: "VolumeResizeFailed", Message: "Resize failed: " + RateMsg,
	}, metav1.CreateOptions{})
	err := e.run(context.Background(), plan.ModeUpgrade)
	assertRateLimited(t, e, err)
}

func TestT7T8InterruptAndResume(t *testing.T) {
	e := newEnv(objs("kafka", 1, "50Gi", "60Gi", true)...)
	e.sim.SetMode("data-kafka-0", Stuck)
	ctx, cancel := context.WithCancel(context.Background())
	e.sim.OnPVCGet = func(_ string, n int) {
		if n == 3 {
			cancel()
		}
	}
	err := e.run(ctx, plan.ModeUpgrade)
	if !errors.Is(err, app.ErrInterrupted) {
		t.Fatalf("err = %v", err)
	}
	if !strings.Contains(err.Error(), "re-run helm upgrade to resume") {
		t.Errorf("message = %q", err)
	}
	if e.rec.Flushes != 1 || e.rec.FlushCtxErrs[0] != nil {
		t.Errorf("flushes %d ctx errs %v", e.rec.Flushes, e.rec.FlushCtxErrs)
	}
	if holder(t, e.c) != "" {
		t.Error("lease not released")
	}
	if _, err := getSTS(e.c, "kafka"); err != nil {
		t.Errorf("sts deleted: %v", err)
	}

	e.sim.SetMode("data-kafka-0", Online)
	e.sim.OnPVCGet = nil
	e.c.ClearActions()
	if err := e.run(context.Background(), plan.ModeUpgrade); err != nil {
		t.Fatal(err)
	}
	if n := len(writes(e.c, "persistentvolumeclaims")); n != 0 {
		t.Errorf("pvc patches on resume = %d", n)
	}
	if _, err := getSTS(e.c, "kafka"); !apierrors.IsNotFound(err) {
		t.Error("sts not orphaned on resume")
	}
}

func TestT9StatefulSetAbsent(t *testing.T) {
	o := objs("kafka", 2, "50Gi", "60Gi", true)
	o = append(o[:1], o[2:]...)
	e := newEnv(o...)
	if err := e.run(context.Background(), plan.ModeUpgrade); err != nil {
		t.Fatal(err)
	}
	if n := len(writes(e.c, "persistentvolumeclaims")); n != 2 {
		t.Errorf("pvc patches = %d", n)
	}
	for _, a := range writes(e.c, "statefulsets") {
		t.Errorf("sts write %s", a.GetVerb())
	}
	if !strings.Contains(e.out.String(), "recreated=false") {
		t.Errorf("summary: %s", e.out)
	}
}

func rollbackEnv(tmpl, desired string) *env {
	o := objs("kafka", 1, tmpl, desired, true)
	return newEnv(o...)
}

func TestT10Rollback(t *testing.T) {
	e := rollbackEnv("60Gi", "50Gi")
	if err := e.run(context.Background(), plan.ModeRollback); err != nil {
		t.Fatal(err)
	}
	if n := len(writes(e.c, "persistentvolumeclaims")); n != 0 {
		t.Errorf("pvc writes = %d", n)
	}
	if _, err := getSTS(e.c, "kafka"); !apierrors.IsNotFound(err) {
		t.Error("sts not orphaned")
	}
	found := false
	for _, ev := range e.rec.Events {
		if ev.Reason == plan.ReasonTemplateSmallerPVC && ev.Type == corev1.EventTypeWarning {
			found = true
		}
	}
	if !found {
		t.Errorf("events = %v", e.rec.Reasons())
	}

	e = rollbackEnv("50Gi", "50Gi")
	e.c.ClearActions()
	if err := e.run(context.Background(), plan.ModeRollback); err != nil {
		t.Fatal(err)
	}
	if w := writes(e.c); len(w) != 0 {
		t.Errorf("writes = %d", len(w))
	}
}

func TestT11RollbackDefensiveCheck(t *testing.T) {
	e := rollbackEnv("50Gi", "60Gi")
	e.d.Planner = fixedPlanner{plan.Plan{Items: []plan.Item{{
		StatefulSet: "kafka",
		Expand:      []plan.PVCExpand{{Name: "data-kafka-0", VCT: "data", From: Q("50Gi"), To: Q("60Gi")}},
	}}}}
	e.c.ClearActions()
	err := e.run(context.Background(), plan.ModeRollback)
	if !errors.Is(err, app.ErrRollbackExpand) {
		t.Fatalf("err = %v", err)
	}
	if w := writes(e.c); len(w) != 0 {
		t.Errorf("writes = %d", len(w))
	}
}

func TestT12PreconditionConflict(t *testing.T) {
	e := newEnv(objs("kafka", 1, "50Gi", "60Gi", true)...)
	var deletes int
	e.c.PrependReactor("delete", "statefulsets", func(k8stesting.Action) (bool, runtime.Object, error) {
		deletes++
		obj, _ := e.c.Tracker().Get(appsv1.SchemeGroupVersion.WithResource("statefulsets"), NS, "kafka")
		s := obj.(*appsv1.StatefulSet).DeepCopy()
		s.ResourceVersion = "999"
		_ = e.c.Tracker().Update(appsv1.SchemeGroupVersion.WithResource("statefulsets"), s, NS)
		return false, nil, nil
	})
	err := e.run(context.Background(), plan.ModeUpgrade)
	if !apierrors.IsConflict(errors.Unwrap(err)) && !apierrors.IsConflict(err) {
		t.Fatalf("err = %v", err)
	}
	if deletes != 1 {
		t.Errorf("delete attempts = %d", deletes)
	}
	if _, err := getSTS(e.c, "kafka"); err != nil {
		t.Errorf("newer sts was deleted: %v", err)
	}
}

func TestT13Lease(t *testing.T) {
	ctx := context.Background()
	t.Run("waits for a live holder, takes over after expiry", func(t *testing.T) {
		e := newEnv(objs("kafka", 1, "50Gi", "50Gi", true)...)
		other := "other"
		secs := int32(30)
		now := metav1.NewMicroTime(t0)
		if _, err := e.c.CoordinationV1().Leases(NS).Create(ctx, leaseObj(other, &secs, &now), metav1.CreateOptions{}); err != nil {
			t.Fatal(err)
		}
		done := make(chan error, 1)
		go func() { done <- e.run(ctx, plan.ModeUpgrade) }()
		select {
		case err := <-done:
			t.Fatalf("acquired while the lease was held: %v", err)
		case <-time.After(30 * time.Millisecond):
		}
		e.clk.Advance(31 * time.Second)
		select {
		case err := <-done:
			if err != nil {
				t.Fatal(err)
			}
		case <-time.After(5 * time.Second):
			t.Fatal("did not acquire after expiry")
		}
	})
	t.Run("renewal failure cancels the run", func(t *testing.T) {
		e := newEnv(objs("kafka", 1, "50Gi", "60Gi", true)...)
		e.sim.SetMode("data-kafka-0", Stuck)
		var n atomic.Int32
		e.c.PrependReactor("update", "leases", func(k8stesting.Action) (bool, runtime.Object, error) {
			if n.Add(1) > 1 {
				return true, nil, errors.New("boom")
			}
			return false, nil, nil
		})
		err := e.run(ctx, plan.ModeUpgrade)
		if !errors.Is(err, lease.ErrLost) {
			t.Fatalf("err = %v", err)
		}
		if _, err := getSTS(e.c, "kafka"); err != nil {
			t.Errorf("sts deleted: %v", err)
		}
	})
	t.Run("two concurrent runs never write at the same time", func(t *testing.T) {
		e := newEnv(objs("kafka", 1, "50Gi", "60Gi", true)...)
		inner := e.d.Executor
		g := &gate{Executor: inner}
		e.d.Executor = g
		var wg sync.WaitGroup
		for i := 0; i < 2; i++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				d := e.d
				err := app.Resize(ctx, app.Config{Namespace: NS, ReleaseRevision: 7, Mode: plan.ModeUpgrade, PodName: "job-" + string(rune('a'+i))}, d)
				if err != nil {
					t.Error(err)
				}
			}()
		}
		wg.Wait()
		if g.max.Load() != 1 {
			t.Errorf("max concurrent = %d", g.max.Load())
		}
		if n := len(writes(e.c, "persistentvolumeclaims")); n != 1 {
			t.Errorf("pvc patches = %d", n)
		}
	})
}

type gate struct {
	execute.Executor
	active, max atomic.Int32
}

func (g *gate) Expand(ctx context.Context, pvc *corev1.PersistentVolumeClaim, q resource.Quantity) error {
	n := g.active.Add(1)
	defer g.active.Add(-1)
	for {
		m := g.max.Load()
		if n <= m || g.max.CompareAndSwap(m, n) {
			break
		}
	}
	time.Sleep(20 * time.Millisecond)
	return g.Executor.Expand(ctx, pvc, q)
}

func TestT15NoChangeRun(t *testing.T) {
	e := newEnv(objs("kafka", 1, "50Gi", "50Gi", true)...)
	e.c.ClearActions()
	if err := e.run(context.Background(), plan.ModeUpgrade); err != nil {
		t.Fatal(err)
	}
	if w := writes(e.c); len(w) != 0 {
		t.Errorf("writes = %d", len(w))
	}
	if !strings.Contains(e.out.String(), "plan: no changes") {
		t.Errorf("out: %s", e.out)
	}
}

func leaseObj(holder string, secs *int32, at *metav1.MicroTime) *coordv1.Lease {
	return &coordv1.Lease{
		ObjectMeta: metav1.ObjectMeta{Name: lease.DefaultName, Namespace: NS},
		Spec:       coordv1.LeaseSpec{HolderIdentity: &holder, LeaseDurationSeconds: secs, RenewTime: at, AcquireTime: at},
	}
}
