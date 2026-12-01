package testutil

import (
	"fmt"
	"strconv"
	"sync"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"

	"github.com/viliakov/pvc-resizer/internal/clock"
)

type Mode int

const (
	Online Mode = iota
	FSPending
	RateCond
	Stuck
)

const RateMsg = "rpc error: VolumeModificationRateExceeded: you've reached the maximum modification rate per volume limit; wait at least 6 hours"

var (
	gvrPVC   = corev1.SchemeGroupVersion.WithResource("persistentvolumeclaims")
	gvrPod   = corev1.SchemeGroupVersion.WithResource("pods")
	gvrSTS   = schemaApps.WithResource("statefulsets")
	gvrLease = schemaCoord.WithResource("leases")
)

// Sim installs fake-resizer, kubelet and optimistic-concurrency reactors.
type Sim struct {
	C     *fake.Clientset
	Clock *clock.Fake

	mu       sync.Mutex
	modes    map[string]Mode
	pend     map[string]int
	Log      []string
	PVCGets  map[string]int
	OnPVCGet func(name string, n int)
	Tick     time.Duration
}

func NewSim(c *fake.Clientset, clk *clock.Fake) *Sim {
	s := &Sim{C: c, Clock: clk, modes: map[string]Mode{}, pend: map[string]int{}, PVCGets: map[string]int{}}
	c.PrependReactor("get", "persistentvolumeclaims", s.getPVC)
	c.PrependReactor("get", "pods", s.getPod)
	c.PrependReactor("delete", "pods", s.deletePod)
	c.PrependReactor("delete", "statefulsets", s.deleteSTS)
	c.PrependReactor("create", "leases", func(a k8stesting.Action) (bool, runtime.Object, error) {
		a.(k8stesting.CreateAction).GetObject().(metav1.Object).SetResourceVersion("1")
		return false, nil, nil
	})
	c.PrependReactor("update", "leases", s.updateLease)
	return s
}

func (s *Sim) SetMode(pvc string, m Mode) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.modes[pvc] = m
}

func (s *Sim) Events() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]string(nil), s.Log...)
}

func (s *Sim) logf(f string, a ...any) {
	s.Log = append(s.Log, fmt.Sprintf(f, a...))
}

func (s *Sim) getPVC(a k8stesting.Action) (bool, runtime.Object, error) {
	g := a.(k8stesting.GetAction)
	obj, err := s.C.Tracker().Get(gvrPVC, g.GetNamespace(), g.GetName())
	if err != nil {
		return true, nil, err
	}
	pvc := obj.(*corev1.PersistentVolumeClaim).DeepCopy()
	s.mu.Lock()
	s.PVCGets[pvc.Name]++
	n := s.PVCGets[pvc.Name]
	mode := s.modes[pvc.Name]
	hook := s.OnPVCGet
	s.mu.Unlock()
	s.Clock.Advance(s.Tick)
	if pvc.Status.Capacity == nil {
		pvc.Status.Capacity = corev1.ResourceList{}
	}
	req, cur := pvc.Spec.Resources.Requests[corev1.ResourceStorage], pvc.Status.Capacity[corev1.ResourceStorage]
	if req.Cmp(cur) > 0 {
		switch mode {
		case Online:
			pvc.Status.Capacity[corev1.ResourceStorage] = req
		case FSPending:
			if !hasCond(pvc, corev1.PersistentVolumeClaimFileSystemResizePending) {
				pvc.Status.Conditions = append(pvc.Status.Conditions, corev1.PersistentVolumeClaimCondition{
					Type: corev1.PersistentVolumeClaimFileSystemResizePending, Status: corev1.ConditionTrue,
					LastTransitionTime: metav1.NewTime(s.Clock.Now()),
				})
			}
		case RateCond:
			if !hasCond(pvc, corev1.PersistentVolumeClaimControllerResizeError) {
				pvc.Status.Conditions = append(pvc.Status.Conditions, corev1.PersistentVolumeClaimCondition{
					Type: corev1.PersistentVolumeClaimControllerResizeError, Status: corev1.ConditionTrue, Message: RateMsg,
					LastTransitionTime: metav1.NewTime(s.Clock.Now()),
				})
			}
		}
	}
	if err := s.C.Tracker().Update(gvrPVC, pvc, pvc.Namespace); err != nil {
		return true, nil, err
	}
	if hook != nil {
		hook(pvc.Name, n)
	}
	return true, pvc, nil
}

func hasCond(p *corev1.PersistentVolumeClaim, t corev1.PersistentVolumeClaimConditionType) bool {
	for _, c := range p.Status.Conditions {
		if c.Type == t {
			return true
		}
	}
	return false
}

func (s *Sim) getPod(a k8stesting.Action) (bool, runtime.Object, error) {
	g := a.(k8stesting.GetAction)
	obj, err := s.C.Tracker().Get(gvrPod, g.GetNamespace(), g.GetName())
	if err != nil {
		return true, nil, err
	}
	pod := obj.(*corev1.Pod).DeepCopy()
	s.mu.Lock()
	defer s.mu.Unlock()
	n, ok := s.pend[pod.Name]
	if !ok {
		return true, pod, nil
	}
	if n > 0 {
		s.pend[pod.Name] = n - 1
		return true, pod, nil
	}
	delete(s.pend, pod.Name)
	pod.Status.Conditions = []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionTrue}}
	s.logf("ready:%s", pod.Name)
	if err := s.C.Tracker().Update(gvrPod, pod, pod.Namespace); err != nil {
		return true, nil, err
	}
	return true, pod, nil
}

func (s *Sim) deletePod(a k8stesting.Action) (bool, runtime.Object, error) {
	d := a.(k8stesting.DeleteActionImpl)
	obj, err := s.C.Tracker().Get(gvrPod, d.GetNamespace(), d.GetName())
	if err != nil {
		return true, nil, err
	}
	old := obj.(*corev1.Pod)
	if pre := d.DeleteOptions.Preconditions; pre != nil && pre.UID != nil && *pre.UID != old.UID {
		return true, nil, apierrors.NewConflict(corev1.Resource("pods"), old.Name, fmt.Errorf("uid mismatch"))
	}
	np := old.DeepCopy()
	np.UID = types.UID(string(old.UID) + "-r")
	np.Status.Conditions = []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionFalse}}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.logf("delete:%s", old.Name)
	s.pend[old.Name] = 1
	s.Clock.Advance(time.Second)
	for _, v := range old.Spec.Volumes {
		if v.PersistentVolumeClaim == nil {
			continue
		}
		po, err := s.C.Tracker().Get(gvrPVC, old.Namespace, v.PersistentVolumeClaim.ClaimName)
		if err != nil {
			continue
		}
		pvc := po.(*corev1.PersistentVolumeClaim).DeepCopy()
		pvc.Status.Capacity = corev1.ResourceList{corev1.ResourceStorage: pvc.Spec.Resources.Requests[corev1.ResourceStorage]}
		pvc.Status.Conditions = nil
		_ = s.C.Tracker().Update(gvrPVC, pvc, pvc.Namespace)
	}
	if err := s.C.Tracker().Update(gvrPod, np, np.Namespace); err != nil {
		return true, nil, err
	}
	return true, nil, nil
}

func (s *Sim) deleteSTS(a k8stesting.Action) (bool, runtime.Object, error) {
	d := a.(k8stesting.DeleteActionImpl)
	obj, err := s.C.Tracker().Get(gvrSTS, d.GetNamespace(), d.GetName())
	if err != nil {
		return true, nil, err
	}
	m := obj.(metav1.Object)
	if pre := d.DeleteOptions.Preconditions; pre != nil {
		if pre.UID != nil && *pre.UID != m.GetUID() || pre.ResourceVersion != nil && *pre.ResourceVersion != m.GetResourceVersion() {
			return true, nil, apierrors.NewConflict(gvrSTS.GroupResource(), m.GetName(), fmt.Errorf("precondition failed"))
		}
	}
	return false, nil, nil
}

func (s *Sim) updateLease(a k8stesting.Action) (bool, runtime.Object, error) {
	u := a.(k8stesting.UpdateAction)
	in := u.GetObject().(metav1.Object)
	obj, err := s.C.Tracker().Get(gvrLease, u.GetNamespace(), in.GetName())
	if err != nil {
		return true, nil, err
	}
	cur := obj.(metav1.Object)
	if in.GetResourceVersion() != cur.GetResourceVersion() {
		return true, nil, apierrors.NewConflict(gvrLease.GroupResource(), in.GetName(), fmt.Errorf("stale"))
	}
	n, _ := strconv.Atoi(cur.GetResourceVersion())
	in.SetResourceVersion(strconv.Itoa(n + 1))
	return false, nil, nil
}
