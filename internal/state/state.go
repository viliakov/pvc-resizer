package state

import (
	"time"

	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

const Prefix = "volume-resizer.observability.suse.com/"

const (
	KeyPhase         = Prefix + "phase"
	KeyDesired       = Prefix + "desired"
	KeyRunID         = Prefix + "run-id"
	KeyRequestedSize = Prefix + "requested-size"
	KeyRequestedAt   = Prefix + "requested-at"
	KeyRestartedAt   = Prefix + "restarted-at"
)

type Phase string

const (
	PhaseExpanding  Phase = "Expanding"
	PhaseRecreating Phase = "Recreating"
)

func set(o metav1.Object, key, val string) {
	a := o.GetAnnotations()
	if a == nil {
		a = map[string]string{}
	}
	a[key] = val
	o.SetAnnotations(a)
}

func getTime(o metav1.Object, key string) (time.Time, bool) {
	v, ok := o.GetAnnotations()[key]
	if !ok {
		return time.Time{}, false
	}
	t, err := time.Parse(time.RFC3339, v)
	if err != nil {
		return time.Time{}, false
	}
	return t, true
}

func SetStatefulSet(o metav1.Object, phase Phase, desired resource.Quantity, runID string) {
	set(o, KeyPhase, string(phase))
	set(o, KeyDesired, desired.String())
	set(o, KeyRunID, runID)
}

func GetPhase(o metav1.Object) (Phase, bool) {
	v, ok := o.GetAnnotations()[KeyPhase]
	return Phase(v), ok
}

func GetDesired(o metav1.Object) (resource.Quantity, bool) {
	v, ok := o.GetAnnotations()[KeyDesired]
	if !ok {
		return resource.Quantity{}, false
	}
	q, err := resource.ParseQuantity(v)
	if err != nil {
		return resource.Quantity{}, false
	}
	return q, true
}

func GetRunID(o metav1.Object) string { return o.GetAnnotations()[KeyRunID] }

func SetRequested(o metav1.Object, size resource.Quantity, at time.Time) {
	set(o, KeyRequestedSize, size.String())
	set(o, KeyRequestedAt, at.UTC().Format(time.RFC3339))
}

func GetRequestedSize(o metav1.Object) (resource.Quantity, bool) {
	v, ok := o.GetAnnotations()[KeyRequestedSize]
	if !ok {
		return resource.Quantity{}, false
	}
	q, err := resource.ParseQuantity(v)
	if err != nil {
		return resource.Quantity{}, false
	}
	return q, true
}

func GetRequestedAt(o metav1.Object) (time.Time, bool) { return getTime(o, KeyRequestedAt) }

func SetRestarted(o metav1.Object, at time.Time) {
	set(o, KeyRestartedAt, at.UTC().Format(time.RFC3339))
}

func GetRestartedAt(o metav1.Object) (time.Time, bool) { return getTime(o, KeyRestartedAt) }

func RestartedSinceRequest(o metav1.Object) bool {
	req, ok := GetRequestedAt(o)
	if !ok {
		return false
	}
	rst, ok := GetRestartedAt(o)
	return ok && rst.After(req)
}
