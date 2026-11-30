package execute

import (
	"context"
	"errors"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
)

type Outcome string

const (
	Done         Outcome = "Done"
	NeedsRestart Outcome = "NeedsRestart"
	Unattached   Outcome = "Unattached"
)

type Executor interface {
	Expand(ctx context.Context, pvc *corev1.PersistentVolumeClaim, size resource.Quantity) error
	AwaitResize(ctx context.Context, pvc *corev1.PersistentVolumeClaim, size resource.Quantity) (Outcome, error)
	RestartPod(ctx context.Context, pod *corev1.Pod) error
	OrphanDelete(ctx context.Context, sts *appsv1.StatefulSet) error
}

var ErrNotImplemented = errors.New("executor not implemented")

// TODO(P3): implement the executor.
type Stub struct{}

func (Stub) Expand(context.Context, *corev1.PersistentVolumeClaim, resource.Quantity) error {
	return ErrNotImplemented
}

func (Stub) AwaitResize(context.Context, *corev1.PersistentVolumeClaim, resource.Quantity) (Outcome, error) {
	return "", ErrNotImplemented
}

func (Stub) RestartPod(context.Context, *corev1.Pod) error { return ErrNotImplemented }

func (Stub) OrphanDelete(context.Context, *appsv1.StatefulSet) error { return ErrNotImplemented }
