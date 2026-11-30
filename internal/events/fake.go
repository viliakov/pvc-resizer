package events

import (
	"sync"

	corev1 "k8s.io/api/core/v1"
)

type Recorded struct {
	Object  corev1.ObjectReference
	Type    string
	Reason  string
	Message string
}

type Fake struct {
	mu      sync.Mutex
	Events  []Recorded
	Flushes int
}

func (f *Fake) add(obj corev1.ObjectReference, typ, reason, msg string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.Events = append(f.Events, Recorded{obj, typ, reason, msg})
}

func (f *Fake) Normal(obj corev1.ObjectReference, reason, msg string) {
	f.add(obj, corev1.EventTypeNormal, reason, msg)
}

func (f *Fake) Warning(obj corev1.ObjectReference, reason, msg string) {
	f.add(obj, corev1.EventTypeWarning, reason, msg)
}

func (f *Fake) Flush() {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.Flushes++
}

func (f *Fake) Reasons() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make([]string, 0, len(f.Events))
	for _, e := range f.Events {
		out = append(out, e.Reason)
	}
	return out
}
