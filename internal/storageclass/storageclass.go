package storageclass

import (
	"context"
	"log/slog"

	"k8s.io/client-go/kubernetes"
)

type Verdict string

const (
	Yes     Verdict = "Yes"
	No      Verdict = "No"
	Unknown Verdict = "Unknown"
)

type Checker interface {
	Expandable(ctx context.Context, scName string) (Verdict, error)
}

type NoopChecker struct{ Log *slog.Logger }

func (n NoopChecker) Expandable(context.Context, string) (Verdict, error) {
	if n.Log != nil {
		n.Log.Info("storage class expansion check disabled")
	}
	return Unknown, nil
}

// APIChecker is a placeholder and is not wired up.
type APIChecker struct {
	Client kubernetes.Interface
	Log    *slog.Logger
}

func (a APIChecker) Expandable(context.Context, string) (Verdict, error) {
	if a.Log != nil {
		a.Log.Warn("storage class expansion check not implemented")
	}
	return Unknown, nil
}
