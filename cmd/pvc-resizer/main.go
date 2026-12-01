package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"strconv"
	"syscall"
	"time"

	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/clientcmd"

	"github.com/viliakov/pvc-resizer/internal/app"
	"github.com/viliakov/pvc-resizer/internal/clock"
	"github.com/viliakov/pvc-resizer/internal/events"
	"github.com/viliakov/pvc-resizer/internal/execute"
	"github.com/viliakov/pvc-resizer/internal/plan"
	"github.com/viliakov/pvc-resizer/internal/storageclass"
	"github.com/viliakov/pvc-resizer/internal/target"
)

var version = "dev"

const deadlineMargin = 30 * time.Second

func main() {
	os.Exit(run(os.Args[1:]))
}

func run(args []string) int {
	if len(args) == 0 {
		fmt.Fprintln(os.Stderr, "usage: pvc-resizer resize|controller|version")
		return 2
	}
	switch args[0] {
	case "version":
		fmt.Println(version)
		return 0
	case "controller":
		fmt.Fprintln(os.Stderr, "controller: not implemented")
		return 1
	case "resize":
		return runResize(args[1:])
	default:
		fmt.Fprintf(os.Stderr, "unknown command %q\n", args[0])
		return 2
	}
}

func envBool(key string) bool {
	b, _ := strconv.ParseBool(os.Getenv(key))
	return b
}

func envDuration(key string, def time.Duration) (time.Duration, error) {
	v := os.Getenv(key)
	if v == "" {
		return def, nil
	}
	if n, err := strconv.Atoi(v); err == nil {
		return time.Duration(n) * time.Second, nil
	}
	d, err := time.ParseDuration(v)
	if err != nil {
		return 0, fmt.Errorf("%s: %w", key, err)
	}
	return d, nil
}

func runResize(args []string) int {
	log := slog.New(slog.NewTextHandler(os.Stderr, nil))

	fs := flag.NewFlagSet("resize", flag.ContinueOnError)
	mode := fs.String("mode", "upgrade", "upgrade|rollback")
	dryRun := fs.Bool("dry-run", envBool("DRY_RUN"), "plan only, make no changes")
	ns := fs.String("namespace", os.Getenv("NAMESPACE"), "namespace of the release")
	rev := fs.String("release-revision", os.Getenv("RELEASE_REVISION"), "Helm release revision")
	scCheck := fs.Bool("storageclass-check", envBool("STORAGECLASS_CHECK"), "check allowVolumeExpansion (not implemented)")
	kubeconfig := fs.String("kubeconfig", "", "path to kubeconfig; defaults to in-cluster, then the standard loading rules")
	fsRestart, err := envDuration("FS_RESTART_AFTER", 120*time.Second)
	if err != nil {
		log.Error("invalid config", "error", err)
		return 2
	}
	deadline, err := envDuration("DEADLINE", 0)
	if err != nil {
		log.Error("invalid config", "error", err)
		return 2
	}
	fs.DurationVar(&fsRestart, "fs-restart-after", fsRestart, "wait for FileSystemResizePending before restarting a pod")
	fs.DurationVar(&deadline, "deadline", deadline, "overall deadline; 0 for none")
	if err := fs.Parse(args); err != nil {
		return 2
	}

	m := plan.Mode(*mode)
	if m != plan.ModeUpgrade && m != plan.ModeRollback {
		log.Error("invalid --mode", "mode", *mode)
		return 2
	}
	if *ns == "" {
		log.Error("namespace is required (NAMESPACE or --namespace)")
		return 2
	}
	revision, err := strconv.Atoi(*rev)
	if err != nil {
		log.Error("RELEASE_REVISION must be an integer", "value", *rev)
		return 2
	}

	client, err := newClient(*kubeconfig)
	if err != nil {
		log.Error("cannot build Kubernetes client", "error", err)
		return 1
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if deadline > 0 {
		budget := deadline - deadlineMargin
		if budget <= 0 {
			budget = deadline
		}
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, budget)
		defer cancel()
	}

	var checker storageclass.Checker = storageclass.NoopChecker{Log: log}
	if *scCheck {
		checker = storageclass.APIChecker{Client: client, Log: log}
	}

	rec := events.NewK8s(client, clock.Real{}, log)
	podName := os.Getenv("POD_NAME")
	if podName == "" {
		podName, _ = os.Hostname()
	}
	cfg := app.Config{
		Namespace: *ns, ReleaseRevision: revision, Mode: m, DryRun: *dryRun,
		StorageClassCheck: *scCheck, FSRestartAfter: fsRestart, Deadline: deadline, PodName: podName,
	}
	var rl *execute.ErrRateLimited
	err = app.Resize(ctx, cfg, app.Deps{
		Client:   client,
		Targets:  target.ConfigMapSource{Client: client},
		Planner:  plan.Default{},
		Checker:  checker,
		Executor: &execute.K8s{Client: client, Clock: clock.Real{}, FSRestartAfter: fsRestart, Recorder: rec, Log: log},
		Recorder: rec,
		Out:      os.Stdout,
		Log:      log,
	})
	switch {
	case err == nil:
		return 0
	case errors.Is(err, app.ErrInterrupted):
		log.Error("interrupted", "error", err)
		return 1
	case errors.As(err, &rl):
		log.Error("volume modification rate limited", "pvc", rl.PVC, "retryAfter", rl.RetryAfter, "error", err)
		return 1
	case errors.Is(err, app.ErrChangesPlanned):
		log.Warn("dry run: volume changes are planned")
		return 1
	default:
		log.Error("resize failed", "error", err)
		return 1
	}
}

func newClient(kubeconfig string) (kubernetes.Interface, error) {
	var cfg *rest.Config
	var err error
	if kubeconfig == "" {
		cfg, err = rest.InClusterConfig()
		if err == nil {
			return kubernetes.NewForConfig(cfg)
		}
	}
	rules := clientcmd.NewDefaultClientConfigLoadingRules()
	rules.ExplicitPath = kubeconfig
	cfg, err = clientcmd.NewNonInteractiveDeferredLoadingClientConfig(rules, &clientcmd.ConfigOverrides{}).ClientConfig()
	if err != nil {
		return nil, err
	}
	return kubernetes.NewForConfig(cfg)
}
