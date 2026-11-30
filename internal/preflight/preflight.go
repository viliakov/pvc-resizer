package preflight

import (
	"context"
	"fmt"
	"regexp"
	"strings"

	corev1 "k8s.io/api/core/v1"

	"github.com/viliakov/pvc-resizer/internal/live"
	"github.com/viliakov/pvc-resizer/internal/plan"
	"github.com/viliakov/pvc-resizer/internal/storageclass"
	"github.com/viliakov/pvc-resizer/internal/target"
)

const (
	ReasonNotBound      = "PVCNotBound"
	ReasonRateLimited   = "VolumeResizeRateLimited"
	ReasonNotExpandable = "StorageClassNotExpandable"
)

var rateLimit = regexp.MustCompile(`VolumeModificationRateExceeded|6 hours`)

func Check(ctx context.Context, p plan.Plan, ts []target.Target, ls live.State, sc storageclass.Checker) ([]plan.Finding, error) {
	failures := append([]plan.Finding(nil), p.Failures...)
	scByVCT := map[string]*string{}
	for _, t := range ts {
		for _, v := range t.VCTs {
			scByVCT[t.StatefulSet+"/"+v.Name] = v.StorageClassName
		}
	}
	checked := map[string]storageclass.Verdict{}
	for _, it := range p.Items {
		for _, e := range it.Expand {
			pvc := ls.PVCs[e.Name]
			if pvc == nil {
				continue
			}
			if pvc.Status.Phase != corev1.ClaimBound {
				failures = append(failures, plan.Finding{
					Kind: "PersistentVolumeClaim", Name: e.Name, Reason: ReasonNotBound,
					Message: fmt.Sprintf("PVC is %q, expected Bound", pvc.Status.Phase),
				})
				continue
			}
			if msg := rateLimitMessage(pvc); msg != "" {
				failures = append(failures, plan.Finding{
					Kind: "PersistentVolumeClaim", Name: e.Name, Reason: ReasonRateLimited,
					Message: "recent volume modification error: " + msg,
				})
			}
			name := scName(pvc, scByVCT[it.StatefulSet+"/"+e.VCT])
			if name == "" || sc == nil {
				continue
			}
			v, ok := checked[name]
			if !ok {
				var err error
				if v, err = sc.Expandable(ctx, name); err != nil {
					return nil, fmt.Errorf("check storage class %q: %w", name, err)
				}
				checked[name] = v
			}
			if v == storageclass.No {
				failures = append(failures, plan.Finding{
					Kind: "PersistentVolumeClaim", Name: e.Name, Reason: ReasonNotExpandable,
					Message: fmt.Sprintf("storage class %q does not allow volume expansion", name),
				})
			}
		}
	}
	return failures, nil
}

func scName(pvc *corev1.PersistentVolumeClaim, fromTarget *string) string {
	if pvc.Spec.StorageClassName != nil {
		return *pvc.Spec.StorageClassName
	}
	if fromTarget != nil {
		return *fromTarget
	}
	return ""
}

func rateLimitMessage(pvc *corev1.PersistentVolumeClaim) string {
	for _, c := range pvc.Status.Conditions {
		if c.Type == corev1.PersistentVolumeClaimControllerResizeError && rateLimit.MatchString(c.Message) {
			return strings.TrimSpace(c.Message)
		}
	}
	return ""
}
