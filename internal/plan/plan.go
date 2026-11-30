package plan

import (
	"fmt"
	"slices"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"

	"github.com/viliakov/pvc-resizer/internal/live"
	"github.com/viliakov/pvc-resizer/internal/target"
)

type Mode string

const (
	ModeUpgrade    Mode = "upgrade"
	ModeRollback   Mode = "rollback"
	ModeController Mode = "controller"
)

const (
	ReasonShrink             = "VolumeShrinkNotSupported"
	ReasonTemplateChange     = "UnsupportedTemplateChange"
	ReasonVolumeLarger       = "VolumeLargerThanDesired"
	ReasonTemplateSmallerPVC = "TemplateSmallerThanPVC"
)

type Finding struct {
	Kind    string
	Name    string
	Reason  string
	Message string
}

type PVCExpand struct {
	Name    string
	VCT     string
	Ordinal int
	From    resource.Quantity
	To      resource.Quantity
}

type TemplateChange struct {
	VCT  string
	From resource.Quantity
	To   resource.Quantity
}

type Item struct {
	StatefulSet     string
	Expand          []PVCExpand
	Recreate        bool
	TemplateChanges []TemplateChange
}

type Plan struct {
	Items    []Item
	Failures []Finding
	Warnings []Finding
}

func (p Plan) HasChanges() bool { return len(p.Items) > 0 }

type Planner interface {
	Plan(ts []target.Target, ls live.State, m Mode) Plan
}

type Default struct{}

func (Default) Plan(ts []target.Target, ls live.State, m Mode) Plan { return Build(ts, ls, m) }

func Build(ts []target.Target, ls live.State, m Mode) Plan {
	var p Plan
	for _, t := range ts {
		item := Item{StatefulSet: t.StatefulSet}
		sts := ls.StatefulSets[t.StatefulSet]
		for _, v := range t.VCTs {
			planVCT(&p, &item, t.StatefulSet, v, sts, ls, m)
		}
		if len(item.Expand) > 0 || item.Recreate {
			p.Items = append(p.Items, item)
		}
	}
	return p
}

func liveTemplate(sts *appsv1.StatefulSet, name string) *corev1.PersistentVolumeClaim {
	if sts == nil {
		return nil
	}
	for i := range sts.Spec.VolumeClaimTemplates {
		if sts.Spec.VolumeClaimTemplates[i].Name == name {
			return &sts.Spec.VolumeClaimTemplates[i]
		}
	}
	return nil
}

func requested(pvc *corev1.PersistentVolumeClaim) resource.Quantity {
	return pvc.Spec.Resources.Requests[corev1.ResourceStorage]
}

func derefSC(s *string) string {
	if s == nil {
		return ""
	}
	return *s
}

func sameModes(a, b []corev1.PersistentVolumeAccessMode) bool {
	x, y := slices.Clone(a), slices.Clone(b)
	slices.Sort(x)
	slices.Sort(y)
	return slices.Equal(x, y)
}

func planVCT(p *Plan, item *Item, stsName string, v target.VCT, sts *appsv1.StatefulSet, ls live.State, m Mode) {
	claims := ls.ClaimsFor(v.Name, stsName)
	desired := v.Storage
	stsRef := func(reason, msg string) Finding {
		return Finding{Kind: "StatefulSet", Name: stsName, Reason: reason, Message: msg}
	}

	for _, c := range claims {
		reqd := requested(c.PVC)
		if reqd.Cmp(desired) > 0 {
			p.Warnings = append(p.Warnings, Finding{
				Kind: "PersistentVolumeClaim", Name: c.PVC.Name, Reason: ReasonVolumeLarger,
				Message: fmt.Sprintf("PVC requests %s, larger than desired %s; it is left as is", reqd.String(), desired.String()),
			})
		}
	}

	expandBelow := func() {
		for _, c := range claims {
			if cur := requested(c.PVC); cur.Cmp(desired) < 0 {
				item.Expand = append(item.Expand, PVCExpand{
					Name: c.PVC.Name, VCT: v.Name, Ordinal: c.Ordinal, From: cur.DeepCopy(), To: desired.DeepCopy(),
				})
			}
		}
	}

	if sts == nil {
		if m != ModeRollback {
			expandBelow()
		}
		return
	}

	tmpl := liveTemplate(sts, v.Name)
	if tmpl == nil {
		p.Failures = append(p.Failures, stsRef(ReasonTemplateChange,
			fmt.Sprintf("volumeClaimTemplate %q is not in the live StatefulSet; adding or removing volumeClaimTemplates is not supported", v.Name)))
		return
	}
	if derefSC(tmpl.Spec.StorageClassName) != derefSC(v.StorageClassName) {
		p.Failures = append(p.Failures, stsRef(ReasonTemplateChange,
			fmt.Sprintf("volumeClaimTemplate %q: storageClassName change %q -> %q is not supported",
				v.Name, derefSC(tmpl.Spec.StorageClassName), derefSC(v.StorageClassName))))
		return
	}
	if !sameModes(tmpl.Spec.AccessModes, v.AccessModes) {
		p.Failures = append(p.Failures, stsRef(ReasonTemplateChange,
			fmt.Sprintf("volumeClaimTemplate %q: accessModes change %v -> %v is not supported",
				v.Name, tmpl.Spec.AccessModes, v.AccessModes)))
		return
	}

	cur := requested(tmpl)
	cmp := desired.Cmp(cur)

	if m == ModeRollback {
		if cmp != 0 {
			item.Recreate = true
			item.TemplateChanges = append(item.TemplateChanges, TemplateChange{VCT: v.Name, From: cur.DeepCopy(), To: desired.DeepCopy()})
			p.Warnings = append(p.Warnings, stsRef(ReasonTemplateSmallerPVC,
				fmt.Sprintf("volumeClaimTemplate %q: template %s is recreated as %s; existing PVCs are not shrunk", v.Name, cur.String(), desired.String())))
		}
		return
	}

	switch {
	case cmp < 0:
		p.Failures = append(p.Failures, stsRef(ReasonShrink,
			fmt.Sprintf("volumeClaimTemplate %q: desired %s is smaller than the live template %s; shrinking is not supported",
				v.Name, desired.String(), cur.String())))
	case cmp == 0:
		expandBelow()
	default:
		item.Recreate = true
		item.TemplateChanges = append(item.TemplateChanges, TemplateChange{VCT: v.Name, From: cur.DeepCopy(), To: desired.DeepCopy()})
		expandBelow()
	}
}
