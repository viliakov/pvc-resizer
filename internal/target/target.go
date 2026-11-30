package target

import (
	"context"
	"fmt"
	"sort"
	"strconv"
	"strings"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"
	"sigs.k8s.io/yaml"
)

const (
	LabelTarget    = "observability.suse.com/volume-resizer-target"
	LabelRevision  = "observability.suse.com/release-revision"
	KeyStatefulSet = "statefulset"
	KeyVCTs        = "volumeClaimTemplates"
)

type VCT struct {
	Name             string
	StorageClassName *string
	AccessModes      []corev1.PersistentVolumeAccessMode
	Storage          resource.Quantity
}

type Target struct {
	ConfigMap   string
	StatefulSet string
	VCTs        []VCT
}

type Source interface {
	Load(ctx context.Context, ns string, revision int) ([]Target, error)
}

type ConfigMapSource struct {
	Client kubernetes.Interface
}

type vctYAML struct {
	Name             string                              `json:"name"`
	StorageClassName *string                             `json:"storageClassName,omitempty"`
	AccessModes      []corev1.PersistentVolumeAccessMode `json:"accessModes"`
	Storage          string                              `json:"storage"`
}

func (s ConfigMapSource) Load(ctx context.Context, ns string, revision int) ([]Target, error) {
	list, err := s.Client.CoreV1().ConfigMaps(ns).List(ctx, metav1.ListOptions{
		LabelSelector: LabelTarget + "=true",
	})
	if err != nil {
		return nil, fmt.Errorf("list target ConfigMaps: %w", err)
	}
	want := strconv.Itoa(revision)
	var out []Target
	seen := map[string]string{}
	for i := range list.Items {
		cm := &list.Items[i]
		if cm.Labels[LabelRevision] != want {
			continue
		}
		t, err := Parse(cm)
		if err != nil {
			return nil, err
		}
		if prev, dup := seen[t.StatefulSet]; dup {
			return nil, fmt.Errorf("StatefulSet %q is targeted by both ConfigMap %q and %q", t.StatefulSet, prev, cm.Name)
		}
		seen[t.StatefulSet] = cm.Name
		out = append(out, t)
	}
	Sort(out)
	return out, nil
}

func Parse(cm *corev1.ConfigMap) (Target, error) {
	sts := strings.TrimSpace(cm.Data[KeyStatefulSet])
	if sts == "" {
		return Target{}, fmt.Errorf("ConfigMap %q: missing data key %q", cm.Name, KeyStatefulSet)
	}
	var raw []vctYAML
	if err := yaml.UnmarshalStrict([]byte(cm.Data[KeyVCTs]), &raw); err != nil {
		return Target{}, fmt.Errorf("ConfigMap %q: parse %s: %w", cm.Name, KeyVCTs, err)
	}
	if len(raw) == 0 {
		return Target{}, fmt.Errorf("ConfigMap %q: %s is empty", cm.Name, KeyVCTs)
	}
	t := Target{ConfigMap: cm.Name, StatefulSet: sts}
	names := map[string]bool{}
	for _, r := range raw {
		if r.Name == "" {
			return Target{}, fmt.Errorf("ConfigMap %q: volumeClaimTemplate without name", cm.Name)
		}
		if names[r.Name] {
			return Target{}, fmt.Errorf("ConfigMap %q: duplicate volumeClaimTemplate %q", cm.Name, r.Name)
		}
		names[r.Name] = true
		if len(r.AccessModes) == 0 {
			return Target{}, fmt.Errorf("ConfigMap %q: volumeClaimTemplate %q has no accessModes", cm.Name, r.Name)
		}
		q, err := resource.ParseQuantity(r.Storage)
		if err != nil {
			return Target{}, fmt.Errorf("ConfigMap %q: volumeClaimTemplate %q storage %q: %w", cm.Name, r.Name, r.Storage, err)
		}
		t.VCTs = append(t.VCTs, VCT{Name: r.Name, StorageClassName: r.StorageClassName, AccessModes: r.AccessModes, Storage: q})
	}
	return t, nil
}

var datastoreOrder = []string{"elasticsearch", "kafka", "zookeeper", "clickhouse", "hbase", "victoria-metrics"}

func rank(sts string) int {
	for i, p := range datastoreOrder {
		if strings.Contains(sts, p) {
			return i
		}
	}
	return len(datastoreOrder)
}

func Sort(ts []Target) {
	sort.SliceStable(ts, func(i, j int) bool {
		ri, rj := rank(ts[i].StatefulSet), rank(ts[j].StatefulSet)
		if ri != rj {
			return ri < rj
		}
		return ts[i].StatefulSet < ts[j].StatefulSet
	})
}
