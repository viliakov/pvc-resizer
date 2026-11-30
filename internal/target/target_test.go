package target_test

import (
	"context"
	"testing"

	"k8s.io/client-go/kubernetes/fake"

	"github.com/viliakov/pvc-resizer/internal/target"
	. "github.com/viliakov/pvc-resizer/internal/testutil"
)

func TestLoadIgnoresStaleRevisionAndUnlabelled(t *testing.T) {
	stale := TargetCM("old", "gone", "6", VCTYAML("data", "gp3", "1Gi"))
	cur := TargetCM("kafka-t", "kafka", "7", VCTYAML("data", "gp3", "60Gi"))
	es := TargetCM("es-t", "elasticsearch", "7", VCTYAML("data", "", "50Gi"))
	other := TargetCM("other", "x", "7", VCTYAML("data", "gp3", "1Gi"))
	other.Labels = map[string]string{"observability.suse.com/release-revision": "7"}
	c := fake.NewSimpleClientset(stale, cur, es, other)

	got, err := target.ConfigMapSource{Client: c}.Load(context.Background(), NS, 7)
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 2 || got[0].StatefulSet != "elasticsearch" || got[1].StatefulSet != "kafka" {
		t.Fatalf("got %+v", got)
	}
	if got[0].VCTs[0].StorageClassName != nil {
		t.Errorf("storageClassName should be nil when omitted")
	}
	q := got[1].VCTs[0].Storage
	if q.Cmp(Q("60Gi")) != 0 || *got[1].VCTs[0].StorageClassName != "gp3" {
		t.Errorf("bad parse: %+v", got[1].VCTs[0])
	}
}

func TestLoadRejectsBadAndDuplicate(t *testing.T) {
	tests := map[string][]*struct{}{}
	_ = tests
	bad := map[string]string{
		"missing sts":    "",
		"bad quantity":   "- name: d\n  accessModes: [ReadWriteOnce]\n  storage: lots\n",
		"no access mode": "- name: d\n  storage: 1Gi\n",
		"empty list":     "[]",
		"unknown field":  "- name: d\n  accessModes: [ReadWriteOnce]\n  storage: 1Gi\n  bogus: 1\n",
	}
	for name, vcts := range bad {
		t.Run(name, func(t *testing.T) {
			sts := "kafka"
			if name == "missing sts" {
				sts = ""
			}
			if name == "missing sts" {
				vcts = VCTYAML("d", "gp3", "1Gi")
			}
			c := fake.NewSimpleClientset(TargetCM("t", sts, "1", vcts))
			if _, err := (target.ConfigMapSource{Client: c}).Load(context.Background(), NS, 1); err == nil {
				t.Fatal("expected error")
			}
		})
	}
	t.Run("duplicate statefulset", func(t *testing.T) {
		c := fake.NewSimpleClientset(
			TargetCM("a", "kafka", "1", VCTYAML("d", "gp3", "1Gi")),
			TargetCM("b", "kafka", "1", VCTYAML("d", "gp3", "1Gi")))
		if _, err := (target.ConfigMapSource{Client: c}).Load(context.Background(), NS, 1); err == nil {
			t.Fatal("expected error")
		}
	})
}
