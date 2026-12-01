package testutil

import (
	"fmt"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
)

const NS = "ns"

func Q(s string) resource.Quantity { return resource.MustParse(s) }

func Ptr[T any](v T) *T { return &v }

func STS(name, vct, size, sc string, modes ...corev1.PersistentVolumeAccessMode) *appsv1.StatefulSet {
	if len(modes) == 0 {
		modes = []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce}
	}
	return &appsv1.StatefulSet{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: NS, UID: "uid-" + "sts", ResourceVersion: "1"},
		Spec: appsv1.StatefulSetSpec{
			VolumeClaimTemplates: []corev1.PersistentVolumeClaim{{
				ObjectMeta: metav1.ObjectMeta{Name: vct},
				Spec: corev1.PersistentVolumeClaimSpec{
					StorageClassName: Ptr(sc),
					AccessModes:      modes,
					Resources:        corev1.VolumeResourceRequirements{Requests: corev1.ResourceList{corev1.ResourceStorage: Q(size)}},
				},
			}},
		},
	}
}

func PVC(vct, sts string, ordinal int, size string) *corev1.PersistentVolumeClaim {
	return &corev1.PersistentVolumeClaim{
		ObjectMeta: metav1.ObjectMeta{Name: fmt.Sprintf("%s-%s-%d", vct, sts, ordinal), Namespace: NS},
		Spec: corev1.PersistentVolumeClaimSpec{
			StorageClassName: Ptr("gp3"),
			Resources:        corev1.VolumeResourceRequirements{Requests: corev1.ResourceList{corev1.ResourceStorage: Q(size)}},
		},
		Status: corev1.PersistentVolumeClaimStatus{
			Phase:    corev1.ClaimBound,
			Capacity: corev1.ResourceList{corev1.ResourceStorage: Q(size)},
		},
	}
}

func TargetCM(name, sts, revision, vcts string) *corev1.ConfigMap {
	return &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{
			Name: name, Namespace: NS,
			Labels: map[string]string{
				"observability.suse.com/volume-resizer-target": "true",
				"observability.suse.com/release-revision":      revision,
			},
		},
		Data: map[string]string{"statefulset": sts, "volumeClaimTemplates": vcts},
	}
}

func VCTYAML(name, sc, size string) string {
	s := "- name: " + name + "\n"
	if sc != "" {
		s += "  storageClassName: " + sc + "\n"
	}
	return s + "  accessModes: [ReadWriteOnce]\n  storage: " + size + "\n"
}

func Pod(sts string, ordinal int, vct string) *corev1.Pod {
	name := fmt.Sprintf("%s-%d", sts, ordinal)
	return &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: NS, UID: types.UID("uid-" + name)},
		Spec: corev1.PodSpec{Volumes: []corev1.Volume{{
			Name: "data",
			VolumeSource: corev1.VolumeSource{PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{
				ClaimName: fmt.Sprintf("%s-%s-%d", vct, sts, ordinal),
			}},
		}}},
		Status: corev1.PodStatus{
			Phase:      corev1.PodRunning,
			Conditions: []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionTrue}},
		},
	}
}
