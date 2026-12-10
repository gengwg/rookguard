package engine

import (
	"context"
	"fmt"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/utils/ptr"
)

// SmokeSpec is the new-volume test run after the upgrade. With no storage
// class set it is skipped.
type SmokeSpec struct {
	Namespace          string `json:"namespace,omitempty"`
	RBDStorageClass    string `json:"rbdStorageClass,omitempty"`
	CephFSStorageClass string `json:"cephfsStorageClass,omitempty"`
	Image              string `json:"image,omitempty"`
}

// Smoke creates a PVC per configured storage class, mounts each in a pod that
// writes and reads back a file, and deletes everything again.
func (e *Engine) Smoke(ctx context.Context) error {
	sp := e.Cfg.Smoke
	if sp.RBDStorageClass == "" && sp.CephFSStorageClass == "" {
		return nil
	}
	if sp.Namespace == "" {
		sp.Namespace = "rookguard-system"
	}
	if sp.Image == "" {
		sp.Image = "busybox:1.37"
	}
	kc := e.K.Clientset()
	suffix := fmt.Sprintf("%d", e.now().Unix())
	type vol struct {
		name, class string
		mode        corev1.PersistentVolumeAccessMode
	}
	var vols []vol
	if sp.RBDStorageClass != "" {
		vols = append(vols, vol{"rookguard-smoke-rbd-" + suffix, sp.RBDStorageClass, corev1.ReadWriteOnce})
	}
	if sp.CephFSStorageClass != "" {
		vols = append(vols, vol{"rookguard-smoke-cephfs-" + suffix, sp.CephFSStorageClass, corev1.ReadWriteMany})
	}
	podName := "rookguard-smoke-" + suffix
	defer func() {
		bg := context.Background()
		_ = kc.CoreV1().Pods(sp.Namespace).Delete(bg, podName, metav1.DeleteOptions{GracePeriodSeconds: ptr.To[int64](0)})
		for _, v := range vols {
			_ = kc.CoreV1().PersistentVolumeClaims(sp.Namespace).Delete(bg, v.name, metav1.DeleteOptions{})
		}
	}()

	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: podName, Namespace: sp.Namespace, Labels: map[string]string{"app.kubernetes.io/name": "rookguard-smoke"}},
		Spec: corev1.PodSpec{
			RestartPolicy:   corev1.RestartPolicyNever,
			SecurityContext: &corev1.PodSecurityContext{RunAsNonRoot: ptr.To(true), RunAsUser: ptr.To[int64](65534), FSGroup: ptr.To[int64](65534), SeccompProfile: &corev1.SeccompProfile{Type: corev1.SeccompProfileTypeRuntimeDefault}},
		},
	}
	script := "set -e"
	for i, v := range vols {
		pvc := &corev1.PersistentVolumeClaim{
			ObjectMeta: metav1.ObjectMeta{Name: v.name, Namespace: sp.Namespace},
			Spec: corev1.PersistentVolumeClaimSpec{
				AccessModes:      []corev1.PersistentVolumeAccessMode{v.mode},
				StorageClassName: ptr.To(v.class),
				Resources:        corev1.VolumeResourceRequirements{Requests: corev1.ResourceList{corev1.ResourceStorage: resource.MustParse("1Gi")}},
			},
		}
		if _, err := kc.CoreV1().PersistentVolumeClaims(sp.Namespace).Create(ctx, pvc, metav1.CreateOptions{}); err != nil {
			return fmt.Errorf("smoke test: create PVC %s: %w", v.name, err)
		}
		mnt := fmt.Sprintf("/mnt/v%d", i)
		pod.Spec.Volumes = append(pod.Spec.Volumes, corev1.Volume{Name: fmt.Sprintf("v%d", i), VolumeSource: corev1.VolumeSource{PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: v.name}}})
		script += fmt.Sprintf("; echo rookguard > %s/probe; sync; grep -q rookguard %s/probe", mnt, mnt)
	}
	ctr := corev1.Container{
		Name: "probe", Image: sp.Image, Command: []string{"sh", "-c", script},
		SecurityContext: &corev1.SecurityContext{AllowPrivilegeEscalation: ptr.To(false), ReadOnlyRootFilesystem: ptr.To(true), Capabilities: &corev1.Capabilities{Drop: []corev1.Capability{"ALL"}}},
	}
	for i := range vols {
		ctr.VolumeMounts = append(ctr.VolumeMounts, corev1.VolumeMount{Name: fmt.Sprintf("v%d", i), MountPath: fmt.Sprintf("/mnt/v%d", i)})
	}
	pod.Spec.Containers = []corev1.Container{ctr}
	if _, err := kc.CoreV1().Pods(sp.Namespace).Create(ctx, pod, metav1.CreateOptions{}); err != nil {
		return fmt.Errorf("smoke test: create pod: %w", err)
	}
	deadline := time.Now().Add(5 * time.Minute)
	for time.Now().Before(deadline) {
		p, err := kc.CoreV1().Pods(sp.Namespace).Get(ctx, podName, metav1.GetOptions{})
		if err != nil && !apierrors.IsNotFound(err) {
			return fmt.Errorf("smoke test: %w", err)
		}
		if err == nil {
			switch p.Status.Phase {
			case corev1.PodSucceeded:
				return nil
			case corev1.PodFailed:
				return fmt.Errorf("smoke test pod failed: %s", p.Status.Message)
			}
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(3 * time.Second):
		}
	}
	return fmt.Errorf("smoke test: volumes did not bind, mount and take a write within 5m")
}
