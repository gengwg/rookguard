package kube

import (
	"context"
	"fmt"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
)

// Annotations on the operator Deployment that steer a CLI run.
const (
	PauseAnnotation        = "rookguard.io/pause"
	ClearBreakerAnnotation = "rookguard.io/clear-breaker"
)

// OperatorControl reads the pause and clear-breaker annotations.
func (c *Client) OperatorControl(ctx context.Context) (pause, clearBreaker bool, err error) {
	d, err := c.Kube.AppsV1().Deployments(c.T.OperatorNamespace).Get(ctx, c.T.OperatorName, metav1.GetOptions{})
	if err != nil {
		return false, false, err
	}
	_, pause = d.Annotations[PauseAnnotation]
	_, clearBreaker = d.Annotations[ClearBreakerAnnotation]
	return pause, clearBreaker, nil
}

// SetOperatorAnnotation sets (value non-nil) or removes (nil) an annotation.
func (c *Client) SetOperatorAnnotation(ctx context.Context, key string, value *string) error {
	v := "null"
	if value != nil {
		v = fmt.Sprintf("%q", *value)
	}
	patch := fmt.Sprintf(`{"metadata":{"annotations":{%q:%s}}}`, key, v)
	_, err := c.Kube.AppsV1().Deployments(c.T.OperatorNamespace).Patch(ctx, c.T.OperatorName, types.MergePatchType, []byte(patch), metav1.PatchOptions{})
	return err
}

// Stamp is a value for a control annotation: who and when.
func Stamp(who string) *string {
	s := fmt.Sprintf("%s %s", who, time.Now().UTC().Format(time.RFC3339))
	return &s
}
