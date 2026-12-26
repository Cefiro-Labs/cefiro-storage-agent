package kube

import (
	"context"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
)

var corePodGVK = corev1.SchemeGroupVersion.WithKind("Pod")

// podPlacementLister is the list call of a PlacementOnly listing. A page keeps
// its resourceVersion and continue token, and drops the pods once cut.
func (rm *ResourceManager) podPlacementLister(namespace string) func(context.Context, metav1.ListOptions) (*unstructured.UnstructuredList, error) {
	return func(ctx context.Context, opts metav1.ListOptions) (*unstructured.UnstructuredList, error) {
		page, err := rm.typedClient.CoreV1().Pods(namespace).List(ctx, opts)
		if err != nil || page == nil {
			return nil, err
		}
		out := &unstructured.UnstructuredList{Object: map[string]interface{}{"apiVersion": "v1", "kind": "PodList"}, Items: make([]unstructured.Unstructured, len(page.Items))}
		out.SetResourceVersion(page.ResourceVersion)
		out.SetContinue(page.Continue)
		for i := range page.Items {
			out.Items[i] = podPlacement(&page.Items[i])
		}
		return out, nil
	}
}

func podPlacement(p *corev1.Pod) unstructured.Unstructured {
	out := unstructured.Unstructured{Object: map[string]interface{}{"apiVersion": "v1", "kind": "Pod"}}
	out.SetName(p.Name)
	out.SetNamespace(p.Namespace)
	out.SetLabels(p.Labels)
	out.SetDeletionTimestamp(p.DeletionTimestamp)
	if p.Spec.NodeName != "" {
		out.Object["spec"] = map[string]interface{}{"nodeName": p.Spec.NodeName}
	}
	if p.Status.Phase != "" {
		out.Object["status"] = map[string]interface{}{"phase": string(p.Status.Phase)}
	}
	return out
}
