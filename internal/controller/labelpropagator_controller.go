/*
Copyright 2025.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

	http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package controller

import (
	"context"
	"maps"
	"strings"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	logf "sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
)

const LABEL_PREFIX = "propagate/"

// LabelPropagatorReconciler reconciles a LabelPropagator object
type LabelPropagatorReconciler struct {
	client.Client
	Scheme *runtime.Scheme
}

// +kubebuilder:rbac:groups=core,resources=labelpropagators,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=core,resources=labelpropagators/status,verbs=get;update;patch
// +kubebuilder:rbac:groups=core,resources=labelpropagators/finalizers,verbs=update

// Reconcile is part of the main kubernetes reconciliation loop which aims to
// move the current state of the cluster closer to the desired state.
//
// NOTE: this reconciler is merely meant to be used for learning purposes. A cleaner approach would be to only watch for namespace changes
// and update all the pods in the namespace if a label was added, modified or removed. However, in this example we can learn
// how to reconcile the main resource based on changes in a secondary resource.
//
// For more details, check Reconcile and its Result here:
// - https://pkg.go.dev/sigs.k8s.io/controller-runtime@v0.21.0/pkg/reconcile
func (r *LabelPropagatorReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	log := logf.FromContext(ctx)

	var pod corev1.Pod
	// req.NamespacedName has the pod to reconcile (main resource)
	if err := r.Get(ctx, req.NamespacedName, &pod); err != nil {
		if apierrors.IsNotFound(err) {
			// pod deleted
			return ctrl.Result{}, nil
		}
		return ctrl.Result{}, err
	}

	var ns corev1.Namespace
	// a types.NamespacedName without Namespace is a cluster-scoped resource
	if err := r.Get(ctx, types.NamespacedName{Name: pod.Namespace}, &ns); err != nil {
		return ctrl.Result{}, err
	}

	// Build set of propagated labels in namespace
	nsPropLabels := make(map[string]string)
	for k, v := range ns.Labels {
		if strings.HasPrefix(k, LABEL_PREFIX) {
			nsPropLabels[k] = v
		}
	}

	if pod.Labels == nil {
		pod.Labels = make(map[string]string)
	}

	// Determine if update is needed
	needsUpdate := false
	needsUpdate = checkForMissingPropagatedLabelsOrUpdatedValues(nsPropLabels, pod)
	if !needsUpdate {
		needsUpdate = checkForExtraPropagatedLabelsNotInNamespace(pod, nsPropLabels)
	}

	if needsUpdate {
		// clean up and then copy, to get rid of dangling labels
		removeAllPropagatedLabelsFromPod(&pod)
		maps.Copy(pod.Labels, nsPropLabels)
		if err := r.Update(ctx, &pod, &client.UpdateOptions{}); err != nil {
			log.Error(err, "Error reconciling "+pod.Name)
		} else {
			log.Info("Labels propagated/removed to pod " + pod.Name)
		}
	}

	return ctrl.Result{}, nil
}

func removeAllPropagatedLabelsFromPod(pod *corev1.Pod) {
	for k := range pod.Labels {
		if strings.HasPrefix(k, LABEL_PREFIX) {
			delete(pod.Labels, k)
		}
	}
}

func checkForExtraPropagatedLabelsNotInNamespace(pod corev1.Pod, nsPropLabels map[string]string) bool {
	for k := range pod.Labels {
		if strings.HasPrefix(k, LABEL_PREFIX) {
			if _, exists := nsPropLabels[k]; !exists {
				return true
			}
		}
	}
	return false
}

func checkForMissingPropagatedLabelsOrUpdatedValues(nsPropLabels map[string]string, pod corev1.Pod) bool {
	for k, v := range nsPropLabels {
		if pod.Labels[k] != v {
			return true
		}
	}
	return false
}

// SetupWithManager sets up the controller with the Manager.
func (r *LabelPropagatorReconciler) SetupWithManager(mgr ctrl.Manager) error {
	return ctrl.NewControllerManagedBy(mgr).
		For(&corev1.Pod{}).
		Named("labelpropagator").
		Watches(
			&corev1.Namespace{},
			handler.EnqueueRequestsFromMapFunc(func(ctx context.Context, obj client.Object) []reconcile.Request {
				ns := obj.(*corev1.Namespace)
				for k := range ns.Labels {
					if strings.HasPrefix(k, LABEL_PREFIX) {
						var podList corev1.PodList
						err := r.List(ctx, &podList, client.InNamespace(ns.Name))
						var requests []reconcile.Request
						if err == nil {
							for _, pod := range podList.Items {
								requests = append(requests, reconcile.Request{
									NamespacedName: types.NamespacedName{
										Name:      pod.Name,
										Namespace: pod.Namespace,
									},
								})
							}
						}
						return requests // we found one label with the desired prefix, let's exit
					}
				}
				return nil
			}),
		).
		Complete(r)
}
