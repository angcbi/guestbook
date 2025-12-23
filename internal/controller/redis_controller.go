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
	"fmt"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	v1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/record"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/log"

	webappv1 "github.com/user/guestbook/api/v1"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
)

// RedisReconciler reconciles a Redis object
type RedisReconciler struct {
	client.Client
	Scheme   *runtime.Scheme
	Recorder record.EventRecorder
}

const redisFinalizer = "webapp.my.domain/finalizer"

// +kubebuilder:rbac:groups=webapp.my.domain,resources=redis,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=webapp.my.domain,resources=redis/status,verbs=get;update;patch
// +kubebuilder:rbac:groups=webapp.my.domain,resources=redis/finalizers,verbs=update

// +kubebuilder:rbac:groups=apps,resources=deployments;statefulsets;daemonsets,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups="",resources=events,verbs=create;patch

// Reconcile is part of the main kubernetes reconciliation loop which aims to
// move the current state of the cluster closer to the desired state.
// TODO(user): Modify the Reconcile function to compare the state specified by
// the Redis object against the actual cluster state, and then
// perform operations to make the cluster state reflect the state specified by
// the user.
//
// For more details, check Reconcile and its Result here:
// - https://pkg.go.dev/sigs.k8s.io/controller-runtime@v0.20.0/pkg/reconcile
func (r *RedisReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	logger := log.FromContext(ctx)
	logger.Info("Starting Reconcile", "Namespace", req.Namespace, "Name", req.Name)

	instance := &webappv1.Redis{}

	err := r.Get(ctx, req.NamespacedName, instance)
	if err != nil {
		logger.Info("not found")
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	logger.Info("Fetched Redis Instance", "ResourceVersion", instance.ResourceVersion, "Generation", instance.Generation)

	if instance.DeletionTimestamp.IsZero() {
		if !controllerutil.ContainsFinalizer(instance, redisFinalizer) {
			controllerutil.AddFinalizer(instance, redisFinalizer)
			if err := r.Update(ctx, instance); err != nil {
				return ctrl.Result{}, err
			}
		}
	} else {
		if controllerutil.ContainsFinalizer(instance, redisFinalizer) {
			//
			if err := r.deleteExternalResources(instance); err != nil {
				return ctrl.Result{}, err
			}

			controllerutil.RemoveFinalizer(instance, redisFinalizer)
			if err := r.Update(ctx, instance); err != nil {
				return ctrl.Result{}, err
			}
		}

	}

	found := &appsv1.Deployment{}
	err = r.Get(ctx, types.NamespacedName{Name: instance.Name + "-deployment", Namespace: instance.Namespace}, found)

	if err != nil && errors.IsNotFound(err) {
		dep := r.deploymentForRedis(instance)
		logger.Info("Creating a new Deployment", "Namespace", dep.Namespace, "Name", dep.Name)
		err = r.Create(ctx, dep)
		if err != nil {
			r.Recorder.Event(instance, "Warning", "CreationFailed",
				fmt.Sprintf("Failed to create Deployment for %s/%s", instance.Namespace, instance.Name))
			return ctrl.Result{}, err
		}
		r.Recorder.Event(instance, "Normal", "Created", "Child Deployment created successfully")
		return ctrl.Result{}, nil
	} else if err == nil {
		// Fetch latest instance before updating status to avoid conflict
		if err := r.Get(ctx, req.NamespacedName, instance); err != nil {
			logger.Error(err, "failed to re-fetch redis instance for status update")
			return ctrl.Result{}, err
		}

		instance.Status.AvailableReplicas = found.Status.AvailableReplicas
		if instance.Status.AvailableReplicas == instance.Spec.Size {
			instance.Status.Phase = "Running"
		} else {
			instance.Status.Phase = "Pending"
		}
		if err := r.Status().Update(ctx, instance); err != nil {
			logger.Error(err, "failed to update redis status")
			return ctrl.Result{}, err
		}
	}
	size := instance.Spec.Size
	needUpdate := false

	if *found.Spec.Replicas != size {
		logger.Info("Replicas mismatch", "found", *found.Spec.Replicas, "expected", size)
		found.Spec.Replicas = &size
		needUpdate = true
	}

	if found.Spec.Template.Spec.Containers[0].Image != instance.Spec.Image {
		logger.Info("Image mismatch", "found", found.Spec.Template.Spec.Containers[0].Image, "expected", instance.Spec.Image)
		found.Spec.Template.Spec.Containers[0].Image = instance.Spec.Image
		needUpdate = true
	}

	if needUpdate {
		// Fetch latest version to avoid conflict
		if err := r.Get(ctx, types.NamespacedName{Name: found.Name, Namespace: found.Namespace}, found); err != nil {
			logger.Error(err, "failed to get latest deployment")
			return ctrl.Result{}, err
		}
		// Re-apply changes to the latest version
		found.Spec.Replicas = &size
		found.Spec.Template.Spec.Containers[0].Image = instance.Spec.Image

		logger.Info("Updating Deployment", "Namespace", found.Namespace, "Name", found.Name)
		err = r.Update(ctx, found)
		if err != nil {
			logger.Error(err, "update error")
			return ctrl.Result{}, err
		}
		r.Recorder.Event(instance, "Normal", "Updated", "Child Deployment updated successfully")
	}

	return ctrl.Result{}, nil
}

// SetupWithManager sets up the controller with the Manager.
func (r *RedisReconciler) SetupWithManager(mgr ctrl.Manager) error {
	return ctrl.NewControllerManagedBy(mgr).
		For(&webappv1.Redis{}).
		Owns(&appsv1.Deployment{}).
		Owns(&appsv1.StatefulSet{}).
		Owns(&appsv1.DaemonSet{}).
		Named("redis").
		Complete(r)
}

func (r *RedisReconciler) deploymentForRedis(app *webappv1.Redis) *appsv1.Deployment {
	deploy := appsv1.Deployment{
		ObjectMeta: metav1.ObjectMeta{
			Name:      app.Name + "-deployment",
			Namespace: app.Namespace,
		},
		Spec: appsv1.DeploymentSpec{
			Replicas: &app.Spec.Size,
			Selector: &metav1.LabelSelector{
				MatchLabels: map[string]string{"app": app.Name},
			},
			Template: v1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{
					Labels: map[string]string{"app": app.Name},
				},
				Spec: v1.PodSpec{
					Containers: []v1.Container{
						{
							Name:  "redis",
							Image: app.Spec.Image,
							Ports: []v1.ContainerPort{
								{ContainerPort: 6379},
							},
						},
					},
				},
			},
		},
	}
	ctrl.SetControllerReference(app, &deploy, r.Scheme)
	return &deploy
}

func (r *RedisReconciler) deleteExternalResources(redis *webappv1.Redis) error {
	// 实际场景中这里可能是：
	// client.DeleteAliyunRedis(redis.Name)
	time.Sleep(15 * time.Second)
	fmt.Printf("Cleaning up external resources for %s\n", redis.Name)
	return nil
}
