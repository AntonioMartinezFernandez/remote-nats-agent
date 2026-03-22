/*
Copyright 2026.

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

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/utils/clock"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	"sigs.k8s.io/controller-runtime/pkg/log"

	"github.com/AntonioMartinezFernandez/remote-nats-agent/operator/api/v1alpha1"
	transceiver "github.com/AntonioMartinezFernandez/remote-nats-agent/operator/internal/transceiver"
)

const (
	machineOperatorFinalizer = "operators.antonio.cloud/machine"
)

// MachineReconciler reconciles a Machine object
type MachineReconciler struct {
	client.Client
	Scheme *runtime.Scheme
	Clock  clock.Clock

	ControllerTransceiver transceiver.ControllerTransceiver
}

// +kubebuilder:rbac:groups=operators.operator.antonio.cloud,resources=machines,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=operators.operator.antonio.cloud,resources=machines/status,verbs=get;update;patch
// +kubebuilder:rbac:groups=operators.operator.antonio.cloud,resources=machines/finalizers,verbs=update

// Reconcile is part of the main kubernetes reconciliation loop which aims to
// move the current state of the cluster closer to the desired state.
// TODO(user): Modify the Reconcile function to compare the state specified by
// the Machine object against the actual cluster state, and then
// perform operations to make the cluster state reflect the state specified by
// the user.
//
// For more details, check Reconcile and its Result here:
// - https://pkg.go.dev/sigs.k8s.io/controller-runtime@v0.19.1/pkg/reconcile
func (r *MachineReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	l := log.FromContext(ctx)

	// Fetch the Machine instance
	machine := &v1alpha1.Machine{}
	err := r.Client.Get(ctx, req.NamespacedName, machine)
	if err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}

	// Check if the Machine instance is marked to be deleted, and if so, handle the finalizer
	if machine.GetDeletionTimestamp() != nil {
		err := r.finalizeAndDelete(ctx, machine)
		if err != nil {
			return ctrl.Result{}, fmt.Errorf("finalizing machine: %w", err)
		}
		return ctrl.Result{}, nil
	}

	// Add finalizer to the Machine instance if it doesn't have it already
	if controllerutil.AddFinalizer(machine, machineOperatorFinalizer) {
		if err := r.Client.Update(ctx, machine); err != nil {
			l.Error(
				err,
				"unable to update machine with finalizer",
				"name", machine.Name,
			)
			return ctrl.Result{}, fmt.Errorf("adding finalizer: %w", err)
		}

		return ctrl.Result{Requeue: true}, nil
	}

	// TODO: Implement the logic to ensure the actual state of the cluster matches the desired state specified by the Machine instance
	// 1. Publish the MachineSpec to the `machines.[machineName(UUID)].specs` stream whenever the MachineSpec is updated
	serializedSpecs, err := machine.Spec.Serialize()
	if err != nil {
		l.Error(
			err,
			"unable to serialize machine spec",
		)
		return ctrl.Result{}, fmt.Errorf("serializing machine spec: %w", err)
	}
	if err := r.ControllerTransceiver.SendSpecs(ctx, machine.Name, serializedSpecs); err != nil {
		l.Error(
			err,
			"unable to send machine specs",
		)
		return ctrl.Result{}, fmt.Errorf("sending machine specs: %w", err)
	}
	// 2. Update the Machine status.SpecsPublishedAt field with the timestamp of the last time the MachineSpec was published to the NATS stream
	machine.Status.SpecsPublishedAt = metav1.Time{Time: r.Clock.Now()}
	if err := r.Client.Status().Update(ctx, machine); err != nil {
		l.Error(
			err,
			"unable to update machine status",
		)
		return ctrl.Result{}, fmt.Errorf("updating machine status: %w", err)
	}

	l.Info("machine reconciled")

	return ctrl.Result{}, nil
}

func (r *MachineReconciler) finalizeAndDelete(ctx context.Context, machine *v1alpha1.Machine) error {
	l := log.FromContext(ctx)
	l.Info("deleting machine")

	// TODO: Perform any necessary cleanup here before the Machine is deleted

	// Remove the finalizer to allow the Machine to be deleted
	if controllerutil.RemoveFinalizer(machine, machineOperatorFinalizer) {
		if err := r.Client.Update(ctx, machine); err != nil {
			l.Error(
				err,
				"unable to remove finalizer from machine",
				"name", machine.Name,
			)
			return fmt.Errorf("removing finalizer: %w", err)
		}
	}

	l.Info("machine deleted")

	return nil
}
