package controller

import (
	operatorsv1alpha1 "github.com/AntonioMartinezFernandez/remote-nats-agent/operator/api/v1alpha1"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/predicate"
	"sigs.k8s.io/controller-runtime/pkg/source"
)

// SetupWithManager sets up the controller with the Manager.
func (r *MachineReconciler) SetupWithManager(mgr ctrl.Manager) error {
	return ctrl.NewControllerManagedBy(mgr).
		Named("MachineController").
		WatchesRawSource(
			source.Kind(
				mgr.GetCache(),
				&operatorsv1alpha1.Machine{},
				&handler.TypedEnqueueRequestForObject[*operatorsv1alpha1.Machine]{},
				r.predicates(),
			)).
		Complete(r)
}

func (r *MachineReconciler) predicates() predicate.TypedPredicate[*operatorsv1alpha1.Machine] {
	return predicate.TypedFuncs[*operatorsv1alpha1.Machine]{
		CreateFunc: func(e event.TypedCreateEvent[*operatorsv1alpha1.Machine]) bool {
			return true
		},
		DeleteFunc: func(e event.TypedDeleteEvent[*operatorsv1alpha1.Machine]) bool {
			return true // We want to handle delete events for Machine
		},
		UpdateFunc: func(e event.TypedUpdateEvent[*operatorsv1alpha1.Machine]) bool {
			if e.ObjectNew.GetDeletionTimestamp() != nil {
				return true
			}

			return e.ObjectOld.Spec != e.ObjectNew.Spec
		},
		GenericFunc: func(e event.TypedGenericEvent[*operatorsv1alpha1.Machine]) bool {
			return false
		},
	}
}
