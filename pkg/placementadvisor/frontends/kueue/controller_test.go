// Copyright 2026 NVIDIA CORPORATION
// SPDX-License-Identifier: Apache-2.0

package kueue

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	apimeta "k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	"github.com/kai-scheduler/KAI-scheduler/pkg/placementadvisor/core"
)

const (
	testCheck          = "kai"
	testControllerName = "kai.scheduler/kueue-admission"
	testNamespace      = "team-a"
	testPeriod         = 30 * time.Second
)

type scriptedEvaluator struct {
	verdicts    map[string]core.VerdictKind
	evaluations []core.Request
}

func (e *scriptedEvaluator) Evaluate(_ context.Context, req core.Request) (core.Verdict, error) {
	e.evaluations = append(e.evaluations, req)
	verdict := core.Verdict{Kind: e.verdicts[req.ID], SnapshotTime: time.Now()}
	if verdict.Kind == core.NoFit {
		verdict.Reason = "0/2 nodes are available"
	}
	return verdict, nil
}

func admissionCheck(active bool) *unstructured.Unstructured {
	check := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "kueue.x-k8s.io/v1beta2",
		"kind":       "AdmissionCheck",
		"metadata":   map[string]any{"name": testCheck},
		"spec":       map[string]any{"controllerName": testControllerName},
	}}
	if active {
		check.Object["status"] = map[string]any{"conditions": []any{map[string]any{
			"type": "Active", "status": "True", "reason": "Active", "message": "",
			"lastTransitionTime": "2026-12-16T10:00:00Z",
		}}}
	}
	return check
}

func pendingWorkload(name string, priority int64, created time.Time, state string, conditions ...string) *unstructured.Unstructured {
	conditionList := []any{}
	for _, condition := range conditions {
		conditionList = append(conditionList, map[string]any{
			"type": condition, "status": "True", "reason": condition, "message": "",
			"lastTransitionTime": created.UTC().Format(time.RFC3339),
		})
	}
	return &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "kueue.x-k8s.io/v1beta2",
		"kind":       "Workload",
		"metadata": map[string]any{
			"name": name, "namespace": testNamespace, "uid": "uid-" + name,
			"creationTimestamp": created.UTC().Format(time.RFC3339),
		},
		"spec": map[string]any{
			"priority": priority,
			"podSets": []any{map[string]any{
				"name": "main", "count": int64(1),
				"template": map[string]any{
					"metadata": map[string]any{"labels": map[string]any{"kai.scheduler/queue": "team-a"}},
					"spec": map[string]any{
						"priorityClassName": "high",
						"containers":        []any{map[string]any{"name": "main", "image": "busybox"}},
					},
				},
			}},
		},
		"status": map[string]any{
			"conditions": conditionList,
			"admissionChecks": []any{map[string]any{
				"name": testCheck, "state": state, "message": "",
				"lastTransitionTime": created.UTC().Format(time.RFC3339),
			}},
		},
	}}
}

func newTestClient(objects ...*unstructured.Unstructured) client.Client {
	k := newKinds("v1beta2")
	mapper := apimeta.NewDefaultRESTMapper(nil)
	mapper.Add(k.workload, apimeta.RESTScopeNamespace)
	mapper.Add(k.admissionCheck, apimeta.RESTScopeRoot)

	builder := fake.NewClientBuilder().WithScheme(runtime.NewScheme()).WithRESTMapper(mapper)
	for _, obj := range objects {
		builder = builder.WithObjects(obj).WithStatusSubresource(obj)
	}
	return builder.Build()
}

func newWorkloadReconciler(c client.Client, evaluator core.Evaluator, allowEvictions bool) *workloadReconciler {
	return &workloadReconciler{
		client:    c,
		evaluator: evaluator,
		kinds:     newKinds("v1beta2"),
		options: Options{
			ControllerName: testControllerName,
			APIVersion:     "v1beta2",
			Period:         testPeriod,
			AllowEvictions: allowEvictions,
			SchedulerName:  "kai-scheduler",
			QueueLabelKey:  "kai.scheduler/queue",
		},
	}
}

func reconcileWorkload(t *testing.T, r *workloadReconciler, name string) ctrl.Result {
	t.Helper()
	result, err := r.Reconcile(context.Background(), ctrl.Request{NamespacedName: types.NamespacedName{Namespace: testNamespace, Name: name}})
	require.NoError(t, err)
	return result
}

func getWorkload(t *testing.T, c client.Client, name string) *workload {
	t.Helper()
	obj := newKinds("v1beta2").newObject(newKinds("v1beta2").workload)
	require.NoError(t, c.Get(context.Background(), types.NamespacedName{Namespace: testNamespace, Name: name}, obj))
	wl, err := workloadFromUnstructured(obj)
	require.NoError(t, err)
	return wl
}

func TestReconcileWorkload(t *testing.T) {
	now := time.Now()
	tests := []struct {
		name           string
		verdict        core.VerdictKind
		allowEvictions bool
		expectedState  string
		expectRequeue  bool
	}{
		{name: "free fit is admitted", verdict: core.FitsFree, expectedState: checkStateReady},
		{name: "eviction fit is admitted when evictions are allowed", verdict: core.FitsWithEviction,
			allowEvictions: true, expectedState: checkStateReady},
		{name: "eviction fit waits when evictions are not allowed", verdict: core.FitsWithEviction,
			expectedState: checkStatePending, expectRequeue: true},
		{name: "no fit waits", verdict: core.NoFit, expectedState: checkStatePending, expectRequeue: true},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			evaluator := &scriptedEvaluator{verdicts: map[string]core.VerdictKind{testNamespace + "/train": test.verdict}}
			c := newTestClient(admissionCheck(true), pendingWorkload("train", 1000, now, checkStatePending, conditionQuotaReserved))

			result := reconcileWorkload(t, newWorkloadReconciler(c, evaluator, test.allowEvictions), "train")

			check := getWorkload(t, c, "train").check(testCheck)
			assert.Equal(t, test.expectedState, check.State)
			assert.Contains(t, check.Message, string(test.verdict))
			if test.expectRequeue {
				assert.Equal(t, testPeriod, result.RequeueAfter)
			} else {
				assert.Zero(t, result.RequeueAfter)
			}

			require.Len(t, evaluator.evaluations, 1)
			req := evaluator.evaluations[0]
			assert.Equal(t, "team-a", req.PodGroup.Spec.Queue)
			require.Len(t, req.Pods, 1)
			assert.Equal(t, "kai-scheduler", req.Pods[0].Spec.SchedulerName)
		})
	}
}

func TestReconcileWorkloadSkipsWorkloadsWithoutQuota(t *testing.T) {
	evaluator := &scriptedEvaluator{}
	c := newTestClient(admissionCheck(true), pendingWorkload("train", 1000, time.Now(), checkStatePending))

	result := reconcileWorkload(t, newWorkloadReconciler(c, evaluator, true), "train")

	assert.Empty(t, evaluator.evaluations)
	assert.Zero(t, result.RequeueAfter)
	assert.Equal(t, checkStatePending, getWorkload(t, c, "train").check(testCheck).State)
}

func TestReconcileWorkloadSkipsReadyWorkloads(t *testing.T) {
	evaluator := &scriptedEvaluator{}
	c := newTestClient(admissionCheck(true), pendingWorkload("train", 1000, time.Now(), checkStateReady, conditionQuotaReserved))

	reconcileWorkload(t, newWorkloadReconciler(c, evaluator, true), "train")

	assert.Empty(t, evaluator.evaluations)
}

func TestReconcileWorkloadReportsRenderErrors(t *testing.T) {
	evaluator := &scriptedEvaluator{}
	wl := pendingWorkload("train", 1000, time.Now(), checkStatePending, conditionQuotaReserved)
	unstructured.RemoveNestedField(wl.Object, "spec", "podSets")
	c := newTestClient(admissionCheck(true), wl)

	result := reconcileWorkload(t, newWorkloadReconciler(c, evaluator, true), "train")

	assert.Empty(t, evaluator.evaluations)
	assert.Equal(t, testPeriod, result.RequeueAfter)
	assert.Contains(t, getWorkload(t, c, "train").check(testCheck).Message, "no pod sets")
}

func TestReconcileAdmissionCheckActivates(t *testing.T) {
	c := newTestClient(admissionCheck(false))
	r := &checkReconciler{client: c, kinds: newKinds("v1beta2"), options: Options{ControllerName: testControllerName}}

	_, err := r.Reconcile(context.Background(), ctrl.Request{NamespacedName: types.NamespacedName{Name: testCheck}})
	require.NoError(t, err)

	check := newKinds("v1beta2").newObject(newKinds("v1beta2").admissionCheck)
	require.NoError(t, c.Get(context.Background(), types.NamespacedName{Name: testCheck}, check))
	conditions, err := conditionsOf(check)
	require.NoError(t, err)
	require.Len(t, conditions, 1)
	assert.Equal(t, metav1.ConditionTrue, conditions[0].Status)
}
