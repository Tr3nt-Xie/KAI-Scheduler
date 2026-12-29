<!--
Copyright 2026 NVIDIA CORPORATION
SPDX-License-Identifier: Apache-2.0
-->

# Placement Advisor

*Status: Draft*

Related: [KEP-4671 Workload API](https://github.com/kubernetes/enhancements/blob/master/keps/sig-scheduling/4671-gang-scheduling/README.md), [KEP-6089 WAS controller APIs](https://github.com/kubernetes/enhancements/tree/master/keps/sig-scheduling/6089-was-controller-apis), [Kueue MultiKueue](https://kueue.sigs.k8s.io/docs/concepts/multikueue/), [Karmada scheduler estimator](https://karmada.io/docs/userguide/scheduling/scheduler-estimator), [Preemption Delay](../preemption-delay/README.md)

## Motivation

Multi-cluster dispatchers (Kueue MultiKueue, Karmada, and dispatchers that users build themselves) choose a worker cluster for a workload before any scheduler in that cluster has seen it.
Today they decide from quota or from coarse capacity summaries, so they can't tell whether KAI would actually place the workload, where, or at what cost in evictions.
As a result, workloads wait in one cluster while another has room, land where they fragment the cluster, or evict work that a different cluster could have avoided.

Only the worker cluster's own scheduler can answer "would this workload be scheduled here, and what would it cost?".
The placement advisor answers that question without side effects, by running a KAI scheduling cycle on a hypothetical workload against the cluster's current state.

The first Kueue admission check POC showed the approach works for MultiKueue.
This design generalizes it into one service with pluggable integrations, so the same engine serves Kueue, Karmada and custom dispatchers.

## Goals / Non-Goals

**Goals**

- Answer, for one hypothetical workload at a time, whether KAI would schedule it in this cluster now: without disrupting other workloads, only by disrupting them, or not at all.
- Never change cluster state other than writing verdicts.
- Integrate with several dispatchers through frontend plugins, each owning both intake and reporting.
- Give accurate verdicts: for the same cluster state, the simulated cycle must behave exactly as the cluster's real KAI scheduler would.

**Non-Goals**

- Choosing between clusters. That stays in the dispatcher.
- Committing a workload: dispatching it to the cluster, removing the hold from a held PodGroup, or un-suspending it. That is the dispatcher's job, and the real KAI scheduler enforces the commit's conditions.
- Accounting for in-flight workloads, that is, workloads the advisor approved whose pods aren't bound yet. An approval doesn't mean the dispatcher picks this cluster, so the advisor can't treat it as committed. A worker cluster is assumed to belong to one dispatching system, and a dispatcher that needs coherence across its own decisions resolves conflicts itself. Locking may be discussed later.
- Batching several hypothetical workloads into one cycle.
- Capacity reservations.

## Background: why advisory is enough

A dispatcher that asks and then acts always works from state that may be stale by the time it acts.
The advisor doesn't try to close that gap.
Instead, the dispatcher commits with a condition, such as "allow preemption: no" (see [Preemption Delay](../preemption-delay/README.md)), and the worker's real scheduler checks the condition at placement time.
A stale verdict then costs a retry, not an unwanted eviction.
Correctness never depends on how fresh the advisor's answer is, which is what lets the advisor stay read-only.

## Architecture

```mermaid
flowchart LR
  subgraph Dispatchers
    direction TB
    MK[MultiKueue]
    CU[Custom dispatcher]
    KA[Karmada]
  end
  subgraph Worker[Each worker cluster]
    direction LR
    subgraph Advisor[Placement advisor]
      direction LR
      subgraph Plugins[Frontend plugins]
        direction TB
        FK["<b>Kueue Workload</b><br/>→ admission check"]
        FH["<b>Held PodGroup</b><br/>→ PodGroup condition"]
        FE["<b>Karmada estimator</b><br/>later, gRPC"]
        FR["<b>Reservation</b><br/>later"]
      end
      Core["<b>Core</b><br/>Snapshot and one KAI cycle per request.<br/>Writes nothing."]
    end
    API[API server]
    KAI["<b>KAI scheduler</b><br/>Places released workloads<br/>and enforces their conditions"]
  end
  MK --> FK
  CU --> FH
  KA -.-> FE
  FK & FH --> Core
  FE & FR -.-> Core
  Core -- reads --> API
  API <-- watch, bind --> KAI
  classDef later stroke-dasharray: 5 5,color:#4b4b4b
  class FE,FR later
```

Dispatchers don't call watch-based frontends directly: MultiKueue creates Workload copies and a custom dispatcher creates held jobs through the API server, and the frontends watch for them.
Frontends report verdicts by writing status through the API server.

The advisor runs once per worker cluster (per scheduling shard), next to the KAI scheduler.
Its multi-cluster role comes from the dispatchers that consume it, not from logic inside it.

### Core

The core owns the snapshot, the shadow scheduling cycle, and the request and verdict types.
It is the POC's `shadow` package:

- The cache is built with a shadow option that suppresses every write: binds, evictions, pipelining, status updates, events and BindRequest cleanup are recorded in memory and dropped.
- The hypothetical PodGroup and pods are added to the snapshot through an overlay on the data lister.
- One full KAI cycle runs with the cluster's real actions and plugins, and the recorded binds and evictions are turned into a verdict.

Each evaluation covers exactly one hypothetical workload.

### Frontends

A frontend connects one dispatcher to the core.
It owns intake (a watch or a request handler), rendering into the core's request type, and reporting the verdict back.
Intake and reporting are paired in practice, so they're one plugin, not two.
Frontends are compiled in, the way scheduler plugins are, and enabled in configuration.
External processes integrate through the network frontends instead of through dynamic loading.

## Core types

The request describes one hypothetical workload, already rendered.
It mirrors what the podgrouper would produce for the real workload.

```go
type Request struct {
    // ID is unique per frontend and stable across re-evaluations of the same workload.
    ID string
    // PodGroup is the group the real workload would get, including queue, priority and subgroups.
    PodGroup *v2alpha2.PodGroup
    // Pods are the pods the real workload would create, linked to PodGroup.
    Pods []*v1.Pod
}
```

Limits on how the workload may be placed are set on the PodGroup itself, for example a [preemption delay](../preemption-delay/README.md).
The shadow cycle and the real scheduler then apply the same rules, and the same setting can serve as the commit condition.

The verdict says whether the workload fits, and whether the fit disrupts other workloads:

```go
type VerdictKind string

const (
    FitsFree         VerdictKind = "FitsFree"
    FitsWithEviction VerdictKind = "FitsWithEviction"
    NoFit            VerdictKind = "NoFit"
)

type Verdict struct {
    Kind VerdictKind
    // Reason explains NoFit, from the scheduler's fit errors.
    Reason string
    // SnapshotTime is when the evaluated snapshot was taken.
    SnapshotTime time.Time
}
```

The core runs one full cycle.
`FitsFree` means the allocate action placed the workload without touching other pods.
`FitsWithEviction` means the placement evicts or moves another pod, through preempt, reclaim or consolidation, which evicts pods and binds them elsewhere.
A frontend decides how to map the verdict onto its dispatcher's API.
For example, the Kueue frontend renders the PodGroup with a preemption delay, so the cycle can't return `FitsWithEviction` until the delay passes, and the frontend admits on either fit.
A custom dispatcher can use the distinction directly, for example to prefer a cluster where the workload fits free and fall back to evictions only when none does.
`Verdict` stays a struct so fields can be added without breaking frontends (see [Follow-up: richer verdicts](#follow-up-richer-verdicts)).

## Frontend interface

```go
type Frontend interface {
    Name() string
    // Setup registers the frontend's reconcilers or servers on mgr.
    Setup(mgr ctrl.Manager, core Evaluator) error
}

type Evaluator interface {
    Evaluate(ctx context.Context, req Request) (Verdict, error)
}
```

The advisor binary builds the core and a controller-runtime manager, then calls `Setup` on every frontend enabled in its configuration, passing each the same `Evaluator`.
The manager starts everything after its caches sync, so no frontend evaluates against an empty snapshot.

The core exposes only `Evaluate`.
Each frontend drives its own evaluations: it decides when to evaluate, renders the request, calls `Evaluate` and reports the verdict.
Shared pieces, such as rendering helpers and the default re-evaluation period, live in a library that frontends use.

- **Watch-based frontends** register reconcilers on the manager and share its informer cache and client. They write status, so they run only on the replica holding the leader lease.
- **Network frontends** add their server to the manager as a runnable and register no reconciler. They may still read the manager's cache, for example to resolve a priority class or a namespace's queue. They write nothing, so they serve on every replica. Each replica has its own core and snapshot, and answers don't need coordination.

## Evaluation loop

A watch-based frontend is an ordinary controller-runtime reconciler.
It evaluates an object when it appears or changes, and requeues every pending object after a fixed period (configurable, default 30s) to follow cluster changes.
Its work queue handles deduplication and rate limiting.
Network frontends call `Evaluate` directly with a deadline.
The core serializes calls from all frontends, so one cycle runs at a time.

The core doesn't order evaluations across frontends.
A worker cluster is assumed to serve one dispatching system, so it normally runs one watch-based frontend.
If several frontends later compete for evaluation time, `Evaluate` can take a priority, or a central queue can be added.

There is no batching and no in-flight accounting, as stated in the non-goals.
Two pending requests can each get `FitsFree` for the same free GPUs, because each is evaluated alone.

## Verdict semantics

A verdict means "if this workload were pending in this cluster now, KAI's next cycle would place it, with or without disrupting other workloads".
That includes competition from workloads already pending in the cluster, the queue's quota and fair share, and the workload's priority and preemptibility.
It is not a free-capacity check.

A verdict is advisory and can be stale.
The real scheduler enforces the commit conditions, and each frontend must give its dispatcher a way to learn that a committed workload didn't place or was evicted later (for Kueue, WaitForPodsReady or a Retry check state).

## Frontends

| Frontend | Intake | Rendering | Report | Phase |
|---|---|---|---|---|
| Kueue Workload | Watches Workloads that carry the KAI admission check | From the Workload's pod sets | Admission check state and message | 1 (POC exists) |
| Held PodGroup | Watches PodGroups marked held | Already rendered by the workload's controller and the podgrouper | PodGroup status condition | 1 |
| Karmada estimator | gRPC `MaxAvailableReplicas` and `MaxAvailableComponentSets` | From the request's component requirements | gRPC response | 2 |
| ProvisioningRequest | Watches ProvisioningRequests of a KAI class | From the referenced PodTemplates and counts | ProvisioningRequest conditions | Candidate |
| Placement explain | On-demand request for an existing workload | From the live PodGroup and pods | Response or report | Future |

### Kueue Workload

This is the POC controller, moved onto the frontend interface.
It renders the PodGroup from the Workload's pod sets, which makes it limited to what those pod sets describe.
The ProvisioningRequest frontend may replace it, since Kueue already creates ProvisioningRequests from Workloads.

### Held PodGroup

The dispatcher copies the real workload into the worker cluster with a hold marker.
The workload's controller creates its pods and the podgrouper creates the real PodGroup, so no rendering is needed and every kind KAI supports works, including Grove.
The real scheduler skips held PodGroups, and the advisor evaluates them.
The dispatcher releases the workload by removing the marker, with the commit conditions set on the same object.

The hold sits on the PodGroup rather than in pod scheduling gates.
Pod gates can only be set at creation, must be removed from every pod, and come back on every pod the controller recreates.
A PodGroup marker is one object to flip and can be set again.

Copying real workloads to several clusters has costs: held pods count against namespace ResourceQuota, Job deadlines start counting, and side objects such as Services and PVCs are created.
Suspended owners with in-memory rendering are a possible later optimization.

### Karmada estimator

The advisor implements Karmada's estimator gRPC service for its member cluster.
The request carries only per-component replicas, resource requests, node constraints, priority class and namespace, so verdicts from this frontend are lower fidelity until Karmada can pass a reference to the full workload.
The response is a count of complete sets that fit without evictions.

### Placement explain

The same engine can explain the placement of an existing pending workload: which action would place it, where, and what blocks it.
This is a debugging use with no dispatcher involved.

## Deployment and configuration

- The KAI operator deploys one advisor per `SchedulingShard`, with the shard's scheduler configuration and the same image version as the scheduler, so the simulated cycle matches the real one.
- Frontends are enabled and configured in the advisor's configuration, for example the Kueue admission check name or the gRPC listen address.
- The advisor's RBAC is read-only on everything except the objects its enabled frontends report to.

## Security

- Network frontends authenticate callers (mTLS, or TokenReview with SubjectAccessReview).
- Verdicts carry no information about other workloads. If a cost is added later, it stays aggregate: names, namespaces and queues of victims are never reported, so the dispatcher learns nothing about other tenants' workloads.

## Relation to other work

- **Upstream Workload API.** The held PodGroup frontend needs two things upstream lacks today: a hold at the PodGroup level and a standard verdict condition. Both could be proposed to SIG Scheduling, so that the frontend's marker and condition become the upstream ones.
- **Reservation proposal.** The advisor doesn't reserve capacity, and the dispatch race is handled by commit conditions rather than reservations.

## Follow-up: richer verdicts

What users need to know about a placement's disruption is still open, so the first version commits only to the verdict kind, a reason and the snapshot time.
These fields were considered and deferred:

- **`PlacedBy`**: the action that placed the workload (allocate, consolidate, reclaim, preempt).
- **`Placement`**: the workload's pods per node, for example to report whether preferred topology constraints were met.
- **`Cost`**: an aggregate of the disruption, such as victim PodGroups, pods and GPUs, and the highest victim priority. A dispatcher choosing among several clusters that each need evictions would need it.
- **Time until evictions are allowed**: how long the workload must wait before its preemption delay allows disruption.

## Open questions

1. Hold marker and verdict field on the PodGroup: names, and how they land in the `api` module.
2. Queue mapping when the workload names no queue: follow the podgrouper's resolution (owner label, pod label, project label, `default-queue`).
3. Re-evaluation period, and whether a cluster-change trigger is needed on top of it.
4. Whether the ProvisioningRequest frontend is good enough to replace the Kueue Workload frontend.

## Implementation plan

1. Move the POC's shadow scheduler into a core package with the `Request` and `Verdict` types above (done: `pkg/placementadvisor/core`).
2. Port the Kueue POC controller onto the frontend interface (done: `pkg/placementadvisor/frontends/kueue`, binary `cmd/placement-advisor`).
3. Add the held PodGroup frontend, with the hold marker behind a feature flag in the scheduler.
4. Add operator support for deploying the advisor per shard.
5. Add the Karmada estimator frontend.
