# kube-scheduler-evaluator

The kube-scheduler-evaluator is an evaluation tool for the Kubernetes scheduler.
It can execute defined scenarios against any scheduler and collect metrics.

It primarily has the following features:

- Scenarios can be defined using Go instead of YAML, enabling flexible and easy definition of large-scale and complex scenarios
  - For example, creating a scenario with 1000 nodes and 10,000 jobs can be easily defined using for loops
  - When different parameters are needed per node or job, values can be randomly generated within a specified range or jittered
- Internally manages virtual time, enabling fast scenario execution independent of real time while maintaining temporal consistency
  - For example, a scenario involving 1,000 jobs each taking 3 days to execute can run in seconds
- Multiple execution environments available
  - Since emulating controllers internally, evaluations can be executed with a single binary without preparing a Kubernetes cluster
  - External Kubernetes cluster mode is also available. Lightweight clusters such as kwok and kind can also be used
- Stable execution even for high-load scenarios
  - Robust operation achieved through API server load mitigation and internal instability absorption
  - Sequential processing of node/job creation/deletion events via channels reduces memory usage

## Architecture

![architecture](./docs/images/architecture.png)

kube-scheduler-evaluator emulates controllers internally, enabling evaluations to be executed with a single binary without preparing a Kubernetes cluster. It receives multiple scenarios defined in Go from the user, executes CRUD operations on objects against internal controller while managing virtual time, and simultaneously sends metrics to time-series databases like Victoria Metrics.

## Quick Start

[kube-scheduler-evaluator-reference](https://github.com/pfnet/kube-scheduler-evaluator-reference) enables you to run reference scenarios locally using kube-scheduler-evaluator and docker-compose.

## How to Use

Import kube-scheduler-evaluator as shown below, implement a scenario generator function, and create a program to execute evaluations.
The scenario generator function receives an event channel and sends events to the channel to create or delete nodes and jobs. A ReplicaSet is one task of a job, and ReplicaSets that share a controller's ownerReference are the tasks of one job.
Therefore, users can execute arbitrary scenarios by implementing the scenario generator function.
Use the `WithScenario` function to pass the scenario name, number of executions, scenario generator function, the scenario's run identity (for the transition record, see below), and which scheduler runs it (`definition.KubeSchedulerSpec` with a registry and kube-scheduler options, or `definition.CustomSchedulerSpec` with a `definition.Scheduler` instead of kube-scheduler) to the kube-scheduler-evaluator. Pass `definition.WithAdapters(...)` as an option to give the scenario's runs adapters, which read and write what evaluator does not know (the keys a node has beyond Kubernetes' own resources, the fine-grained shape of a Pod's request, and the allocation of those keys to a bound Pod); `definition/adaptertest.Check` verifies that an adapter keeps the promises evaluator relies on. Pass `definition.WithUnschedulablePolicy(definition.RejectUnschedulable)` to have the scenario's runs reject the Pods that are still unplaced once the scheduler has settled: the task ends (its ReplicaSet and Pod are removed, so it is not created again) and the record gets a `reject` line. Without it (`definition.WaitUnschedulable`), such a Pod keeps waiting and is placed when a node frees up; rejecting is refused in external execution mode. A scenario that passes no adapter reads only what Kubernetes knows: every resource, extended resources included (for example `example.com/slot`), is counted as an integer next to cpu and memory, and the record has no `request_detail`.

A Pod's execution duration (`definition.ExecutionDurationAnnotationKey`) is optional. A Pod with one completes when it elapses; a Pod without one keeps running until the scenario deletes it or the observation ends. The evaluator has no notion of a deadline: it neither reads nor enforces one.

For implementation details, refer to the [kube-scheduler-evaluator-reference](https://github.com/pfnet/kube-scheduler-evaluator-reference).

```go
package main

import (
  "context"
  "os"

  "github.com/pfnet/kube-scheduler-evaluator-reference/scenarios/clusterdata"
  "github.com/pfnet/kube-scheduler-evaluator-reference/scenarios/consts"
  "github.com/pfnet/kube-scheduler-evaluator-reference/scenarios/example"
  "github.com/pfnet/kube-scheduler-evaluator/cmd/evaluator"
  "github.com/pfnet/kube-scheduler-evaluator/pkg/definition"

  appsv1 "k8s.io/api/apps/v1"
  corev1 "k8s.io/api/core/v1"
  "k8s.io/kubernetes/pkg/scheduler"
  "k8s.io/apimachinery/pkg/api/resource"
  metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
  "k8s.io/kubernetes/pkg/scheduler/framework/runtime"
  "k8s.io/utils/ptr"
)

func main() {
  registry := runtime.Registry{
    yourCustomPlugin1.Name: yourCustomPlugin1.New,
    yourCustomPlugin2.Name: yourCustomPlugin2.New,
  }
  profiles, err := loadProfiles("YourKubeSchedulerConfiguration.yaml")
  if err != nil {
    panic(err)
  }
  eval, err := evaluator.New(
    evaluator.WithConfig(
      userID,
      kubeconfigPath,
      etcdPrefix,
      etcdURL,
      false, // disable externalMode
      slogLevel,
      // In internal execution mode, this is where the evaluator writes the transition
      // record (one JSONL file per scenario run). Omit it in external mode, where this
      // record is out of scope.
      evaluator.WithRecordOutputDir(recordOutputDir),
    ),
    evaluator.WithMetricStores(
      definition.NewMetricStore(definition.VictoriaMetrics, victoriaMetricsURL),
    ),
    // scenarioName, iteration, scenarioGenerator, runIdentity, schedulerSpec, options
    // runIdentity identifies each of this scenario's runs in the transition record:
    // the evaluator does not know how the input was produced or how the scheduler
    // profile was configured, so the caller supplies it.
    evaluator.WithScenario(scenarioName1, 3, scenarioGenerator1, runIdentity1, definition.KubeSchedulerSpec{}),  // default-scheduler
    evaluator.WithScenario(scenarioName2, 1, scenarioGenerator2, runIdentity2, definition.KubeSchedulerSpec{
      Registry: registry,
      Options:  []scheduler.Option{scheduler.WithProfiles(profiles...)},
    }),  // your-custom-scheduler
  )
  if err != nil {
    panic(err)
  }
  code := eval.Run(context.Background())
  os.Exit(code)
}

func loadProfiles(path string) ([]schedulerapi.KubeSchedulerProfile, error) {
  // NOTE: Your Implementation to load scheduler profiles from KubeSchedulerConfiguration YAML file
}

func scenarioGenerator1(ch chan<- Event) {
  /*
    Create Nodes
  */
  for range numNode {
    node := &corev1.Node{
      ObjectMeta: metav1.ObjectMeta{
        GenerateName: "node-",
      },
      Status: corev1.NodeStatus{
        Capacity: corev1.ResourceList{
          corev1.ResourceCPU:    resource.MustParse(nodeCPU),
          corev1.ResourceMemory: resource.MustParse(nodeMem),
          corev1.ResourcePods:   resource.MustParse("110"),
          "example.com/slot":    resource.MustParse(nodeSlots),
        },
        Allocatable: corev1.ResourceList{
          corev1.ResourceCPU:    resource.MustParse(nodeCPU),
          corev1.ResourceMemory: resource.MustParse(nodeMem),
          corev1.ResourcePods:   resource.MustParse("110"),
          "example.com/slot":    resource.MustParse(nodeSlots),
        },
      },
    }
    node.SetGroupVersionKind(corev1.SchemeGroupVersion.WithKind("Node")) // NOTE: GVK should be explicitly set for logging
    event := NewEvent(
      EventTypeCreate,
      node,
      interval,
    )
    ch <- event // NOTE: Passing one event to the channel each time it is generated helps reduce memory usage.
  }

  /*
    Create Jobs
  */
  // NOTE: Jobs are immediately marked as Completed by kwok, so use ReplicaSet instead.
  // Preempted Pods are recreated by the ReplicaSet.
  for range numJob {
    podLabels := map[string]string{"app": "example-app"}
    replicaset := &appsv1.ReplicaSet{
      ObjectMeta: metav1.ObjectMeta{
        GenerateName: "job-",
        Namespace:    "default",
      },
      Spec: appsv1.ReplicaSetSpec{
        // NOTE: A ReplicaSet is one task, so keep Replicas at 1. To make a job of several tasks, create several ReplicaSets whose controller ownerReference is the same; a ReplicaSet nothing controls is a job of its own.
        Replicas: ptr.To[int32](1),
        Selector: &metav1.LabelSelector{
          MatchLabels: podLabels,
        },
        Template: corev1.PodTemplateSpec{
          ObjectMeta: metav1.ObjectMeta{
            Labels: podLabels,
            Annotations: map[string]string{
              definition.ExecutionDurationAnnotationKey(userID): execution.String(), // Execution time for the job
            },
          },
          Spec: corev1.PodSpec{
            SchedulerName: schedulerName,
            Containers: []corev1.Container{
              {
                Name:  "example-job",
                Image: "registry.example.com/example-job:1.0",
                Resources: corev1.ResourceRequirements{
                  Requests: corev1.ResourceList{
                    corev1.ResourceCPU:    resource.MustParse(podCPU),
                    corev1.ResourceMemory: resource.MustParse(podMem),
                    "example.com/slot":    resource.MustParse(podSlots),
                  },
                  Limits: corev1.ResourceList{
                    corev1.ResourceCPU:    resource.MustParse(podCPU),
                    corev1.ResourceMemory: resource.MustParse(podMem),
                    "example.com/slot":    resource.MustParse(podSlots),
                  },
                },
              },
            },
          },
        },
      },
    }
    replicaset.SetGroupVersionKind(appsv1.SchemeGroupVersion.WithKind("ReplicaSet"))
    event := definition.NewEvent(
      definition.EventTypeCreate, // EventTypeCreate, EventTypeDelete
      replicaset,
      interval,
    )
    ch <- event
  }
}
```

## Transition record

In internal execution mode, the evaluator writes one JSONL file per scenario
run to the folder given by `evaluator.WithRecordOutputDir`. The first line
identifies the run: the input's identifier, seed and key-values (which the caller
decides and the evaluator copies as given), the evaluator's version (a commit, or the
name of a tag), the caller's commit, the machine, the scheduler and the iteration. Every line after it is one
transition of one mutable state, carrying the virtual time of the event that
caused it and a sequence number that orders transitions sharing a virtual time.

Each transition names the operation that caused it. The operation names are
English identifiers; the model they come from (research.md section 11.5) names
them in Japanese:

| operation | research.md | Cause |
| --- | --- | --- |
| `create_task` | タスクを作る | A ReplicaSet gets its first Pod |
| `recreate` | 再作成する | A resync recreates a deleted Pod |
| `assign_node` | 実行先ノードを割り当てる | The Pod is bound to a node |
| `start` | 実行を開始する | Binding, at the `assign_node` time |
| `complete` | 完了する | The execution duration has elapsed |
| `delete` | 削除する | The scenario deletes it, or preemption |
| `reject` | 拒否する | The run rejects a Pod no node can hold: the instance moves from `pending` to `rejected` |
| `release` | リソースを解放する | A `complete` or a `delete` frees them |
| `register_node` | ノードを登録する | The scenario creates a node |
| `deregister_node` | ノードを削除する | The scenario deletes a node |

The line of `create_task` carries the task's immutable state. Next to the resource request Kubernetes counts, it has `request_detail` when an adapter reads a fine-grained shape from the Pod's request, keyed by the adapter's Kind. A run without adapters, or a Pod no adapter reads anything from, has no `request_detail`.

Operations the evaluator cannot cause are out of scope: they are recorded when the
evaluator gains the ability to cause them.

## `externalMode`

![externalMode](./docs/images/ext.png)

By default, the evaluator operates by emulating controllers internally. However, when `externalMode` is enabled, evaluations can be executed using an external Kubernetes cluster. To enable `externalMode`, pass `true` as the 5th argument to the `evaluator.WithConfig` function.
In this mode, kube-scheduler-evaluator communicates with the Kubernetes API server and sends node and job creation/deletion events to the external cluster. Besides using a real Kubernetes cluster, you can also use lightweight Kubernetes clusters (e.g., kwok, kind) to conduct evaluations while minimizing resource consumption.

Note that when using `externalMode`, scenario execution time may increase significantly. Additionally, be aware that a large number of requests may be sent to the external cluster's API server, so consider API server load balancing and rate limiting.

## 謝辞

この成果は、国立研究開発法人新エネルギー・産業技術総合開発機構（ＮＥＤＯ）の
「ポスト５Ｇ情報通信システム基盤強化研究開発事業」（JPNP20017）の委託事業の結果得られたものです。
