# Operations and faults on Strimzi 1.4.0

For P3-F01 and P3-F02. Read on 22 December 2026 from the documentation in the Strimzi 1.4.0 source. On 25 December 2026 all eight operations and all ten faults worked on disposable clusters in CI, with Strimzi 1.4.0, Kafka 4.4.0 and Kubernetes 1.37.0. See the cases of P3-F01 and P3-F02.

## Operations

All eight have a documented way.

| Type | Documented way | Source |
| --- | --- | --- |
| `rolling-restart` | Annotate every broker pod with `strimzi.io/manual-rolling-update="true"` | [Pod annotation][pods] |
| `broker-restart` | The same annotation, on one pod | [Pod annotation][pods] |
| `scale` | Change the number of replicas of the `KafkaNodePool`. Brokers only. Partitions move only with Cruise Control | [Adding nodes][up], [removing nodes][down] |
| `config-change` | Change `spec.config` of the `KafkaTopic` | [Configuring a topic][topic] |
| `certificate-rotation` | Annotate the Secret `<cluster>-cluster-ca-cert` with `strimzi.io/force-renew="true"`. This renews the certificate and keeps the key | [Renewing CA certificates][ca] |
| `partition-reassignment` | Run `kafka-reassign-partitions.sh` with a plan. Strimzi recommends Cruise Control, which chooses the brokers itself, so it cannot give a fixed result | [Partition reassignment][move] |
| `acl-change` | Change `spec.authorization.acls` of the `KafkaUser` | [Configuring a user][user] |
| `topic-recreate` | Delete the `KafkaTopic`, wait until its finalizer is gone, and create it again | [Deleting topics][delete] |

Two choices follow from these pages:

- The operator can overwrite an annotation on a `StrimziPodSet` while it reconciles, and then no restart follows. The documentation says so, and advises annotating the pods. That is why the pods are used here.
- `certificate-rotation` is done when each TLS listener presents another CA certificate and every broker pod is ready with a new `strimzi.io/cluster-ca-cert-generation`. The certificate of a broker is not enough, because each broker has its own.
- `certificate-rotation` needs write access to a Secret's annotations. The writing credential of the disposable cluster may have that. The verifier's may not.

[pods]: https://github.com/strimzi/strimzi-kafka-operator/blob/1.4.0/documentation/modules/managing/proc-manual-rolling-update-pods.adoc
[up]: https://github.com/strimzi/strimzi-kafka-operator/blob/1.4.0/documentation/modules/configuring/proc-scaling-up-node-pools.adoc
[down]: https://github.com/strimzi/strimzi-kafka-operator/blob/1.4.0/documentation/modules/configuring/proc-scaling-down-node-pools.adoc
[topic]: https://github.com/strimzi/strimzi-kafka-operator/blob/1.4.0/documentation/modules/operators/proc-configuring-kafka-topic.adoc
[ca]: https://github.com/strimzi/strimzi-kafka-operator/blob/1.4.0/documentation/modules/security/proc-renewing-ca-certs-manually.adoc
[move]: https://github.com/strimzi/strimzi-kafka-operator/blob/1.4.0/documentation/modules/configuring/con-partition-reassignment.adoc
[user]: https://github.com/strimzi/strimzi-kafka-operator/blob/1.4.0/documentation/modules/operators/proc-configuring-kafka-user.adoc
[delete]: https://github.com/strimzi/strimzi-kafka-operator/blob/1.4.0/documentation/modules/operators/con-deleting-managed-topics.adoc

## How each result is recognised

`src/replay/rules.go` reads the verifier's snapshot, and never the operator's ready condition. The runner also waits until the verifier finds no difference.

`topic-recreate` is recognised by offsets that start again. A snapshot does not hold the topic's ID, so an empty topic is refused before the start.

## Faults

| Type | How it is made | What proves an effect |
| --- | --- | --- |
| `api-conflict`, `api-throttle`, `api-timeout`, `watch-drop` | A proxy between the operators and the API server answers 409, 429, late, or closes the watches | Requests that were refused |
| `lease-expire` | The proxy refuses writes to leases | The operator's lease ran out |
| `webhook-fail` | A real webhook that never answers, for writes by the operators only | Writes that the API server refused because of it |
| `broker-kill` | The pod is deleted without a grace period | The pod has another ID |
| `slow-isr` | 20 seconds of delay on everything that the broker sends | Partitions whose in-sync replicas lost the broker |
| `network-partition` | Packets to and from the pod are dropped | Packets that were counted |
| `node-loss` | The machine is paused. It is never the one with the API server | The node stopped answering |

The operators reach the proxy through `KUBERNETES_MASTER`. The proxy hands on each operator's own credential and has none itself. It leaves leases alone, except for `lease-expire`. One fault at a time is active, so that each effect has one cause.

## The disposable cluster

`src/lab/` makes a kind cluster, puts the run's mark on it, and removes it at the end. It looks for the mark before every write, and refuses a cluster without it. No command takes a credential for a cluster to write to.

It adds what it needs to the start resources: addresses on this machine, an administrator, the verifier, and a producer and consumer with their own topic. A replay file keeps the resources without these.

The live cases run in CI, see `.github/workflows/live.yml`. To run one on Linux: `VOIGHT_LAB=1 ./check P3-F01`. The tests on larger clusters are S01 to S04, see `scale-result.md`.
