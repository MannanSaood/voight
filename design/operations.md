# Operations and faults on Strimzi 1.4.0

For P3-F01 and P3-F02. Read on 22 December 2026 from the documentation in the Strimzi 1.4.0 source. **None of this has been run on a cluster.**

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

No fault has been shown to work yet. Whether the operator can be pointed at a proxy in front of the API server has not been tried, and the six API faults depend on it.

## What is missing

| Part | State |
| --- | --- |
| `src/lab/`, which creates, marks and removes the cluster | Not written. Its guard is what keeps every write away from a real cluster, so it is not written until it can be tested |
| An implementation of `replay.Cluster` for a real cluster | Not written, for the same reason |
| The test producer and consumer | Not written |
| The order of steps, waiting, exit codes, records, choice of targets, removal of faults | Written, and tested on a simulated cluster in `tests/simulated` |

Until then `bin/replay run` and `bin/replay file` check their input and end with exit code 2.
