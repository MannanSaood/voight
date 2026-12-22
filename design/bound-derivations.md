# Bound derivations

How the default convergence bounds are worked out. The formulas are in `src/bound/bound.go`. Values are for Strimzi 1.4.0 and Kafka 4.4.0, which is the default Kafka version in that Strimzi release. Checked on 22 December 2026.

A bound is the longest time that the configured timings allow. It is not an estimate of the usual time.

## Settings

| Name in the code | Setting | Default | Source |
| --- | --- | --- | --- |
| Cluster Operator full reconciliation interval | `STRIMZI_FULL_RECONCILIATION_INTERVAL_MS` | 120 s | [1] |
| Cluster Operator operation timeout | `STRIMZI_OPERATION_TIMEOUT_MS` | 300 s | [1] |
| Topic Operator reconciliation interval | `STRIMZI_FULL_RECONCILIATION_INTERVAL_MS`, set by `spec.entityOperator.topicOperator.reconciliationIntervalMs` | 120 s | [2] |
| User Operator reconciliation interval | `STRIMZI_FULL_RECONCILIATION_INTERVAL_MS`, set by `spec.entityOperator.userOperator.reconciliationIntervalMs` | 120 s | [3] |
| User Operator operation timeout | `STRIMZI_OPERATION_TIMEOUT_MS` | 300 s | [3] |
| Kafka admin client API timeout | `default.api.timeout.ms` | 60 s | [4] |
| broker termination grace period | `terminationGracePeriodSeconds` on the pod | 30 s | [5] |
| broker replica lag limit | `replica.lag.time.max.ms` | 30 s | [6] |
| number of brokers | the broker pods | none | the cluster |

## Formulas

| Kind | Operation | Formula |
| --- | --- | --- |
| KafkaTopic | create, config-change | Topic Operator interval + admin client timeout |
| KafkaUser | create, config-change, acl-change, certificate-rotation | User Operator interval + User Operator timeout |
| Kafka | config-change, rolling-restart | Cluster Operator interval + replica lag limit + brokers x (grace period + Cluster Operator timeout) |
| KafkaTopic | rolling-restart | The same. This is for its partitions, which fall behind while brokers restart |

- A `config-change` on Kafka may need no restart. The formula uses the longer case, because a bound that is too short raises false alarms.
- The Cluster Operator's timeout already covers the readiness probe: it is how long the operator waits for a pod to be ready [8].
- After a failed restart the operator tries again. The formula allows one try for each broker, so a cluster that needs a second one is reported as late.

## Pairs with no default

| Kind | Operation | Why |
| --- | --- | --- |
| KafkaTopic | reassignment | It depends on how much data moves. No setting limits it |
| Kafka | certificate-rotation | It can wait for a maintenance window, and the number of restarts is not a setting |
| Kafka | create | It depends on how fast volumes and images arrive |
| Every other pair | | The operation does not apply to that kind |

Each of these is an unknown bound unless a team sets an override.

## Where the note's list differs

Note 8.2 also names Kafka's controlled shutdown settings and the probe periods.

- Kafka 4.4.0 has one controlled shutdown setting, `controlled.shutdown.enable` [7]. It turns the feature on or off and has no time in it. What limits a slow shutdown is the pod's grace period, which is in the formula.
- The probe periods are not added. The operator's timeout already covers them.

## Sources

Strimzi paths are under `https://github.com/strimzi/strimzi-kafka-operator/blob/1.4.0/`, and Kafka paths under `https://github.com/apache/kafka/blob/4.4.0/`.

1. `cluster-operator/src/main/java/io/strimzi/operator/cluster/ClusterOperatorConfig.java`
2. `topic-operator/src/main/java/io/strimzi/operator/topic/TopicOperatorConfig.java`
3. `user-operator/src/main/java/io/strimzi/operator/user/UserOperatorConfig.java`
4. `clients/src/main/java/org/apache/kafka/clients/admin/AdminClientConfig.java`
5. `cluster-operator/src/main/java/io/strimzi/operator/cluster/model/WorkloadUtils.java`
6. `server/src/main/java/org/apache/kafka/server/config/ReplicationConfigs.java`
7. `server-common/src/main/java/org/apache/kafka/server/config/ServerConfigs.java`
8. `cluster-operator/src/main/java/io/strimzi/operator/cluster/operator/resource/KafkaRoller.java`, in the Strimzi repository
