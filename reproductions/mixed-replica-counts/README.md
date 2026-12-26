# Mixed replica counts

A `KafkaTopic` asks for three replicas. One of its partitions is moved to two brokers. The resource stays `Ready`, and the operator does nothing about it.

- **Report:** [strimzi-kafka-operator#13286](https://github.com/strimzi/strimzi-kafka-operator/issues/13286), open
- **Versions here:** Strimzi 1.4.0, Kafka 4.4.0, Kubernetes 1.37.0
- **Cause, from the 1.4.0 source:** the Topic Operator compares `spec.replicas` only when all partitions have the same number of replicas. If they differ, it compares nothing.

## What this shows, and what it does not

- **Only the misleading `Ready` is reproduced.** The report is also about how the counts came to differ. The maintainers think that this part is a bug in Kafka, and have not decided whether Strimzi should change (read on 26 December 2026).
- The report reaches this state by adding partitions while a move is running. This run reaches it with one completed move, which is simpler. The steps of the report itself were not run.
- The limit of 300 seconds is ours, in `bounds.json`. Strimzi gives none.

## Would you have noticed?

Yes, with Voight: the condition `topic-replica-count` fires when the difference is older than its limit. The operator's own status shows nothing.

## Control

The same move to three brokers, under the same limit, leaves nothing open.

## Run it

```
bin/replay file reproductions/mixed-replica-counts/replay.json --bounds reproductions/mixed-replica-counts/bounds.json --times 3
```
