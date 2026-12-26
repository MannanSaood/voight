# KafkaTopic is Ready, but the config is different in Kafka

**Short answer:** `Ready` is what the Topic Operator last reported. It does not show the brokers' current value. If the two stay different, the operator is usually paused for that topic, or is not running properly.

## Check it by hand

What you declared:

```
kubectl -n kafka get kafkatopic orders -o jsonpath='{.spec.config}'
```

What the brokers use:

```
bin/kafka-configs.sh --bootstrap-server <address> --describe --entity-type topics --entity-name orders
```

Is the operator paused for this topic?

```
kubectl -n kafka get kafkatopic orders -o jsonpath='{.metadata.annotations}'
```

## Causes

| Sign | Cause | Fix |
| --- | --- | --- |
| Annotation `strimzi.io/pause-reconciliation: "true"` | The operator leaves the topic alone | Find out why it was paused, then remove the annotation |
| Annotation `strimzi.io/managed: "false"` | The topic is not managed | Remove it, if the operator should manage the topic |
| `status.observedGeneration` is lower than `metadata.generation` | The operator has not handled your last change | Wait, then read its log |
| `Ready` is `False` | The operator tried and failed | Read the condition's reason and message |
| None of these | Somebody changed the topic in Kafka moments ago | Wait about two minutes. The operator checks again at that interval by default |

**Before you undo a difference in retention, look at both values.** If the declared retention is shorter than the one in Kafka, going back to it lets Kafka delete older messages.

## Check it with Voight

```
voight why orders
```

[Install Voight](../../README.md#try-it-now-without-a-cluster), or see this problem without a cluster: `voight demo retention`.
