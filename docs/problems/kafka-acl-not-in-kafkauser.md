# A Kafka ACL that no KafkaUser declares

**Short answer:** somebody added the permission directly in Kafka. The User Operator normally deletes it within about two minutes, even if the user has no `KafkaUser` at all. If it stays, one of these is true:

- The `KafkaUser` is paused with the annotation `strimzi.io/pause-reconciliation: "true"`.
- The user matches the operator's ignored-users pattern.
- The User Operator is not running.

## Check it by hand

What the brokers allow:

```
bin/kafka-acls.sh --bootstrap-server <address> --list
```

What you declared:

```
kubectl -n kafka get kafkauser <user> -o jsonpath='{.spec.authorization.acls}'
```

A user with a TLS certificate appears in Kafka as `User:CN=<name>`, and a SCRAM user as `User:<name>`.

## Fix it

- **The permission is needed:** add it to the `KafkaUser`.
- **It is not needed, and the `KafkaUser` is paused:** find out why, then remove the annotation `strimzi.io/pause-reconciliation`. The operator removes the ACL.
- **It is not needed, and the operator will not delete it:** remove it with `kafka-acls.sh --remove`.

## Check it with Voight

```
voight why <user>
```

To see this problem without a cluster: `voight demo permission`. [Install Voight](../../README.md#try-it-now-without-a-cluster).
