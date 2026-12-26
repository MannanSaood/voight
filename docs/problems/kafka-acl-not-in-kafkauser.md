# A Kafka ACL that no KafkaUser declares

**Short answer:** somebody added the permission directly in Kafka. The User Operator removes such an ACL if a `KafkaUser` exists for that user, uses `simple` authorization and is not paused. In other cases it can stay for ever.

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
- **It is not needed, and the user is paused:** find out why, then remove the annotation `strimzi.io/pause-reconciliation`. The operator removes the ACL.
- **No `KafkaUser` exists for it:** make one, or remove the ACL with `kafka-acls.sh --remove`.

## Check it with Voight

```
voight why <user>
```

To see this problem without a cluster: `voight demo permission`. [Install Voight](../../README.md#try-it-now-without-a-cluster).
