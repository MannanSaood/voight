# Kafka grants for the verifier

Tested on 24 December 2026 on the fixture (Kafka 4.4.0 with Strimzi 1.4.0). With these grants every read worked, and reading a message or changing a setting was refused. Without `DescribeConfigs`, only the settings were refused.

| Resource | Operations | Used for |
| --- | --- | --- |
| Cluster | `Describe` | The brokers, the ACLs, and the list of groups |
| Topic `*` | `Describe`, `DescribeConfigs` | Partitions, replicas, in-sync replicas, end offsets, settings |
| Group `*` | `Describe` | Members and committed offsets |

There is no `Read`, `Write`, `Alter`, `AlterConfigs`, `Create` or `Delete`.

Note 8.3 says `DESCRIBE` in its text and adds `DESCRIBE_CONFIGS` in its table. Kafka treats them as two operations, so the grant follows the table. Source: [Authorization and ACLs](https://kafka.apache.org/documentation/#security_authz).

As a KafkaUser:

```yaml
apiVersion: kafka.strimzi.io/v1
kind: KafkaUser
metadata:
  name: voight-verifier
  labels:
    strimzi.io/cluster: my-cluster
spec:
  authentication:
    type: tls
  authorization:
    type: simple
    acls:
      - resource: { type: cluster }
        operations: [Describe]
      - resource: { type: topic, name: "*" }
        operations: [Describe, DescribeConfigs]
      - resource: { type: group, name: "*" }
        operations: [Describe]
```
