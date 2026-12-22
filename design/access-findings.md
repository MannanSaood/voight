# Access findings

**No cluster has been read.** This machine has no container runtime. Each answer below says where it comes from. P1-F05 passes only after `fixtures/cluster/up` has run and these answers are confirmed.

## The four questions

| Question | Answer so far | From | Confirmed on a cluster |
| --- | --- | --- | --- |
| Which grant does reading topic settings need? | `DescribeConfigs` on the topic. `Describe` alone is not enough | [Kafka documentation](https://kafka.apache.org/documentation/#security_authz) | No |
| Does a TLS listener present the cluster CA certificate too? | Yes, with its dates | Strimzi 1.4.0 source, see `feasibility-evidence.md` | No |
| What does a handshake show about the CA that signs clients? | At most its name. No date | TLS protocol, and Strimzi source | No |
| Which fields does a described group give for each member? | Client ID, host and assignment | franz-go `kadm` types. A fake broker returned them | No |

## Where things are read

| Fact | Place |
| --- | --- |
| Strimzi version | `status.operatorLastSuccessfulVersion` of the Kafka resource. It is the version that last finished a reconciliation |
| Listener addresses | `status.listeners[].bootstrapServers`, or the `listeners` map in the file given by `--kafka-config` |
| Operator interval and timeout | Two environment values of the Cluster Operator's pod, if that pod is in the same namespace |

## What a refusal looks like

- **Kafka leaves out a topic that the caller may not see, and gives no error.** So the verifier asks for each declared topic by name. Then the broker does say that it refused. A topic that no resource declares, and that is hidden, cannot be noticed.
- **Groups are left out in the same way.** If the ACLs were also refused, the report adds one entry for groups that may be hidden.
- A handshake that fails is `unreachable`, whatever the cause.

## Limits

- The handshake reads the broker that the bootstrap address leads to. Another broker could still present an older certificate.
- A listener whose certificate the user supplied may not present its CA. The rotation date is then unknown.
- A reassignment in progress changes the assignment that Verify compares with. It is not told apart from a broker that is behind.

## KafkaUser rules

From `fixtures/strimzi-1.4.0/044-Crd-kafkauser.yaml` and the operator's source. One rule can list several operations, and each counts as its own rule. If they are left out, `type` is `allow`, `host` is `*` and `patternType` is `literal`. A user with TLS authentication has the principal `User:CN=<name>`, and any other has `User:<name>`.

The ACLs that a healthy cluster holds and no KafkaUser declares have not been listed. That needs the live fixture.
