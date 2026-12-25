# Access findings

Read on 24 December 2026 from one disposable cluster: Strimzi 1.4.0, Kafka 4.4.0, three brokers, on kind 0.33.0 with Kubernetes 1.37.0. All 17 cases of P1-F05 passed there. No other cluster or version has been read.

## The four questions

| Question | Answer | From | Confirmed on the cluster |
| --- | --- | --- | --- |
| Which grant does reading topic settings need? | `DescribeConfigs` on the topic. `Describe` alone is not enough | [Kafka documentation](https://kafka.apache.org/documentation/#security_authz) | Yes. Without it the settings are refused, and everything else is still read |
| Does a TLS listener present the cluster CA certificate too? | Yes, with its dates | Strimzi 1.4.0 source, see `feasibility-evidence.md` | Yes. Two certificates, each with its dates |
| What does a handshake show about the CA that signs clients? | At most its name. No date | TLS protocol, and Strimzi source | Not looked at |
| Which fields does a described group give for each member? | Client ID, host and assignment | franz-go `kadm` types | Client ID and host, yes. The assignment is not kept |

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
- **The end offsets of Kafka's own internal topics are not asked for.** The Kafka library leaves those topics out without an error. The report says `not_probed`.

## Limits

- **A group member's address may not be its pod's.** The fixture's consumer connects through a node port, and Kafka sees the node's network address (`10.244.0.1`). Such a consumer is found only if its pod refers to the CA Secret.
- A pod names its ReplicaSet as its owner, and that name is new after every rollout. Verify removes the `pod-template-hash`, so a Deployment keeps one name.
- The handshake reads the broker that the bootstrap address leads to. Another broker could still present an older certificate.
- A listener whose certificate the user supplied may not present its CA. The rotation date is then unknown.
- A reassignment in progress changes the assignment that Verify compares with. It is not told apart from a broker that is behind.

## KafkaUser rules

From `fixtures/strimzi-1.4.0/044-Crd-kafkauser.yaml` and the operator's source. One rule can list several operations, and each counts as its own rule. If they are left out, `type` is `allow`, `host` is `*` and `patternType` is `literal`. A user with TLS authentication has the principal `User:CN=<name>`, and any other has `User:<name>`.

**The healthy cluster holds no ACL that no KafkaUser declares.** It has seven ACLs, all from the fixture's two users. The operators and brokers are super users, and need none. Both users have TLS authentication, so the principal of a SCRAM user has not been seen on a cluster.
