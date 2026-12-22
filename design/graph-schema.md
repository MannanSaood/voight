# Graph schema on paper

Result of P0-F01. No code. Facts marked [S] come from the Strimzi 1.4.0 source or documentation; the links are in `feasibility-evidence.md`. Everything else comes from the research note.

## Node types

| Name | Identity fields | Declared facts | Observed facts |
| --- | --- | --- | --- |
| `resource` | engine, kind, namespace, name | What the configuration asks for | What the engine or application reports |
| `instance` | engine, kind, namespace, name | The version or revision it should run | Running version, start time, readiness, address |
| `part` | the parent's identity, and an index | What the parent asks of each part | Its own state, such as leader or offline |
| `material` | engine, namespace, reference name | None | None beyond the reference. Contents are never read |
| `principal` | engine, namespace, name | Authentication type | Whether the application knows it |

No type name contains a Kubernetes or Kafka word.

## Edge types

| Name | From | To | Facts |
| --- | --- | --- | --- |
| `owns` | `resource` | any node | Source of the ownership: owner reference, label, or engine record |
| `runs` | `resource` | `instance` | None |
| `member` | `instance`, `resource` or `part` | `resource`, `part` or `instance` | The state this member holds: committed offset, in-sync flag, or the data one side has written |
| `grant` | `principal` | `resource` | Permission, operation, pattern, host, and whether the rule is `declared` and `observed` |
| `uses` | `instance` | `material` | How it is delivered: whole volume, single file, environment variable |
| `identity` | `material` or listener `part` | `instance` or `resource` | `issuer`, `subject`, `consumer`, `expiry`, `owner` |

## Transition types

| Name | Precondition | Postcondition | Reversibility class |
| --- | --- | --- | --- |
| `change-setting` | The target exists and its status is current | Observed equals declared | `reversible` |
| `restart` | Every other member that must stay is in place | Every member is back | `reversible` |
| `rotate` | Every consumer can receive the new material | Every consumer holds the new material before the old one expires | `one-way` |
| `move-part` | The target member exists | The part's members equal the assignment | `reversible` |
| `upgrade` | A fact covers both versions | Observed version equals the target | From the fact: `reversible`, `one-way` or `no-path` |

## What note 7.1 compares, and where it lives

| Item in 7.1 | Place in the graph |
| --- | --- |
| Topics | `resource`. Partitions are `part` nodes, so each one has its own replica count |
| ACLs | `grant` from a `principal` |
| Consumer groups | A `resource` with observed facts only. Each consumer is a `member` edge that holds its offsets |
| Replication | `member` edges from a partition to a broker `instance`, with the in-sync flag |
| Metadata mode | An observed fact on the cluster `resource`: legacy, not legacy or unknown |
| Identity edges | `identity` and `uses` |

### Expression 1: Strimzi Kafka cluster

- The Kafka resource, each KafkaTopic and each KafkaUser: `resource`. A KafkaUser also gives a `principal`.
- Brokers and consumer pods: `instance`, reached by `runs`.
- Partitions: `part`, owned by the topic. Assignment and in-sync membership: `member` to a broker.
- ACLs: `grant`. The declared side comes from KafkaUser and the observed side from the broker.

### Expression 2a: certificate issued by cert-manager

- The webhook's serving endpoint is a `part` of the webhook `resource`. Its Secret is `material`.
- `identity`: the issuer is the cert-manager issuer, the subject is the webhook service, the consumer is the API server's webhook configuration, the expiry comes from the handshake, and the owner is the Certificate object.
- In the PortSwigger case the owner becomes a known `absent`. That is a divergence in this shape.

### Expression 2b: certificate issued by Strimzi's own CA

- The listener is a `part` of the Kafka `resource`. The Secret that holds the cluster CA certificate is `material`.
- `identity`: the issuer is the cluster CA, the subject is the broker, the consumer is each client `instance`, and the expiry comes from the handshake.
- `owner` is unknown, reason `secret_not_read`. This is not a divergence, and no Certificate object is expected.
- `uses` records how each consumer receives the CA certificate. That fact decides whether a stale consumer can be proved [S].

### Expression 3: divergence record joined to a trace

- The record's first four key parts are a `resource` identity: engine, kind, namespace, name.
- A trace is not a node. It matches when one resource attribute, `orchestration.resource.key`, equals those four parts.
- Nothing else has to be equal: not time, not pod name, not a trace ID.

## Verdict per expression

- Expression 1: FITS. Every element uses a type from the tables.
- Expression 2a: FITS. It uses the same `identity` edge as 2b.
- Expression 2b: FITS. It differs from 2a only in the issuer and in where ownership is read.
- Expression 3: FITS. It needs one resource attribute and no trace type.

## Facts with no home

- The version of a certificate that a running process has loaded. No permitted read returns it. `uses` and the start time of the `instance` bound it, but do not state it.
