# How it works

```mermaid
flowchart LR
  K["Kubernetes API<br/>Kafka, KafkaTopic, KafkaUser, pods"] --> S[Snapshot]
  B["Brokers<br/>topics, settings, ACLs, groups"] --> S
  L["Listeners<br/>TLS handshake"] --> S
  S --> C[Checks] --> R["Classes, ages, bounds"] --> O["Report"]
```

1. **Snapshot.** Voight reads both sides once. `--save-snapshot` keeps the result, and `--from-snapshot` checks it again later without a cluster.
2. **Checks.** Each one compares what is declared with what was seen.
3. **Classes.** One set of rules decides what a difference means.
4. **Report.** Text for people, or JSON in the form of [`report.schema.json`](../contracts/report.schema.json).

## Known, or unknown with a reason

Every value is either known, with its source, or unknown, with a reason such as `permission`, `unreachable` or `secret_not_read`. A comparison with an unknown value is `unverifiable`. It can never become "no difference".

## Classes

| Class | Meaning | Exit code of `--ci` |
| --- | --- | --- |
| `in_flight` | The operator is still working on it, within the time it may take | 0 |
| `drift` | The two sides differ, and no work on it is visible | 1 |
| `operator_bug` | The operator says that the resource has a problem, for longer than it may take | 1 |
| `identity_gap` | A certificate is about to expire, or a client does not trust the current one | 1 |
| `unverifiable` | It could not be compared | 0 |

A class is a rule's result and not a proof. Read the evidence under it.

## Bounds

A difference is late when it is older than its *bound*. Where Strimzi's settings give a limit, the bound is worked out from them, and the report shows the sum. Where they do not, the bound is unknown and nothing is called late, unless you set one with `--bounds`. See [the derivations](../design/bound-derivations.md).

## Keys

Each difference has a key that stays the same between runs:

```
strimzi|KafkaTopic|kafka|orders|config.retention.ms|application
```

Use it to recognise a difference that you have seen before. Its first four parts can go on your traces as `orchestration.resource.key`, so that a finding can be [joined to them](../design/join-result.md).

## What it never does

- It never writes to a cluster, and its own credentials would not let it.
- It never reads a Secret or a message.
- It sends nothing anywhere. There is no telemetry.
