# Decision record

Result of P0-F03.

Decided on 22 December 2026. The project owner delegated the decision, and Claude prepared this record. The owner can reverse any line by editing it.

Outcome Juju: fits
Outcome telemetry join: resource-attribute
Claim: orchestration
Observability: in-graph
Phase 1: go

The claim follows the note's own rule for this outcome. It rests on a paper test, so describe the product publicly as a verifier for Kubernetes operators until P5-F03 confirms it with a second adapter.

## Consequences

| Feature | What changes |
| --- | --- |
| P5-F01 | The shortlist is Juju and Nomad. Start from the weak spots in `juju-stress-test.md` |
| P2-F02, P2-F08 | Seed 3 uses the CA that clients trust, and is proved by how the consumer receives it. See `feasibility-evidence.md` |
| P2-F02 | Seeds 1 and 2 may last two minutes or less by default, so the fixture pauses reconciliation or runs at once |
| P3-F06 | Starts with three named candidates instead of an empty list |

## Seed 3, accepted by the project owner

On 22 December 2026 the project owner accepted the narrower seed 3. Verify must prove a stale consumer only when it takes the CA through an environment variable or `subPath`. A stale consumer that mounts the whole Secret is listed as unverifiable, and that counts as a correct result. The permissions in note 8.3 do not change.

## Build choices

| Choice | Decision | Why |
| --- | --- | --- |
| Language | Go. One language, with no second component | Chosen by the project owner on 22 December 2026. The work is network reads and TLS handshakes, and Go gives one binary for CI |
| Kubernetes client | client-go (github.com/kubernetes/client-go) | Maintained by the Kubernetes project. Read Strimzi resources through its dynamic client, because Strimzi publishes its types for Java |
| Kafka client | franz-go, with its `kadm` package (github.com/twmb/franz-go) | Maintained, written in Go without a C library. `kadm` has calls for topics, replicas, in-sync replicas, configs, ACLs, groups with each member's host, and offsets |
| TLS handshake | Go's standard `crypto/tls` and `crypto/x509` | They return the presented chain and its dates |
| Test runner | `go test`, started by `./check` | One command for every feature |
| Test consumers | The Apache Kafka Java client, in the fixture only | Seed 3 must show how a common client treats an expired CA. The platform itself contains no Java |
| Repository | A new one, separate from this pack | The pack stays a specification |
| Live tests | On disposable clusters in CI, started by hand (`.github/workflows/live.yml`). They need `VOIGHT_LAB=1` | One run takes from 5 minutes to over an hour, and needs more memory than a laptop has to spare |

Notes for the first features:

- P1-F01 pins Go 1.25 in `go.mod`, and uses no libraries. P1-F05 is the first to need one. It stays on Go 1.25 and pins the newest versions that work with it: client-go v0.35.0, and franz-go at a commit after v1.20.6, which the matching fake broker for the tests requires.
- P1-F05 checks the Kafka client against the fixture. `kadm` describes groups on the older and the newer consumer protocol with different calls, `DescribeGroups` and `DescribeConsumerGroups`. `describeGroups()` must cover both.
- Classifying a divergence is a pure function: a snapshot in, records out, with no network access. That keeps it easy to test, and possible to move to another language later.

## Refusals

| Refusal in note 9 | Feature most likely to break it |
| --- | --- |
| No telemetry store and no query language | P1-F03, by keeping closed rows |
| No secrets manager | P2-F08, by asking for `get` on Secrets |
| No policy engine | P2-F04, by judging whether an ACL is too broad |
| No reconciler | P2-F11, because a watch loop looks like a controller |
| No general infrastructure platform | P4-F03, by growing the shadow into a provisioner |
| No new protocol | P1-F02, through the resource attribute |
| No guessed fact and no guessed age | P2-F08, by calling an old pod stale without proof |

## Open risk

No cluster was available when this was written, so the seed 3 evidence comes from source, documentation and a local TLS test. P2-F02 and P2-F08 must confirm it on Strimzi 1.4.0. If they do not, Phase 2 stays open and this record is reviewed.

Update, 24 December 2026: they did, on one live cluster. One assumption was wrong: a Java consumer does not fail when its old CA certificate expires, but when the CA's key is replaced. See `seed-findings.md`.
