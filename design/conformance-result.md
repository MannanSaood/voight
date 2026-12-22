# Conformance result

Result of P5-F03, on 22 December 2026.

Model: PARALLEL
Claim: Kubernetes operators

**This is not a judgement on Juju.** It is what the rule gives while something is unknown: the second adapter does not exist, so nothing has been compared. If both adapters pass every rule later, this page changes.

`decision-record.md` still has `Claim: orchestration`, which came from the paper test. It is not edited, because no evidence against it was found. In public, use the smaller claim above.

## Results by rule

| Rule | Strimzi, handwritten data | Strimzi, real cluster | Juju |
| --- | --- | --- | --- |
| `types-known` | pass | not run | not run |
| `facts-wrapped` | pass | not run | not run |
| `meaning-kept` | unknown, nobody has signed | not run | not run |
| `key-stable` | pass | not run | not run |
| `declared-and-observed-separate` | pass | not run | not run |
| `unknowns-have-reasons` | pass | not run | not run |
| `no-free-text-facts` | pass | not run | not run |
| `contracts-unchanged` | pass | not run | not run |

`no-free-text-facts` is a rough test. It refuses text over 256 characters, text with line breaks, and JSON inside text. A short sentence passes.

## Overlap

The first column is what the handwritten healthy cluster uses. The second is what `second-engine.md` plans, and has not been measured.

| Type | Strimzi | Juju, planned |
| --- | --- | --- |
| node `resource` | used | planned |
| node `instance` | used | planned |
| node `part` | used | no |
| node `material` | used, without facts | planned |
| node `principal` | used | no |
| edge `owns` | used | no |
| edge `runs` | used | planned |
| edge `member` | used | planned |
| edge `grant` | used | no, it needs `admin` |
| edge `uses` | used | no |
| edge `identity` | used | planned |

## Meanings, for two people to read

`meaning-kept` passes only when two people have signed. A program cannot check it, and neither has been asked yet.

| Type | Declared, Strimzi | Declared, Juju | Observed, Strimzi | Observed, Juju | Identity |
| --- | --- | --- | --- | --- | --- |
| `resource` | The spec of a custom resource | The application's charm and its revision | What the brokers report | What the controller holds about the units | engine, kind, namespace, name |
| `instance` | Not used | Not used | A broker or a pod that runs | A unit, with the revision its agent has accepted | The same |
| `material` | None | None | A Secret by name only | A secret by its ID only | The same |
| `runs` | | | The cluster runs a broker | The application runs a unit | |
| `member` | | | A broker holds a replica, and is in sync or not | An application holds one side of a relation, with the names of its data | |
| `identity` | | | A TLS certificate, from the handshake | A secret, its owner, its expiry and its grants | |

Signed:

1.
2.
