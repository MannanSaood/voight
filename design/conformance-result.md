# Conformance result

Result of P5-F03, on 26 December 2026.

Model: PARALLEL
Claim: Kubernetes operators

**One rule is open, and it needs two people.** Everything that a program can check passes for both engines. `meaning-kept` asks whether each type means the same thing on both, and only a person can judge that. Until two have read the table at the end and written their names below it, the rule is unknown, an unknown is not a pass, and the smaller claim stands. `strimzi-conforms` and `second-engine-conforms` fail in `./check P5-F03` until then.

`decision-record.md` still has `Claim: orchestration`, which came from the paper test. In public, use the smaller claim above.

## Results by rule

Each engine was checked on a healthy recording and on one with a seeded divergence, from real clusters: `fixtures/healthy` and `fixtures/seeds/seed-1` for Strimzi 1.4.0, `fixtures/second` for Juju 4.1.0.

| Rule | Strimzi | Juju |
| --- | --- | --- |
| `types-known` | pass | pass |
| `facts-wrapped` | pass | pass |
| `meaning-kept` | unknown, nobody has signed | unknown, nobody has signed |
| `key-stable` | pass | pass |
| `declared-and-observed-separate` | pass | pass |
| `unknowns-have-reasons` | pass | pass |
| `no-free-text-facts` | pass | pass |
| `contracts-unchanged` | pass | pass |

`no-free-text-facts` is a rough test. It refuses text over 256 characters, text with line breaks, and JSON inside text. A short sentence passes.

## Overlap

Measured on the two healthy recordings, by the case `overlap-is-enough`. Six types are used by both. Juju uses none that Strimzi does not.

| Type | Strimzi | Juju |
| --- | --- | --- |
| node `resource` | used | used |
| node `instance` | used | used |
| node `material` | used, without facts | used, without facts |
| edge `runs` | used, without facts | used, without facts |
| edge `member` | used | used |
| edge `identity` | used | used |
| node `part` | used | no |
| node `principal` | used | no |
| edge `owns` | used | no |
| edge `grant` | used | no, it needs `admin` |
| edge `uses` | used | no |

The poor fits are in `second-adapter-findings.md`. Read them before the table below.

## Meanings, for two people to read

For each row, ask whether the Strimzi columns and the Juju columns say the same kind of thing. If one does not, do not sign, and write down which.

| Type | Declared, Strimzi | Declared, Juju | Observed, Strimzi | Observed, Juju | Identity |
| --- | --- | --- | --- | --- | --- |
| `resource` | The spec of a custom resource | An application with its charm and revision, or a relation with its interface | What the brokers report | Nothing. What is observed is on the units and the edges | engine, kind, namespace, name |
| `instance` | Not used | Not used | A broker or a pod that runs | A unit, with its machine, its address and whether it leads. Its charm is unknown | The same |
| `material` | None | None | A Secret by name only | A secret by its ID only | The same |
| `runs` | | | The cluster runs a broker | The application runs a unit | |
| `member` | | | A broker holds a replica, and is in sync or not | An application takes one side of a relation, and a unit has joined it or not | |
| `identity` | | | A TLS certificate, from the handshake | A secret, its owner, its expiry and its grants | |

To sign, write your name after a number, and nothing for anybody else.

Signed:

1.
2.
