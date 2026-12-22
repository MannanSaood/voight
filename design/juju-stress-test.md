# Juju stress test on paper

Result of P0-F02, against Juju 3.6. Sources are the Juju 3.6 documentation and the client source on the `3.6` branch, listed at the end. Nothing was installed. The test case is a charm on a machine, not on Kubernetes.

## Definition of a parallel model

Written before the results. A concept needs a parallel model if it requires a node, edge or transition type that no Strimzi expression could use, or if an existing type must change the meaning of one of its fields.

## Results

| Concept | Type used | Facts that fit | Facts that do not | Verdict |
| --- | --- | --- | --- | --- |
| charm | Facts on an application `resource` | Name, channel and revision are declared on the application [1] | None. A charm is what an application runs, so it is a version fact and not a node | FITS |
| unit | `instance`, by `runs` | The revision each unit runs, leader, machine, address, workload status and agent status [1][2] | On a machine model the wanted number of units is not shown apart from the units themselves, so that fact is unknown | FITS |
| relation | `resource`, with one `member` edge from each side | ID, endpoints and interface on the node. Each side's data on its own `member` edge [3] | None, once the relation is a node | FITS |
| secret | `material`, with an `identity` edge | Owner, expiry, rotation, revision, and each grant with target, scope and role [4]. A model reader sees these without the contents [5] | `subject` is unknown, reason `secret_not_read`: a Juju secret can hold anything | FITS |
| offer | `resource`, with `grant` and `member` edges | URL, endpoints, users with their access, and connections with source model and status [6] | On the offering side the consumer's application name is obfuscated, so it is unknown there [3] | FITS |

### Why a relation fits

This was the concept most likely to break, because an edge has one direction and a relation carries data both ways. The answer is that a relation is not an edge. Juju gives it an ID of its own, and gives each application and each unit its own databag for it [3]. So it is a `resource` with two sides attached, and each side's data sits on that side's `member` edge.

A Kafka consumer group has the same shape: a `resource` whose members each hold their own offsets. Both types therefore have a Strimzi use with the same meaning, which is what the definition asks for.

### Why a secret fits

The `identity` edge has five facts. For a Juju secret, issuer and owner are both the owning charm or model, the consumers are the grants, and the expiry is recorded. The subject is unknown. That is the same treatment a Strimzi Secret's owner gets, so an unknown there does not change what a field means.

## Worked example

`wordpress`, in the model `web`, uses `mysql` through an offer in the model `data`. Both run on machines.

1. `mysql` and `wordpress` are `resource` nodes. The namespace is `<controller>/<model>`.
2. `mysql/0` and `wordpress/0` are `instance` nodes. Each has the charm revision it is running.
3. The offer is a `resource` in `data`. A `grant` runs from the consuming user to the offer.
4. The relation is a `resource`. A `member` edge from `mysql` holds what `mysql` wrote, and one from `wordpress` holds what `wordpress` wrote.
5. The database password is `material`. Its `identity` edge has `mysql` as owner and `wordpress` as consumer.

A divergence the platform could report: the application declares one charm revision and a unit still runs an earlier one. Both values can be read [1][2].

## Weak spots to carry into P5

- Juju has no counterpart to a resource generation, so `generation` is unknown for every record.
- Except for a few values, a unit's workload status is set by the charm itself [7]. It is a self-report, like a Kubernetes status field, and must not be used as the observed side.
- What a workload should contain is decided inside the charm, not declared to Juju. The comparison therefore covers revisions, relations, secrets and offers, and not the workload's own settings.

## Overall

Overall: FITS

One author wrote both the graph types and this test, and knew Juju was coming when choosing the `member` edge. A second reader should check the `relation` row first.

This is a prediction made on paper. P5-F03 tests it with a real adapter, and that result replaces this one.

## Sources

1. Application fields: github.com/juju/juju/blob/3.6/cmd/juju/status/formatted.go
2. Unit fields: github.com/juju/juju/blob/3.6/cmd/juju/application/showunit.go
3. Relation, databags and obfuscated names: canonical.com/juju/docs/juju-cli/3.6/reference/relation/
4. Secret fields: github.com/juju/juju/blob/3.6/cmd/juju/secrets/list.go
5. Read access is enough unless contents are revealed: github.com/juju/juju/blob/3.6/apiserver/facades/client/secrets/secrets.go
6. Offer fields: github.com/juju/juju/blob/3.6/cmd/juju/crossmodel/list.go
7. Status: canonical.com/juju/docs/juju-cli/3.6/reference/status/
