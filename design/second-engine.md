# The second engine

Result of P5-F01. Read on 22 December 2026 from the source and documentation of Juju 4.1.0 and the documentation of Nomad 2.1. **Neither engine has been run.**

Engine: Juju 4.1.0
Proves: the graph also fits an engine without Kubernetes objects, without a resource generation, and with relations that hold data from both sides

The outcome in `decision-record.md` is `Outcome Juju: fits`, so the candidates are Juju and Nomad.

## Criteria

| Question | Juju 4.1.0 | Nomad 2.1 |
| --- | --- | --- |
| Does it declare state in another way than Strimzi? | Yes. Applications, relations and offers, and no generation [1] | Partly. A job with a version, which allocations follow [6]. That is close to a Deployment and its pods |
| Can declared and observed state be read apart? | Yes. The application has a charm revision, and each unit reports its own [1][2] | Yes. The job has `Version`, and each allocation has `JobVersion` [6][7] |
| Is there a permission that can only read? | Yes. `read` on a model [3] | Yes. The `read` policy on a namespace [8] |
| Can it run on one machine? | Not checked. It needs a controller and a cloud | Yes. `nomad agent -dev` [9] |

Nomad is the easier one to run. Juju was chosen because it is less like Kubernetes, which makes it the harder test. The default in P5-F01 says to do that.

## Facts to read

Every call needs `read` on the model and nothing more. The fields are in the API schema of the release [1].

| Fact | API call | Permission | Type | Side |
| --- | --- | --- | --- | --- |
| Charm, revision and channel of an application | `Client.FullStatus`: `applications.*.charm`, `charm-rev`, `charm-channel` | model `read` | node `resource` | declared |
| Charm of a unit | `Client.FullStatus`: `applications.*.units.*.charm`. Empty if it is the application's own | model `read` | node `instance` | observed |
| Unit belongs to an application | `Client.FullStatus`: `applications.*.units` | model `read` | edge `runs` | observed |
| Machine, address and leader of a unit | `Client.FullStatus`: `units.*.machine`, `address`, `leader` | model `read` | node `instance` | observed |
| Relation with its interface and endpoints | `Client.FullStatus`: `relations[]` | model `read` | node `resource` | declared |
| Each side of a relation, with its data | `Application.UnitsInfo`: `relation-data[]` | model `read` | edge `member` | observed |
| Secret with its revision | `Secrets.ListSecrets`, `show-secrets` false | model `read` | node `material` | observed |
| Owner, expiry and grants of a secret | `Secrets.ListSecrets`: `owner-tag`, `latest-expire-time`, `access[]` | model `read` | edge `identity` | observed |
| Offer with its endpoints and number of connections | `Client.FullStatus`: `offers` | model `read` | node `resource` | declared |

Two rules for whoever writes the adapter:

- Relation data can hold passwords, because charms choose what to put there. Read the names of the keys and never keep the values.
- `show-secrets` needs `admin` [4], so a `read` account cannot reveal a secret even by mistake.

## Seeded divergence

An application declares one charm revision, and a unit still runs an earlier one.

1. Deploy an application with one unit, and wait until it is idle.
2. Stop the agent of the unit's machine.
3. Refresh the application to another revision.

Expected record: engine `juju`, kind `application`, namespace `<controller>/<model>`, name of the application, field `charm-revision/<unit>`, outcome `diverged`. The declared value is the application's revision and the observed value is the unit's.

**This has not been done by hand yet**, so step 5 of P5-F01 is open.

The observed value comes from the unit's agent, which reports the new charm before it installs it [2]. So it means that the unit has accepted the revision. A unit that fails during the installation would not be seen.

## Cannot be read

| Fact | Reason | Why |
| --- | --- | --- |
| Generation of any resource | `no_engine_signal` | Juju has none |
| Users with access to an offer, and its connections | `permission` | `ApplicationOffers.ListApplicationOffers` needs `admin` [5], and an admin can also write. The paper test in `juju-stress-test.md` placed these on `grant` and `member` edges, and did not check the permission |
| Subject of a secret | `secret_not_read` | A Juju secret can hold anything |
| Settings of the workload itself | `not_declarable` | The charm decides them |
| Whether a unit works | `no_engine_signal` | The charm sets most values of the workload status itself, so it is not used as observed state |
| Start of a divergence | `no_history` | Juju dates its status, and not the difference. The ledger can still give a minimum |

So the edge type `grant` has no readable use on this engine. No type is missing.

## Sources

1. `apiserver/facades/schema.json` in github.com/juju/juju at v4.1.0
2. `apiserver/facades/client/client/status.go` (`processUnit`) and `internal/worker/uniter/operation/deploy.go` (`Prepare`), same version
3. `docs/reference/model.md`, model `read` access, same version
4. `apiserver/facades/client/secrets/secrets.go` (`ListSecrets`), same version
5. `apiserver/facades/client/applicationoffers/applicationoffers.go` (`ListApplicationOffers`), same version
6. `content/nomad/v2.1.x/content/api-docs/jobs.mdx` in github.com/hashicorp/web-unified-docs
7. `content/nomad/v2.1.x/content/api-docs/allocations.mdx`, same place
8. `content/nomad/v2.1.x/content/docs/other-specifications/acl-policy.mdx`, same place
9. `content/nomad/v2.1.x/content/commands/agent.mdx`, same place
