# Findings about the second adapter

For P5-F02. The adapter for Juju is in `src/adapters/second/`. It was run on 26 December 2026 in CI, on a Juju 4.1.0 controller on LXD with two small charms. A healthy model gives no divergence. A unit that never joined a declared relation gives one record, and none after it has joined.

No frozen contract was changed, and the classes and the report are the ones that Strimzi uses. That does not make the fit good. This is where it was poor:

| Finding | Effect |
| --- | --- |
| **Juju does not show which charm a unit really runs.** Version 4.1.0 has a field for it, and fills it with the charm of the application | A unit that is behind on an upgrade cannot be seen. The first planned seed was exactly that, and the run found nothing. Each report lists the charm of each unit as not verified |
| Offers need `admin` on the model, and an admin can write. `FullStatus` leaves them out for other accounts, and does not say so | Offers, their users and their connections cannot be read with a read-only account, so `grant` has no use on Juju. A reader who trusts `FullStatus` would think that there are none |
| Juju has no generation and no date for a difference | Nothing is ever `in_flight` on the engine's word, so a unit that is about to join is reported as `drift`. A ledger gives a minimum age, and a bound has to be given by hand |
| A relation has a number and a name. A new relation with the same name has another number | The key uses the number. If a relation is removed and made again, the record gets a new key |
| Whether a unit has to join depends on the scope of the relation. In container scope it joins only its neighbour | Those are listed as not verified. The graph has no place for the scope |
| Relation data can hold passwords | The adapter keeps the names of the keys, and never a value |
| The workload status is what the charm says about itself | It is not used, so nothing says whether a unit works |
| `src/report` and `src/snapshot` have fields named after Strimzi, such as `strimzi_version` and `listeners` | They are unknown or empty for Juju. The graph and the record have no such field |

The last one matters for a third engine: the shape of the snapshot and the report is not neutral. It is written down here and not changed, because the report contract is frozen.

## Not tried

A model with subordinate charms, a relation to another model, Kubernetes as the cloud, and any other version of Juju. The code for subordinates and other models was written from the source and has not met a real one.

The sources are in `second-engine.md`.
