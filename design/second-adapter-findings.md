# Findings about the second adapter

For P5-F02. **The adapter for Juju is not written.** It needs a running controller for every one of its steps, and none was available. All six cases fail in `./check P5-F02`.

What reading the source has already shown, before any adapter exists:

| Finding | Effect |
| --- | --- |
| The users of an offer and its connections need `admin` on the model, and an admin can write | They cannot be read with a read-only account, so `grant` has no use on Juju. The paper test did not check this |
| A unit reports its new charm before it installs it | The observed revision means "accepted", which is weaker than Strimzi's observed values |
| Relation data can hold passwords | The adapter may keep the names of keys only |
| Juju has no generation | `generation` is unknown in every record, as the paper test expected |
| `src/report` and `src/snapshot` have fields named after Strimzi, such as `strimzi_version` and `listeners` | The report of a second engine would have to leave them unknown. The graph and the record have no such field |

The last one matters most. The spec asks for the same snapshot shape, and that shape is not neutral today. It is written down here and not changed, because the report contract is frozen.

The sources are in `second-engine.md`.
