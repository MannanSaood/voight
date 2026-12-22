# Facts about versions

One file for each fact. The form is in `contracts/plan-fact.schema.json`.

**No person has checked these yet.** An AI assistant opened every source on the date in `checked_on` and wrote the entries, so `read_by` is `assistant`. Read a source yourself before you rely on its fact, and then change `read_by` to `person`.

## How to read one

- Both ends of a range belong to it. `1.34` covers every patch of 1.34. `none known` means that no end was known on that date.
- For an upgrade or a downgrade, `reversibility` is the class of the step.
- For a skew, `engine` names two engines, such as `strimzi+kafka`. `reversible` means that the pair is supported, and `no-path` that it is not.
- `inferred` names what the source does not say itself. If it is null, the source says all of it.
- A `no-path` fact without a condition refuses a target. With a condition, the tool cannot judge it, so the plan is `incomplete` until a person has.
- Certificates use three engine names: `strimzi-managed-ca`, `own-ca`, and `own-ca-without-renewal` for one that nobody plans to renew. Their versions are those of Strimzi.

## Limits to know about

- **No fact means unknown**, and never that something is allowed.
- The Kubernetes facts are for clusters made with kubeadm. A managed service has its own rules.
- The distance allowed between kubelet and API server is not a range, so it is not entered and the plan does not check it.
- Going from Strimzi before 1.0.0 to 1.x needs a conversion of the resources first. That path is not entered.
- Strimzi 1.0.0 and 1.3.0 have no Kafka entries. 1.0.1 and 1.3.1 do.
- Some links go to a branch, because the project has no fixed page for each version. Their text can change.

## When a source changes

Add `needs_check` with a short text. The fact then counts as unknown until someone reads the source again and updates `checked_on`.
