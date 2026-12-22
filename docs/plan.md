# Upgrade plans

Plan writes the steps of an upgrade in order, and says for each whether there is a way back. It never runs them, and it only reads your cluster.

**The shadow run does not work yet.** This version cannot create a disposable cluster, so `bin/plan shadow` checks the plan and ends with exit code 2. A plan with steps therefore gets no further than `incomplete` in the report.

## Build a plan

```
bin/plan build --target target.json --out plan.json --from-snapshot snapshot.json
```

Instead of `--from-snapshot`, it takes the same connection options as `bin/verify`.

```json
{
  "window": { "start": "2027-01-15T22:00:00Z", "end": "2027-01-16T04:00:00Z" },
  "current": { "kubernetes": "1.37.1" },
  "target": { "strimzi": "1.4.0", "kafka": "4.4.0" },
  "rotations": []
}
```

- `current` is for Kubernetes and cert-manager. The verifier has no access to those versions, so you state them.
- `rotations` names each TLS listener whose certificate comes from your own CA and that you will renew in the window.

## Report

```
bin/plan report --run <directory> --out <empty directory>
```

It reads `plan.json`, `shadow.json`, `checkpoint-<step>.json`, `rollback-<step>.json` and `records.jsonl`. The result is one folder with `report.md` and `evidence.json`, to attach to a change request.

## Verdicts

| Verdict | Exit code | A plan | A report |
| --- | --- | --- | --- |
| `go` | 0 | Every step is covered by a fact | Every checkpoint was met, and every way back was tested |
| `no-go` | 1 | A fact forbids the target, or Verify finds a difference now | Also: a checkpoint was not met, or a rollback did not restore the state |
| `incomplete` | 2 | Something needed is not known | Also: something was not run |

`go` says what was tested, and on what. It does not say that the upgrade is safe.

## Before you rely on it

- **No person has checked the facts yet.** An AI assistant read the sources. See `facts/README.md`.
- The version of Kafka in a plan is the declared one. The verifier cannot see what the brokers run.
- A one-way step is allowed in a `go`. It is called out, and you decide. Run a restore drill first, see `restore.md`.
- Clients in other namespaces are not seen. The report lists that every time.
- The certificate of the clients CA is not presented by any listener, so its expiry is not checked.
- The commands are a start. Follow the source of each fact for the whole procedure.
