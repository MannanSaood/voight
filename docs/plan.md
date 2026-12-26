# Upgrade plans

Plan writes the steps of an upgrade in order, and says for each whether there is a way back. It never runs them, and it only reads your cluster.

`voight plan shadow` runs the steps on a disposable copy that it makes on your machine and removes afterwards. It gets a saved snapshot, and no credential for your cluster.

## Build a plan

```
voight plan build --target target.json --out plan.json --from-snapshot snapshot.json
```

Instead of `--from-snapshot`, it takes the same connection options as `voight check`.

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

## Run it on a shadow

```
voight plan shadow --plan plan.json --from-snapshot snapshot.json --out <empty directory> --with-rollback --max-wait 900
```

This needs Linux with Docker, kind and kubectl, and about 6 GB of free memory.

- Give it the snapshot that the plan was built from.
- After each step, Verify must find no difference, the new version must run, and every client must still trust its listener. The test messages must also still be there.
- The shadow keeps its data when a pod restarts. If your cluster uses `ephemeral` storage, the shadow does not show what you would lose: an upgrade of Strimzi restarts every pod. The snapshot has no storage type, so Plan cannot warn you.
- `--with-rollback` also runs each reversible step back, compares, and runs it forward again.
- `--max-wait` is for a step whose bound is not known.
- The shadow is smaller than your cluster. `shadow.json` lists how, and the report repeats it.
- Steps for Kubernetes and cert-manager are not run.
- On 25 December 2026 one real run passed in CI: Strimzi 1.3.1 to 1.4.0, back, and forward again, then Kafka 4.3.2 to 4.4.0. All test messages were kept. The original was a handwritten snapshot of a small cluster, not a real one.
- For Strimzi it applies the released installation files on the server side, where the plan's command says `kubectl replace`.

Exit code 0 means every step was done, 1 that one failed, and 2 that there was no usable shadow.

## Report

```
voight plan report --run <directory> --out <empty directory>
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
