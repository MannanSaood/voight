# Restore drills

A drill fills a disposable cluster, backs it up, destroys it, restores it on a new one, and says whether the application is the same as before. Run one before any step that has no way back.

```
voight restore run --file drill.json --out <empty directory>
```

`run` does the drill, compares and reports. `drill` only does the first part. Both need Linux with Docker, kind and kubectl, and about 6 GB of free memory. They make their own clusters, and never use an existing one.

## Your two commands

You supply the backup and the restore. Each is a program with its arguments, in the drill file:

```json
{
  "start": [],
  "state": { "topics": [{ "name": "orders", "messages": 1000 }], "groups": ["orders-1"], "acls": [] },
  "backup": ["./backup.sh"],
  "restore": ["./restore.sh"],
  "limits": { "seed": 600, "backup": 600, "destroy": 300, "restore": 1800, "settle": 1800 }
}
```

`start` holds the custom resources to begin with, and `limits` is in seconds. The form is in `contracts/drill.schema.json`.

Each command gets these environment variables:

| Variable | Content |
| --- | --- |
| `KUBECONFIG` | An administrator's credential for the disposable cluster of that moment. The restore command gets the new cluster only |
| `VOIGHT_BACKUP_DIR` | An empty directory for the backup. The restore command gets the same one. It is deleted after the drill, and the drill never reads it |
| `VOIGHT_NAMESPACE`, `VOIGHT_CLUSTER` | Where Kafka is, and its name |

- The restore command finds the operator installed, and no Kafka. It must bring back the `Kafka`, `KafkaNodePool`, `KafkaTopic` and `KafkaUser` resources, also the users that the drill added.
- What the commands print goes to your terminal, and is not kept.
- The drill needs one listener of type `nodeport` with TLS in `start`.
- `fixtures/drill/` has a pair of commands that you can start from.

## Compare and report

```
voight restore compare --run <directory>
voight restore report --run <directory>
```

| File in the directory | Content |
| --- | --- |
| `before.json`, `after.json` | Snapshots, from `voight check --save-snapshot` |
| `messages.json` | The IDs that were written before and after the backup, and those found after the restore |
| `log.json` | The stages with their times. Only `report` needs it |

| Exit code | `compare` | `report` |
| --- | --- | --- |
| 0 | equivalent | restored |
| 1 | not equivalent | not restored |
| 2 | unknown, or an error | unknown, or an error |

## How to read the report

- **Verdict.** `not restored` if a stage failed or something differs. `unknown` if something could not be compared. Otherwise `restored`.
- **Time.** From the start of the restore until Verify finds nothing. It is the time of this drill, and not a promise for production.
- **Lost since the backup.** Messages written after it. They do not change the verdict.
- **Accepted changes.** What a restore may change, such as certificate serials. Read them, because you may disagree with one.
- **Could not be checked.** The owner of a certificate's Secret is always here, and does not change the verdict.

## What is compared

Topics with their settings, ACLs, replicas, committed offsets, messages, listener certificates and the clients that trust them.

Not compared:

- Other settings of the `Kafka` resource, including super users.
- The position of an end offset. The messages are compared instead.
- ACLs of a principal that is not a user. They make the result `unknown`.
- Clients in other namespaces.

A cluster without authorization always gives `unknown`, because its ACLs cannot be read.
