# Seed findings

Measured on 24 and 25 December 2026 on the fixture: Strimzi 1.4.0, Kafka 4.4.0, three brokers, on one very busy laptop. The scripts are in `fixtures/seeds/`. All four seeds can be created, and all four were undone.

| Seed | What changes | The failure that follows | Paused |
| --- | --- | --- | --- |
| 1 | `retention.ms` of topic `orders` is 1000 on the broker. The KafkaTopic says seven days | Kafka deleted 30 messages, at its next check for old ones | Yes |
| 2 | The user `consumer` may write to `orders`. Its KafkaUser only lets it read | The consumer's own client wrote a message | Yes |
| 3 | The cluster CA certificate is renewed, and `stale` still has the old one | The consumer's own client could no longer connect once the CA's **key** was replaced. An expired certificate alone did not stop it | No |
| 4 | The listener's certificate expires inside the rotation window, and the operator is paused | The consumer's own client refused an expired certificate from the same CA: `certificate_expired` | Yes |

## How long seeds 1 and 2 last without a pause

| Seed | First try | Second try |
| --- | --- | --- |
| 1 | 4 seconds | 51 seconds |
| 2 | 71 seconds | 28 seconds |

`bin/verify --watch --interval 1` measured the time from its first sight of the change to the end of it. The operators make a full pass every 120 seconds, so the time depends on when the change falls between two passes. **Two tries for each seed show that the operator reverts them. They do not show the longest time.** Each seed pauses its own resource with `strimzi.io/pause-reconciliation`, and `expected.json` says so.

## Seed 3

A renewal keeps the CA's key. All four consumers were running ten minutes before it, and `restarted` was restarted more than six minutes after.

| Consumer | How it gets the CA | Its file after the renewal | Verify says |
| --- | --- | --- | --- |
| `stale` | `subPath` | The old certificate | Gap, proved |
| `restarted` | `subPath` | The new one | On the edge |
| `reloading` | Whole Secret | The new one | Not known |
| `stale-mounted` | Whole Secret, read once at the start | The new one, but the process read the old one | Not known |

**`stale` connected after the renewal, and an expired CA certificate did not stop it either.** Its Java client accepted its own CA certificate with an end date in 2020. The test with OpenSSL in `feasibility-evidence.md` had refused one. So the old certificate's end date is not when this consumer fails. The next step in the CA's life is: after the CA's key was replaced (`strimzi.io/force-replace`), the consumer was first refused after about half an hour (1,810 and 1,889 seconds in two tries), on a very slow machine. The error was `PKIX path building failed`. The brokers move to the new key in several restarts, so a faster cluster will take less time.

This limits what a warning about seed 3 means. A Java consumer with an old certificate keeps working until the key is replaced. Other clients may fail at the end date. Verify cannot see which kind a consumer is.

The operator does all this by itself after the annotation `strimzi.io/force-renew` on the Secret `my-cluster-cluster-ca-cert`. It restarted each broker once.

## Seed 4

Certificates last a year on the fixture. The seed does not wait for that. It makes the window longer (`renewalDays: 400`), and pauses the Kafka resource so that the operator does not renew. **The dates are real and the window is unusual.** The expired certificate in the failure test comes from a stand-in server, because the real one is valid until December 2027. The same server with a valid certificate was accepted.

## What the seeds changed in Verify

- **A paused resource is no longer `in_flight`.** The operator does not look at it, so its status stays behind for ever. Verify had read that as a change on its way, and gave seed 4 the wrong class.
- **A workload is named after its Deployment.** Verify had used the ReplicaSet's name, which is new after every rollout.

No `expected.json` was changed after a run.

## Before you use the seeds

- `seed-2/fails-later` and `seed-1/fails-later` write to the topic `orders`.
- The verifier trusts the CA certificate in `fixtures/cluster/.state/ca.crt`. The scripts of seed 3 write the new one there.
