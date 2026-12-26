# Reproduced failures

Three failures that other people described in public, each made again on throwaway clusters from one file. For each: does it come back every time, and would Voight have told you?

Strimzi 1.4.0, Kafka 4.4.0, Kubernetes 1.37.0, in CI, December 2026.

| Failure | Source | Reproduced | Seen by Voight | Lead time |
| --- | --- | --- | --- | --- |
| [Mixed replica counts](mixed-replica-counts/README.md): a topic is `Ready` with a replica missing | [strimzi#13286](https://github.com/strimzi/strimzi-kafka-operator/issues/13286) | 3 of 3 | **Yes** | 50 seconds |
| [One invalid maintenance window](invalid-maintenance-window/README.md) stops every certificate renewal | [strimzi#13460](https://github.com/strimzi/strimzi-kafka-operator/issues/13460) | 3 of 3 | **No** | none |
| [A certificate that nobody renews](unrenewed-certificate/README.md) | [Pattern from PortSwigger](https://github.com/portswigger-cloud/postmortems/blob/main/2026/01/load-balancer-webhook-certificate-expiry.md), not a Strimzi bug | 3 of 3 | **No** | none |

**Detected: 1 of 3.** Three cases are far too few for a rate that says anything in general.

**False alarms: 0 in 20 healthy runs.** Each run made a new cluster and put one partition on the same three brokers in another order. It is one operation on one small cluster, so it says nothing about others. They ran on 25 December. The test cluster was changed on 26 December, so that its controller keeps its data when it restarts, and the 20 runs are being repeated on it.

## Why two were missed

Both leave the cluster healthy for now. The old certificate is valid for a year, and the request to renew it is an annotation on a Secret, which Voight never reads. Replay knows that a renewal was asked for, because it asked. Voight does not. It reports a certificate that is within its renewal window, which is 30 days by default, so it would speak up long after the first renewal was put off.

These two also look the same from outside, because both end in a window that never opens. They have different causes: one is a bug, the other is a setting that does what it says.

## What the lead time means

The seconds between the first line that Voight printed and the moment that Replay called the run broken. Here that moment is the end of the limit, which we chose. It is not the time before an outage.

## What counts

- The run breaks an invariant, and `bin/replay file` gives the same result on three new clusters.
- A control passes. For the certificates it is the same cluster with a valid window that is always open, and nothing else is different. For the topic it is a move to three brokers in place of two.
- Each limit that is ours is in `bounds.json`, because Strimzi gives none for these.

How they were chosen, and the ones that were not: [design/reproduction-candidates.md](../design/reproduction-candidates.md).
