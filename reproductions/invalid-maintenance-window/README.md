# One invalid maintenance window

A cluster has two maintenance windows. The first is not a valid cron expression, and the second is always open. A renewal of the cluster CA is asked for, and it never happens.

- **Report:** [strimzi-kafka-operator#13460](https://github.com/strimzi/strimzi-kafka-operator/issues/13460), open. A maintainer agreed that the behaviour is wrong
- **Versions here:** Strimzi 1.4.0, Kafka 4.4.0, Kubernetes 1.37.0
- **Cause, from the 1.4.0 source:** the operator reads the windows in order. At the first one that it cannot read it stops and says that no window is open.

## What this shows, and what it does not

- The run asks for the renewal with the documented annotation `strimzi.io/force-renew`, because a real certificate would take months to come due. The operator uses the same windows for both.
- The limit of 900 seconds is ours, in `bounds.json`. Strimzi gives none.

## Would you have noticed?

**No.** The certificate is still valid for a year, so nothing is wrong with it yet, and Voight says nothing. It would speak up 30 days before the end. It cannot see the request either: that is on a Secret, and Voight never reads those.

## Control

The same cluster without the invalid line. The renewal arrives on every broker, under the same limit.

## Run it

```
bin/replay file reproductions/invalid-maintenance-window/replay.json --bounds reproductions/invalid-maintenance-window/bounds.json --times 3
```
