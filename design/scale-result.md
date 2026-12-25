# Larger clusters

Run on 25 December 2026, on GitHub's free CI machines (2 CPUs and 8 GB each), with Strimzi 1.4.0 and Kafka 4.4.0. Every cluster was made for the test and thrown away. Voight read them with the credentials of `deploy/verifier-rbac.yaml`, and nothing was written with those.

| Test | Kubernetes | Brokers | Topics | Partitions | ACLs | Groups | Made differences | Found | One read |
|---|---|---|---|---|---|---|---|---|---|
| S01 | kind, one machine | 3 | 3,004 | 9,077 | 2,512 | 1,000 | 60 | 60 | 5 to 10 s |
| S02 | k3s, one machine | 3 | 104 | 662 | 162 | 300 | 15 | 15 | about 1 s |
| S04 | k3s, four machines | 8 | 1,604 | 9,682 | 1,012 | 400 | 75 | 75 | 5 s |
| S04 | k3s, five machines | 10 | 2,004 | 12,082 | 1,262 | 500 | 75 | 75 | 4 to 6 s |

In each of them:

- The healthy cluster gave no difference, and everything could be read.
- The made differences were found, and nothing else was. They are changed settings, added partitions and foreign ACLs. Topics that no `KafkaTopic` declares were made too. They are not differences: Voight lists them as not verifiable, as P2-F03 asks.
- Each difference joined to its own trace.
- After the repair there was no difference.
- With 100 ms of delay on the way to Kafka, everything was still read. S01 took 8 to 10 s, S02 4 s, and S04 13 s.

**A lost machine (S04, five machines).** One machine with two of the ten brokers was cut off for 150 seconds. 7,273 partitions had a replica there. Voight reported exactly those 7,273, and nothing once the machine was back.

**Faults on six brokers (S03).** The driver changed the configuration while a broker was killed and another was slowed down, and then restarted all brokers. No acknowledged message was lost, and there was no difference at the end. A broker could not be read for a moment while it was killed. The evidence says so.

## What the tests changed

Voight described groups on the newer protocol one at a time, all within one limit of 20 seconds. With many groups on a distant cluster that could run out of time. It now asks for them in one request. The groups in these tests have commits and no members, so many *active* groups on the newer protocol are not tested.

## How one cluster spans many CI machines

`.github/workflows/mesh.yml` starts when a branch `mesh/<n>` is pushed, and takes `n` machines, 2 to 19. Each machine finds its outside address with STUN, and WireGuard connects them directly. Then they join one k3s cluster. Some machines sit behind a network that gives every connection another port. They cannot be reached, and are left out. That happened to one machine in two of three runs.

Every machine counts towards the free minutes for the whole run. Five machines for 26 minutes cost about 130.

## Not shown

- A cluster with real traffic, or with years of history.
- More than ten brokers, or more than 12,107 partitions.
- Several regions. The delay was added on the machine that Voight ran on.
- Upgrades and restores at this size.
