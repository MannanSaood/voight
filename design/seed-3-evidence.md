# Seed 3 evidence

Can a stale consumer be proved with the permissions in note 8.3? These are all the facts that Verify could read about the four consumers after a real renewal of the cluster CA on Strimzi 1.4.0. They come from `fixtures/seeds/seed-3/snapshot.json`, taken on 24 December 2026. Times are UTC.

| Fact | Read operation | `stale` | `restarted` | `reloading` | `stale-mounted` |
| --- | --- | --- | --- | --- | --- |
| How the pod gets the CA Secret | `list pods` | `subPath` | `subPath` | whole volume | whole volume |
| When its container started | `list pods` | 20:15:07 | 20:39:36 | 20:15:07 | 20:15:07 |
| Labels and `strimzi.io` annotations | `list pods` | Nothing about the CA | The same | The same | The same |
| Ready | `list pods` | Yes | Yes | Yes | Yes |
| Member of the group `orders` | Kafka `DescribeGroups` | One of four members | One of four | One of four | One of four |
| Address of the group member | Kafka `DescribeGroups` | 10.244.0.1 | 10.244.0.1 | 10.244.0.1 | 10.244.0.1 |

The four members have the same client ID and the same address, because they connect through a node port. Group membership does not tell them apart.

| Fact about the cluster | Read operation | Before | After |
| --- | --- | --- | --- |
| Start date of the presented CA certificate | TLS handshake | 18:34:12 | 20:25:31 |
| Name of that CA | TLS handshake | `cluster-ca v0` | `cluster-ca v0` |
| `strimzi.io/cluster-ca-cert-generation` on each broker | `list pods` | 0 | 1 |
| `strimzi.io/cluster-ca-key-generation` on each broker | `list pods` | 0 | 0 |
| Kafka resource's condition | `get kafka` | Ready | Ready |

## What the rule gives

| Consumer | Verdict | Is it true? |
| --- | --- | --- |
| `stale` | Gap | Yes. Its file is the old certificate |
| `restarted` | On the edge | Yes. Its file is the new one |
| `reloading` | Not known | It holds the new one. No permitted read shows that |
| `stale-mounted` | Not known | It holds the old one in memory. No permitted read shows that |

**The last two columns of the first table are the same.** One of those consumers is stale and the other is not, so any answer other than "not known" would be a guess. The administrator checked the files. Verify did not see them.

After the renewal the Kafka resource was `Ready`, while one consumer was set to fail later.

Separable: yes
