# A certificate that nobody renews

The only maintenance window opens in 2099. A renewal of the cluster CA is asked for, and the operator puts it off without an error.

- **This is a pattern, and not a bug in Strimzi.** It does what it was told. It follows the public report of [an expired load balancer webhook certificate at PortSwigger](https://github.com/portswigger-cloud/postmortems/blob/main/2026/01/load-balancer-webhook-certificate-expiry.md), where nothing renewed a certificate and nothing said so. That was another system with another cause. This is not a copy of that incident
- **Versions here:** Strimzi 1.4.0, Kafka 4.4.0, Kubernetes 1.37.0

## What this shows, and what it does not

- It shows that the renewal does not come. It does not show the outage, which would take until the certificate ends.
- The limit of 900 seconds is ours, in `bounds.json`.

## Would you have noticed?

**No, not at this moment.** The certificate has a year left, so Voight has nothing to report. With 30 days left it reports the certificate as due for renewal. That part is shown by seed 4 in `fixtures/seeds/`, and not by this run.

## Control

The same cluster with a window that is always open. The renewal arrives on every broker, under the same limit.

## Run it

```
bin/replay file reproductions/unrenewed-certificate/replay.json --bounds reproductions/unrenewed-certificate/bounds.json --times 3
```
