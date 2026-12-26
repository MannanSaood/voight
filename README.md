<p align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="docs/images/logo-dark.svg">
    <img src="docs/images/logo-light.svg" alt="Voight" width="380">
  </picture>
</p>

<p align="center">
  <strong>Find out why your Kafka cluster is not what you declared.</strong><br>
  A read-only command line tool for Apache Kafka on Kubernetes with <a href="https://strimzi.io">Strimzi</a>.
</p>

<p align="center">
  <a href="https://github.com/MannanSaood/voight/actions/workflows/checks.yml"><img src="https://github.com/MannanSaood/voight/actions/workflows/checks.yml/badge.svg" alt="checks"></a>
  <a href="https://github.com/MannanSaood/voight/releases/latest"><img src="https://img.shields.io/github/v/release/MannanSaood/voight" alt="release"></a>
  <img src="https://img.shields.io/badge/Strimzi-1.4.0-19B3A6" alt="Strimzi 1.4.0">
  <img src="https://img.shields.io/badge/Kafka-4.4.0-F2A33A" alt="Kafka 4.4.0">
  <img src="https://img.shields.io/badge/Go-1.25-1B2430" alt="Go 1.25">
  <a href="LICENSE"><img src="https://img.shields.io/badge/license-Apache--2.0-blue" alt="Apache 2.0"></a>
</p>

You declare topics, users and certificates in YAML, and Strimzi says `Ready`. Voight asks the brokers themselves. Where the two disagree, it tells you what is wrong, why it stays wrong, and what to do.

```console
$ voight why orders
Topic orders: retention.ms is 1000 (1 second) in Kafka. You declared 604800000 (7 days).

  Why        PROVEN. The operator is paused for the KafkaTopic resource orders, so it corrects nothing here.
  Leads to   Kafka may delete messages after 1 second, sooner than you asked.
  Do         Find out why it was paused. Then let the operator work again:
               kubectl annotate kafkatopic orders -n kafka strimzi.io/pause-reconciliation-
             If Kafka has the value you want, change the KafkaTopic instead.
  Evidence   annotation strimzi.io/pause-reconciliation: "true"
             source of the broker's value: DYNAMIC_TOPIC_CONFIG
```

`PROVEN` means that the cluster itself shows the reason. If nothing shows it, Voight says `UNKNOWN` and does not guess.

## Try it now, without a cluster

On Linux or macOS, this puts the `voight` program in the current directory:

```
curl -fsSL https://github.com/MannanSaood/voight/releases/latest/download/voight_$(uname -s | sed 's/Darwin/macos/;s/Linux/linux/')_$(uname -m | sed 's/x86_64/amd64/;s/aarch64/arm64/').tar.gz | tar xz voight
./voight demo
```

On Windows, download `voight_windows_amd64.zip` from the [releases](https://github.com/MannanSaood/voight/releases/latest). If you have [Go](https://go.dev/dl/), `go install github.com/MannanSaood/voight@latest` works everywhere.

To type `voight` without the `./`, as below, move the program to a directory in your `PATH`.

The demo explains a problem that was recorded on a real test cluster. There are four of them.

## Use it on your cluster

**1. Give Voight read-only access.** This prints a script. Read it, then run it with your own `kubectl`:

```
voight setup --namespace kafka --cluster my-cluster > setup.sh
bash setup.sh
```

**2. Ask.**

```
voight why            # everything that is wrong
voight why orders     # one topic, user, client or listener
voight check          # the full report
```

The script expects a listener called `tls` that takes client certificates, and a machine that can reach it. Otherwise see [setup](docs/setup.md).

## Questions

### Who is it for?

People who run Kafka with Strimzi, and people who are on call for it. You need not know Voight's internals, or much about Kafka's.

### When do I use it?

- Something is wrong with a topic, a permission or a certificate, and the YAML looks right.
- You are about to renew a CA, or to upgrade, and want to know who would break.
- In a pipeline or on a schedule, to hear about it first: `voight check --ci` exits with 1 on a difference.

### Does Strimzi not correct this by itself?

Often it does: about every two minutes it puts topics and users back to what you declared. Voight is for the rest. The operator may be paused or stuck, a topic may have no `KafkaTopic` at all, or the problem may be in a client, which Strimzi does not manage.

### What does it find?

| Problem | Example |
| --- | --- |
| Topics that differ | [`KafkaTopic` is `Ready`, but retention is different in Kafka](docs/problems/kafkatopic-ready-but-config-different.md) |
| Permissions nobody declared | [An ACL that no `KafkaUser` grants](docs/problems/kafka-acl-not-in-kafkauser.md) |
| Clients that will fail after a CA renewal | [A pod that still trusts the old CA](docs/problems/clients-fail-after-strimzi-ca-renewal.md) |
| Certificates that are not being renewed | A listener inside its renewal window |
| Replicas that are behind | A partition without all its in-sync replicas |

### How is it different from other ways to look?

| | Compares | Does not see |
| --- | --- | --- |
| `kubectl get kafkatopic` | nothing: it shows what the operator last reported | what the brokers do now |
| Argo CD, Flux | Git with the Kubernetes resources | the brokers and the clients |
| `kafka-configs.sh`, `kafka-acls.sh` | nothing: they list what the brokers have | what you declared |
| **Voight** | the Strimzi resources with the brokers, and with client pods in the same namespace | [what it lists as not checked](docs/how-it-works.md) |

### Can it break anything?

It has no permission to. It cannot change anything, read a Secret or read a message. [Kubernetes role](deploy/verifier-rbac.yaml), [Kafka grants](deploy/verifier-kafka-acls.md).

### Where does it run?

On your machine or in a pipeline. Nothing is installed in the cluster except the read-only identity, and nothing is sent anywhere else.

### How far can I trust it?

It is new, and **nobody has run it on a production cluster yet**. All of this was shown on test clusters:

- **Size:** up to 10 brokers, 2,004 topics and 12,082 partitions, read in about 5 seconds. Every difference made on purpose was found, and nothing else was reported. [Details](design/scale-result.md)
- **False alarms:** none in 20 healthy runs of one operation on a small cluster.
- **Known failures:** three public ones were reproduced. Voight saw one and **missed two**. [Which, and why](reproductions/README.md)
- **Versions:** Strimzi 1.4.0 and Kafka 4.4.0. Others may work, and that is unknown.
- **Not checked:** broker settings in `spec.kafka.config`, quotas, Cruise Control, Connect and MirrorMaker. What it could not check is always listed, and never counted as healthy.

If you try it on a real cluster, please [open an issue](https://github.com/MannanSaood/voight/issues) and say how it went.

## Rehearse on a throwaway cluster

Three more commands make their own disposable clusters, and never touch yours. They need Linux with Docker, kind and kubectl.

| Command | Answers |
| --- | --- |
| [`voight plan`](docs/plan.md) | What happens if I upgrade, and which steps have no way back? |
| [`voight restore`](docs/restore.md) | Do my backup scripts really bring everything back? |
| [`voight replay`](docs/replay.md) | Can I make this failure happen again? |

No person has checked the version facts that `voight plan` uses. See [facts/README.md](facts/README.md).

## More

[Website](https://mannansaood.github.io/voight/) · [Documentation](docs/README.md) · [How it works](docs/how-it-works.md) · [Results and design notes](design/)

Bug reports are welcome, and so are failures that you would like to see reproduced. `go test ./...` runs what needs no cluster.

[Apache 2.0](LICENSE). The name comes from the Voight-Kampff test in *Blade Runner*, which finds out whether something is what it claims to be. This project is not connected to the film, Strimzi or Apache Kafka.
