<p align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="docs/images/logo-dark.svg">
    <img src="docs/images/logo-light.svg" alt="Voight" width="380">
  </picture>
</p>

<p align="center">
  <strong>Does your Kafka cluster do what it declares?</strong><br>
  Voight compares your <a href="https://strimzi.io">Strimzi</a> resources with the running brokers. It only reads.
</p>

<p align="center">
  <a href="https://github.com/MannanSaood/voight/actions/workflows/checks.yml"><img src="https://github.com/MannanSaood/voight/actions/workflows/checks.yml/badge.svg" alt="checks"></a>
  <img src="https://img.shields.io/badge/Strimzi-1.4.0-19B3A6" alt="Strimzi 1.4.0">
  <img src="https://img.shields.io/badge/Kafka-4.4.0-F2A33A" alt="Kafka 4.4.0">
  <img src="https://img.shields.io/badge/Go-1.25-1B2430" alt="Go 1.25">
  <a href="LICENSE"><img src="https://img.shields.io/badge/license-Apache--2.0-blue" alt="Apache 2.0"></a>
</p>

A `KafkaTopic` says `Ready`. That does not mean the broker keeps the messages for seven days, that nobody added an ACL by hand, or that your clients trust the new certificate. Voight asks the brokers, and tells you where the two sides disagree.

```console
$ bin/verify --from-snapshot fixtures/seeds/seed-1/snapshot.json
Cluster my-cluster in namespace kafka, read at 2026-12-24T20:04:30Z

Divergences: 1

- drift: strimzi|KafkaTopic|kafka|orders|config.retention.ms|application
  declared: 604800000
  observed: 1000
  open for: age unknown
  allowed:  180 seconds, derived from Topic Operator reconciliation interval 120s plus Kafka admin client API timeout 60s
  meaning:  drift, or a change that was never applied
  evidence: source of the broker's value: DYNAMIC_TOPIC_CONFIG
…
```

That is a recording from a real test cluster, and it is in this repository. With [Go](https://go.dev/dl/) installed you can run the same command now, without a cluster.

## What it checks

| Check | Example of what it finds |
| --- | --- |
| Topics | A retention time that was changed on the broker, or a partition count that never arrived |
| ACLs | A permission that no `KafkaUser` grants |
| Replication | Partitions that have fewer in-sync replicas than they should |
| Consumer groups | State, members and lag, as observations |
| Certificates | A listener that is close to its expiry, and a client that still holds the **old** CA |

Each difference gets one class (`drift`, `operator_bug`, `identity_gap`, `in_flight`), how long it has been open, and how long the operator may take before it counts as late.

**What it could not check is part of the report.** A value that Voight may not read, or that Strimzi does not expose, is listed with the reason. It is never counted as healthy.

## Use it on a cluster

1. Give Voight its own read-only identities: the Kubernetes role in [`deploy/verifier-rbac.yaml`](deploy/verifier-rbac.yaml) and the Kafka grants in [`deploy/verifier-kafka-acls.md`](deploy/verifier-kafka-acls.md). Neither can read a Secret or a message, or change anything.
2. Write the [Kafka connection file](docs/ci.md#the-kafka-file).
3. Run it:

   ```
   bin/verify --namespace kafka --cluster my-cluster \
     --kube-config verifier.kubeconfig --kafka-config verifier-kafka.json
   ```

`--ci` prints JSON and exits with 1 on a difference. `--watch` keeps running and prints a line for each change. See [docs/ci.md](docs/ci.md).

## The other tools

These never touch your cluster. They make disposable ones, and need Linux with Docker, kind and kubectl.

| Tool | What it does |
| --- | --- |
| [`bin/replay`](docs/replay.md) | Runs operations and faults on a throwaway cluster, watches what breaks, and saves a run that others can repeat |
| [`bin/plan`](docs/plan.md) | Writes the steps of an upgrade, says which have no way back, and tries them on a small copy |
| [`bin/restore`](docs/restore.md) | Runs *your* backup and restore scripts on a throwaway cluster, and says whether everything came back |

## How far to trust it

Voight is new. This is what has been shown, all on test clusters made in CI:

- **Size:** up to 10 brokers, 2,004 topics and 12,082 partitions, read in about 5 seconds. Every difference made on purpose was found, and nothing else was reported. [Details](design/scale-result.md)
- **False alarms:** none in 20 healthy runs of one operation on a small cluster.
- **Reproduced failures:** three public ones, 3 of 3 times each. Voight saw one of them and **missed two**. [Which, and why](reproductions/README.md)

And this has not:

- **Nobody has run it on a production cluster yet.** If you do, please [open an issue](https://github.com/MannanSaood/voight/issues) and say how it went.
- It is tested with Strimzi 1.4.0 and Kafka 4.4.0. Other versions may work, and that is unknown.
- It does not check broker settings in `spec.kafka.config`, quotas, Cruise Control, Connect or MirrorMaker. The report lists them.
- No person has checked the version facts that `bin/plan` uses. See [facts/README.md](facts/README.md).

## More to read

[Documentation](docs/README.md) · [How it works](docs/how-it-works.md) · [Results and design notes](design/)

Voight can also read [Juju](https://juju.is) models, as an experiment that tests whether its data model fits an engine without Kubernetes objects. See [the findings](design/second-adapter-findings.md).

## Contributing

Bug reports, and reports of failures that you would like to see reproduced, are welcome. `go test ./...` runs what needs no cluster. `./check <id>` runs the acceptance cases of one feature, and counts a case that was not run as failed.

## License

[Apache 2.0](LICENSE).

The name comes from the Voight-Kampff test in *Blade Runner*, which looks closely at an eye to find out whether something is what it claims to be. This project is not connected to the film, Strimzi, Apache Kafka or Juju.
