# Documentation

**Using it**

- [Set up read-only access](setup.md)
- [In a pipeline, and while watching](ci.md)
- [Upgrade plans](plan.md)
- [Restore drills](restore.md)
- [Replay](replay.md)
- [Read-only access to Kafka](../deploy/verifier-kafka-acls.md) and [to Kubernetes](../deploy/verifier-rbac.yaml)

**Solving a problem**

- [KafkaTopic is Ready, but the config is different in Kafka](problems/kafkatopic-ready-but-config-different.md)
- [Clients fail after Strimzi renews the cluster CA](problems/clients-fail-after-strimzi-ca-renewal.md)
- [A Kafka ACL that no KafkaUser declares](problems/kafka-acl-not-in-kafkauser.md)

**Understanding it**

- [How it works](how-it-works.md)
- [Reproduced failures](../reproductions/README.md)
- [Test results on larger clusters](../design/scale-result.md)
- [The data model](../design/graph-schema.md) and [the JSON contracts](../contracts/)
- [How long each change may take, and why](../design/bound-derivations.md)
- [Joining a finding to your traces](../design/join-result.md)

The files in `design/` are working notes with dates. Many mention a "note", a phase or an ID such as P2-F03. Those come from the project's specification, which is not in this repository. An ID is also the name of the directory in `tests/` with its acceptance cases.
