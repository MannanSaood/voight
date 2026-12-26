# Documentation

**Using it**

- [Verify, in a pipeline and while watching](ci.md)
- [Upgrade plans](plan.md)
- [Restore drills](restore.md)
- [Replay](replay.md)
- [Read-only access to Kafka](../deploy/verifier-kafka-acls.md) and [to Kubernetes](../deploy/verifier-rbac.yaml)

**Understanding it**

- [How it works](how-it-works.md)
- [Reproduced failures](../reproductions/README.md)
- [Test results on larger clusters](../design/scale-result.md)
- [The data model](../design/graph-schema.md) and [the JSON contracts](../contracts/)
- [How long each change may take, and why](../design/bound-derivations.md)
- [Joining a finding to your traces](../design/join-result.md)

The files in `design/` are working notes with dates. Many mention a "note", a phase or an ID such as P2-F03. Those come from the project's specification, which is not in this repository. An ID is also the name of the directory in `tests/` with its acceptance cases.
