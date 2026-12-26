# Verify in a pipeline

```
voight check --ci --namespace kafka --cluster my-cluster \
  --kube-config verifier.kubeconfig --kafka-config verifier-kafka.json
```

Verify only reads. Give it the two identities in `deploy/`, and no others. Install it from the [releases](https://github.com/MannanSaood/voight/releases), or with `go install github.com/MannanSaood/voight@v0.1.0`. After [`voight setup`](setup.md), `voight check --ci` needs no other options.

The JSON report goes to standard output, and the text report to standard error.

## Exit codes

| Code | Meaning |
| --- | --- |
| 0 | No difference was found, or each one is still in flight |
| 1 | At least one difference of class `drift`, `operator_bug` or `identity_gap` |
| 2 | No result: a bad option, or one side of the cluster could not be read at all |

**A 0 does not mean that everything was checked.** The last line gives the number of items that could not be verified, and the report lists each one. To fail a pipeline on them, test `counts.unverifiable` in the JSON.

## The Kafka file

`voight setup` writes it for you. It holds paths, and no secrets of its own. A relative path starts from the directory of the file.

```json
{
  "bootstrap": ["broker.example:9094"],
  "ca_file": "ca.crt",
  "cert_file": "verifier.crt",
  "key_file": "verifier.key",
  "listeners": { "tls": "broker.example:9094" }
}
```

For SCRAM-SHA-512, use `username` and `password_file` in place of the certificate. `listeners` is needed only when the address in the Kafka resource cannot be reached from the pipeline.

## Without a ledger

`--ledger <file>` remembers how long each difference has been open. A new pipeline run usually has no such file, so ages print as `age unknown` and nothing is marked as late. The exit code is the same either way.

## Watching

```
voight check --watch --interval 60 --ledger ledger.json …
```

This prints one JSON line when something opens, changes, passes its bound or closes. The interval has no default. A change that the operator reverts between two runs is never seen, so a shorter interval sees more and asks the cluster more often. By default the operators look for such changes every two minutes.

## Other options

| Option | Use |
| --- | --- |
| `--checks topics,acls,groups,replication,identity` | Run only some checks |
| `--bounds <file>` | Set how long a kind of change may take. See `contracts/bounds.schema.json` |
| `--engine juju --connection <file>` | Read a Juju model in place of Strimzi. An experiment, see `design/second-adapter-findings.md` |
| `--save-snapshot <file>`, `--from-snapshot <file>` | Save what was read, or check a saved file without contacting a cluster |
