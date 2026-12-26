# Set up read-only access

```
voight setup --namespace kafka --cluster my-cluster > setup.sh
bash setup.sh
```

`voight setup` contacts nothing. It prints a script that you read and run with your own `kubectl`. You need the right to create a Role and a KafkaUser, and to read Secrets in that namespace.

## What the script does

1. It makes a ServiceAccount with a [read-only Role](../deploy/verifier-rbac.yaml).
2. It makes a KafkaUser that [may only describe](../deploy/verifier-kafka-acls.md).
3. It saves the credentials of those two in `.voight/`, with a file that tells Git to ignore them. Your own credential is not saved.

Voight looks for `.voight/` in the directory where you run it. The Kubernetes token expires after a day. Run the script again for a new one.

## If it does not fit

| Case | Do this |
| --- | --- |
| The listener has another name | `--listener external` |
| Its address cannot be reached from your machine | `--bootstrap host:port`. The brokers' own addresses must be reachable too |
| The listener uses SCRAM-SHA-512 | Make the user yourself, and use `username` and `password_file` in the [Kafka file](ci.md#the-kafka-file) |
| You keep credentials elsewhere | Give `--namespace`, `--cluster`, `--kube-config` and `--kafka-config` |

## Remove it

```
kubectl -n kafka delete kafkauser/voight-verifier serviceaccount/voight-verifier role/voight-verifier rolebinding/voight-verifier
rm -r .voight
```
