# Replay

Replay makes a small Kafka cluster, does something to it, and watches it with Verify the whole time. A run can be saved as one file, so that somebody else gets the same failure on their own machine.

It never touches an existing cluster. It accepts no kubeconfig, and it only writes to a cluster that it made and marked itself. It needs Linux with Docker, kind and kubectl, and about 6 GB of free memory.

## Run something

```
voight replay run --sequence sequence.json --out <empty directory>
```

```json
{
  "max_wait_seconds": 300,
  "operations": [
    {
      "id": "new-order",
      "type": "partition-reassignment",
      "target": { "kind": "KafkaTopic", "name": "orders" },
      "arguments": { "partition": 1, "replicas": [0, 2, 1] },
      "precondition": "partition 1 has three replicas",
      "postcondition": "partition 1 is on the listed brokers"
    }
  ]
}
```

| Option | Use |
| --- | --- |
| `--faults <file>` | Faults to add before, during or after an operation. The form is in `contracts/fault.schema.json` |
| `--start <file>` | The resources to begin with, instead of the default ones in `src/lab/start.json` |
| `--bounds <file>` | How long a change may take, where Strimzi gives no limit. The form is in `contracts/bounds.schema.json` |
| `--run-seed <number>` | Decides every random choice, such as which broker is killed |

**Operations:** rolling restart, broker restart, scale, topic setting, certificate renewal, partition reassignment, ACL change, and deleting and creating a topic again.

**Faults:** killed broker, slow replica, cut network, stopped node, and an API server that conflicts, throttles, times out, drops watches, lets leases expire or has a dead webhook.

[Operations and faults](../design/operations.md) says how each is made, and what proves that it had an effect.

## What is judged

| Invariant | Broken when |
| --- | --- |
| `no-acknowledged-loss` | A message that Kafka confirmed is gone |
| `no-offset-regression` | A group's committed offset went back |
| `acl-set-equality` | The ACLs are not the ones that the `KafkaUser` resources ask for |
| `converges-within-bound` | A difference stayed open for longer than it may, or an operation had no effect in that time |

Exit code 0 means that everything held, 1 that something broke, and 2 that there is no usable result.

## Save and repeat

```
voight replay save --run <directory> --out failure.json
voight replay file failure.json --times 3
```

The file holds the versions, with the digest of every image, the resources, the steps and the expected result. It holds no credentials, logs or messages. `reproduced 3 of 3` means that each new cluster failed in the same way.

Failures that were found this way are in [reproductions/](../reproductions/README.md).
