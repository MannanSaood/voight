# Backup method for the drill's own test

For P6-F01. Read on 22 December 2026 in the documentation of Strimzi 1.4.0. On 25 December 2026 it restored a disposable cluster completely in three of six drills in CI: once with the first version of the commands, and in both drills with the present one. The three that failed led to the changes at the end of this page. The clusters were small, with one machine disk and 350 messages.

## Method

1. Save the `Kafka`, `KafkaNodePool`, `KafkaTopic` and `KafkaUser` resources as files.
2. Stop the brokers and the controllers.
3. Copy the volumes of both.

To restore: put the copies in new volumes, create claims with the original names, deploy the operator, and apply the saved resources. Strimzi documents recovery from volumes in this way [1]. It covers a volume that still exists. Putting a copy in its place is this project's own step.

Copying a stopped cluster is simple and gives one consistent state. A live system may not be able to stop, and then needs another method.

## What to take care of

- Each volume must go to its original claim, or data can be damaged [1].
- `KafkaTopic` resources must have the same settings as before. The Topic Operator changes the topics otherwise [1].
- If `KafkaUser` resources are missing, the User Operator deletes the users right after the recovery [1].

## What it does not save

| Not saved | What follows |
| --- | --- |
| Secrets | New certificates and passwords are made, and every client must get them [1]. The drill never reads Secrets. A team that needs them back must save them with its own tool |
| Messages written after the backup | They are lost. The drill counts them |
| Clients | They are not part of the cluster, and must be started again |

## Sources

1. [Recovering a deleted Kafka cluster](https://github.com/strimzi/strimzi-kafka-operator/blob/1.4.0/documentation/modules/managing/proc-cluster-recovery-volume.adoc)

The commands are in `fixtures/drill/`. Two more things turned out to be needed: the cluster ID must be put back into the status of the `Kafka` resource before it is reconciled [1], and the annotations with the node IDs must be saved, because the volumes belong to them.

The ID is put back only after the operator has confirmed the pause. The operator writes the status from the copy that it read before, so an ID that is written too early can be lost. The Strimzi 1.4.0 source shows this. It is the likely cause of a drill that did not settle on 25 December 2026, but that run kept no log that proves it.
