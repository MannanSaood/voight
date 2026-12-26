# Reproduction candidates

For P3-F06. Gathered on 22 December 2026 from the public issue tracker of Strimzi, and read again on 26 December. The results are in `reproductions/README.md`.

Search used: issues of `strimzi/strimzi-kafka-operator` with the label `bug`, newest first, and a few searches by word. Not every result was read. A reason that starts with "By its title" means that only the title was read.

## Chosen

| Report | State | What it says | Applies to 1.4.0 | Why it was chosen |
| --- | --- | --- | --- | --- |
| [13286][13286] | Open. The maintainers think that the mixed counts come from Kafka | A KafkaTopic is ready while its partitions have different replica counts | Yes, by the source and by the run | One `partition-reassignment` shows it, and the resource contradicts the brokers |
| [13460][13460] | Open. A maintainer agreed that the behaviour is wrong | One invalid maintenance window stops the valid ones, so certificates are not renewed | Yes, by the source and by the run | The start resources and one `certificate-rotation` show it |
| [PortSwigger][ps] | Public incident report | A certificate that nobody renews | As a pattern. It is not a bug in Strimzi | The feature asks for one failure that does not depend on a bug |

## Rejected

| Report | State | What it says | Why not |
| --- | --- | --- | --- |
| [13435][13435] | Open | Removing `spec.replicas` during a pending change stops topic reconciliation | It needs an edit of `spec.replicas` while a change is pending. No operation does that, and the pending state needs Cruise Control |
| [13415][13415] | Open | One user that fails makes the whole batch of users fail | By the source, only the status fails, and the ACLs still arrive. The maintainers are still looking at it |
| [13489][13489] | Open | An integer above int32 in a KafkaConnect stops the operator | The bad resource would have to be in the start resources, and then the cluster never becomes healthy to begin with |
| [13481][13481] | Open | A retry in Kafka Connect never ends | By its title. Neither Connect nor its API is part of the disposable cluster |
| [13434][13434] | Open | A custom SCRAM password can give unusable credentials | By its title. The verifier never reads a password, and no operation sets one |
| [13355][13355] | Open | Removing a broker setting leaves the old value in effect while Kafka reports ready | No operation changes a broker setting, and the verifier does not check them |
| [13412][13412] | Closed 17 December 2026 | A request quota is not restored | The verifier does not read quotas |
| [13367][13367], [13366][13366], [13485][13485] | Open | Three problems of auto-rebalance | By their titles. They need Cruise Control |
| [13346][13346] | Open | Brokers are restarted while the controllers have no leader | By its title. It depends on timing, so it would not come back each time |
| [13374][13374] | Open | Brokers with expired certificates delay a rolling update | By its title. It needs an expired certificate on a broker, which takes at least a day |
| [13309][13309] | Closed 14 November 2026 | Deleting an unselected KafkaTopic deletes the topic, if finalizers are off | By its title. Reported as fixed, and it needs a changed operator setting |
| [13264][13264] | Closed | Finalizers are added to duplicate KafkaTopics | By its title. It is closed, and it is about resources and not about the brokers |

The rules of P3-F06 are kept: strimzi#12649, #11262 and #10371 are not used, and neither are the four seeds.

## A first design that proved nothing

The first recording of the two certificate cases, on 25 December, was thrown away. It used a certificate that is due for renewal from its first day, so that the verifier would have something to report. That difference is there with or without a working window, so the run would have failed for the wrong reason. Now the failing cluster and its control differ in the windows and in nothing else.

The same recording showed an error in Replay. `certificate-rotation` counted as done as soon as the listener presented another certificate. Each broker has its own, so it was enough that another broker answered. It now waits until every broker runs with the new CA certificate.

[13286]: https://github.com/strimzi/strimzi-kafka-operator/issues/13286
[13435]: https://github.com/strimzi/strimzi-kafka-operator/issues/13435
[13460]: https://github.com/strimzi/strimzi-kafka-operator/issues/13460
[13355]: https://github.com/strimzi/strimzi-kafka-operator/issues/13355
[13415]: https://github.com/strimzi/strimzi-kafka-operator/issues/13415
[13412]: https://github.com/strimzi/strimzi-kafka-operator/issues/13412
[13367]: https://github.com/strimzi/strimzi-kafka-operator/issues/13367
[13366]: https://github.com/strimzi/strimzi-kafka-operator/issues/13366
[13346]: https://github.com/strimzi/strimzi-kafka-operator/issues/13346
[13374]: https://github.com/strimzi/strimzi-kafka-operator/issues/13374
[13309]: https://github.com/strimzi/strimzi-kafka-operator/issues/13309
[ps]: https://github.com/portswigger-cloud/postmortems/blob/main/2026/01/load-balancer-webhook-certificate-expiry.md
[13489]: https://github.com/strimzi/strimzi-kafka-operator/issues/13489
[13481]: https://github.com/strimzi/strimzi-kafka-operator/issues/13481
[13434]: https://github.com/strimzi/strimzi-kafka-operator/issues/13434
[13485]: https://github.com/strimzi/strimzi-kafka-operator/issues/13485
[13264]: https://github.com/strimzi/strimzi-kafka-operator/issues/13264
