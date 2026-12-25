# Reproduction candidates

For P3-F06. **Nothing here counts as reproduced.**

On 25 December 2026 the move behind [13286][13286] was run four times on Strimzi 1.4.0 and Kafka 4.4.0. One partition of three was moved to two brokers. Each time the replica counts still differed after five minutes, and Verify reported it. The report's own steps, which add a partition during a move, were not run. It does not count, because no time limit is known for a replica count, so `converges-within-bound` is `unknown`, and P3-F05 does not let an unknown result count as reproduced.

Gathered on 22 December 2026 from the public issue tracker of Strimzi.

Search used: issues of `strimzi/strimzi-kafka-operator` with the label `bug`, newest first, and a few searches by word. Not every result was read. The ones below were picked because the operations and faults of Phase 3 may be able to express them, or to show why they cannot. Apart from the first three, only the titles were read, so "applies to 1.4.0" is unknown for them.

| Report | State | What it says | Applies to 1.4.0 | Can be expressed | Chosen |
| --- | --- | --- | --- | --- | --- |
| [13286][13286] | Open | A KafkaTopic is ready while its partitions have different replica counts | Yes, by reading the source | `partition-reassignment` of one partition | **Yes.** The operator says ready and the brokers disagree |
| [13435][13435] | Open, not triaged | Removing `spec.replicas` during a pending change stops topic reconciliation | Yes, by reading the source | Needs a change to `spec.replicas`, which no operation makes | **Yes**, if the start resources can hold the pending change |
| [13460][13460] | Open | One invalid maintenance window stops the valid ones, so certificates are not renewed | Yes, by reading the source | In the start resources. Showing it needs a certificate close to its renewal | Second choice, because it depends on time |
| No report | | A certificate that nobody renews. A pattern, not a Strimzi bug, and not a copy of any one incident | Yes | A certificate that the user supplies, with a short life | **Yes** |
| [13355][13355] | Open | Removing a broker setting leaves the old value in effect while Kafka reports ready | Unknown | No operation changes a broker setting, and the verifier does not check them | No |
| [13415][13415] | Open, not triaged | One user that fails makes the whole batch of users fail | Unknown | `acl-change`, with an invalid user in the start resources | Next in line |
| [13412][13412] | Closed 17 Dec 2026 | A request quota is not restored | Unknown. 1.4.0 came out on 14 December | The verifier does not read quotas | No |
| [13367][13367] | Open | Auto-rebalance keeps asking for a broker that was removed | Unknown | `scale`, but it needs Cruise Control | No |
| [13366][13366] | Open | Setting one auto-rebalance mode stops reconciliation when scaling the other way | Unknown | `scale`, but it needs Cruise Control | No |
| [13346][13346] | Open | Brokers are restarted while the controllers have no leader | Unknown | `rolling-restart` with `network-partition` | Later. It depends on timing |
| [13374][13374] | Open, not triaged | Brokers with expired certificates delay a rolling update | Unknown | Needs an expired certificate on a broker | No |
| [13309][13309] | Closed 14 Nov 2026 | Deleting an unselected KafkaTopic deletes the topic, if finalizers are off | Unknown | `topic-recreate`, with a changed operator setting | No. Reported as fixed |

The rules of P3-F06 are kept: strimzi#12649, #11262 and #10371 are not used, and neither are the four seeds.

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
