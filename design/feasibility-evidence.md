# Feasibility evidence

Gathered on 22 December 2026, to settle the conditions on the first verdict. No Kafka cluster was run. Each finding says how it is known: **source** (Strimzi 1.4.0 code), **docs**, or **local test** (OpenSSL 3.5.5 on one machine).

## 1. Seed 3: can a stale consumer be proved with the permissions in note 8.3?

**Yes, for some consumers. Not for the ones set up the way the Strimzi documentation shows.**

### What a permitted read shows

| Fact | Where it is read | How known |
| --- | --- | --- |
| When the current cluster CA certificate was made (`notBefore`) | The chain a listener presents. Strimzi adds its CA certificate to each broker's certificate [1][2] | Source. A local TLS server with the same chain shape returned both certificates and their dates, with no client certificate given |
| The generation of each CA that a broker uses | Annotations on the broker pods [3] | Source |
| How a consumer receives the CA | Volumes, mounts and environment entries in the pod | The pod fields themselves |
| When a consumer's container started | Pod status | The pod fields themselves |

### The rule

A Secret used as an environment variable is not updated until the container restarts [4]. A Secret mounted through `subPath` receives no updates [5]. So if a container started before the current CA certificate was made, and takes the CA in one of these two ways, the platform delivered the old certificate and nothing later.

| How the consumer gets the CA | Container started before the CA's `notBefore` | Container started after |
| --- | --- | --- |
| Environment variable | `identity_gap`, proved | On the edge |
| Single file by `subPath` | `identity_gap`, proved | On the edge |
| Whole volume | Unverifiable: the file is updated, but the process may not have read it again | On the edge |
| Copy under another name, or fetched by the application | Unverifiable | Unverifiable |

### Limits

- **The whole-volume case is the one in Strimzi's own instructions for internal clients [6].** Many real consumers will therefore be listed as unverifiable. No read allowed by note 8.3 changes that.
- The proof covers what Kubernetes delivered. An application that fetches the CA itself, by another route, is outside it.
- A listener with a certificate supplied by the user may not present the CA. The date is then unknown.
- The operator and node clocks can differ, and the Secret is written shortly after `notBefore`. A start time close to the rotation is unverifiable.

### Which CA

The note says "client CA" and "truststore" together. A client's truststore holds the **cluster CA** [7], so seed 3 rotates that one. For the CA that signs clients, a handshake shows only a name with the key's generation in it. A renewal keeps the key, so the name does not change. No date is visible.

### When the failure happens

| Rotation | A client that trusts only the old CA certificate | How known |
| --- | --- | --- |
| Renewed, same key, old certificate still valid | Connects | Local test |
| Renewed, same key, old certificate expired | OpenSSL: refused, certificate has expired. **Kafka's Java client: connects** | Local test for OpenSSL. The live fixture for Java, on 24 December 2026 |
| Key replaced | Refused as soon as the broker uses a certificate from the new key | Local test |

A renewal therefore leaves time to warn, and a key replacement may leave very little. Strimzi's documentation also says clients that trust an expired CA fail [7]. A Java client was not tested, and TLS libraries can treat an expired trusted certificate differently. P2-F02 must test the consumer's own client.

## 2. Seeds 1 and 2: do they last long enough to be seen?

**Yes, if the fixture controls the timing. Without that, expect about two minutes or less.**

- The Topic Operator and the User Operator each default to a full pass every 120 seconds [8][9].
- The Topic Operator compares topic settings with the KafkaTopic and sets or deletes those that differ [10].
- The User Operator also visits users who appear only in ACLs. With no KafkaUser, it deletes their ACLs [11][12].
- A change lasts longer when the resource is paused [13], when the user matches the ignored-users pattern [14], or when the operator is not running.

This comes from source. The revert has not been timed.

It also changes where Verify is useful. The operator already repairs simple drift. The lasting value is in what the operator does not see, and section 3 has an example.

## 3. Are there failures on 1.4.0 for Phase 3?

Three open reports have a cause that is still in the 1.4.0 source. None has been reproduced here.

| Report | What happens | In the 1.4.0 source | Maintainer status |
| --- | --- | --- | --- |
| [13286](https://github.com/strimzi/strimzi-kafka-operator/issues/13286) | KafkaTopic is `Ready` while its partitions have different replica counts | Mixed counts give no single value, and the comparison skips the topic [10][15] | Open. Reported on 1.1.0 |
| [13435](https://github.com/strimzi/strimzi-kafka-operator/issues/13435) | Removing `spec.replicas` during a pending change stops topic reconciliation | The missing value is used without a check [10] | Open, not triaged |
| [13460](https://github.com/strimzi/strimzi-kafka-operator/issues/13460) | One invalid maintenance window stops the valid ones, and certificates are not renewed | The first invalid entry ends the check [16] | Open. A maintainer agrees that it is wrong |

Report 13286 matters most: the operator reports `Ready` and the application disagrees. Verify exists to find exactly that.

## 4. Can an emitter we did not write carry the join key?

**Yes, by specification.** An OpenTelemetry SDK must read resource attributes from the `OTEL_RESOURCE_ATTRIBUTES` environment variable [17]. An application that uses a conforming SDK can carry the key through configuration alone. This has not been tried with a third-party application. P1-F07 does that.

## What a live cluster must still confirm

**Update, 24 December 2026: points 1, 2 and 4 are confirmed, and point 3 is wrong for Kafka's Java client.** It fails when the CA's key is replaced. See `seed-findings.md` and `seed-3-evidence.md`.

1. A Strimzi 1.4.0 listener presents the CA certificate, and its `notBefore` moves after a renewal.
2. Seed 3 gives the results in the table in section 1, for each way of receiving the CA.
3. The consumer's own client fails when the old CA expires.
4. Seeds 1 and 2 are reverted at the expected time, and pausing prevents it.

P2-F02 and P2-F08 cover these. If 1 or 2 fails, Verify cannot meet its exit criterion as written, and the verdict goes back to conditional.

## Sources

Strimzi paths are under `https://github.com/strimzi/strimzi-kafka-operator/blob/1.4.0/`.

1. `cluster-operator/src/main/java/io/strimzi/operator/cluster/model/KafkaCluster.java`
2. `operator-common/src/main/java/io/strimzi/operator/common/ca/InternalCa.java`
3. `KafkaReconciler.java`, in the cluster operator
4. https://kubernetes.io/docs/tasks/inject-data-application/distribute-credentials-secure/
5. https://kubernetes.io/docs/concepts/configuration/secret/
6. `documentation/modules/security/proc-configuring-internal-clients-to-trust-cluster-ca.adoc`
7. `documentation/modules/security/con-certificate-renewal.adoc`
8. `TopicOperatorConfig.java`
9. `UserOperatorConfig.java`
10. `BatchingTopicController.java`
11. `KafkaUserOperator.java`
12. `SimpleAclOperator.java`
13. `documentation/modules/operators/proc-pausing-reconciliation.adoc`
14. `documentation/modules/operators/con-ignoring-some-users-in-user-operator.adoc`
15. `topic-operator/src/main/java/io/strimzi/operator/topic/model/TopicState.java`
16. `operator-common/src/main/java/io/strimzi/operator/common/Util.java`
17. https://opentelemetry.io/docs/specs/otel/resource/sdk/
