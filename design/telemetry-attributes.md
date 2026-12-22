# Telemetry attributes

Result of P1-F02, step 1. Read on 22 December 2026 from the OpenTelemetry semantic conventions, whose latest release was v1.46.0.

## Is there already an attribute for each part?

| Part of `resource_key` | Existing attribute | Carries it? |
| --- | --- | --- |
| `engine` | None | No |
| `kind` | None that is general. Built-in kinds each have their own, such as `k8s.deployment.name` | Not for a custom resource such as KafkaTopic |
| `namespace` | `k8s.namespace.name` | Yes |
| `name` | `k8s.<kind>.name`, for built-in kinds only | Not for a custom resource |

Sources: [Kubernetes resource conventions](https://opentelemetry.io/docs/specs/semconv/resource/k8s/) and the [Kubernetes attribute registry](https://opentelemetry.io/docs/specs/semconv/registry/attributes/k8s/). The [messaging registry](https://opentelemetry.io/docs/specs/semconv/registry/attributes/messaging/) has names for a Kafka topic and a consumer group. They describe a message being sent or received, not a declared resource.

**Result:** no existing attribute carries the whole identity. The platform uses its own, `orchestration.resource.key`, and nothing else.

## The attribute

- It belongs on the resource, not on a span.
- Its value is `engine|kind|namespace|name`. For example: `strimzi|KafkaTopic|kafka|orders`.
- Inside a part, `%` is written `%25` and `|` is written `%7C`.

## Setting it through the environment

`OTEL_RESOURCE_ATTRIBUTES` percent-encodes `,` and `=`, and an SDK decodes the value it reads ([Resource SDK](https://opentelemetry.io/docs/specs/otel/resource/sdk/)). So a `%` in the key must be encoded once more, as `%25`. Without that, `%7C` in the key arrives as `|` and the match fails. Names of declared Kubernetes resources contain none of these characters.

## Can an undeclared thing be confused with a declared one?

No. Something that no resource declares is named `<cluster>:<entity>`. Kubernetes checks the name of a custom resource as a DNS subdomain ([validator.go](https://github.com/kubernetes/apiextensions-apiserver/blob/v0.38.0/pkg/registry/customresource/validator.go)), which allows only lowercase letters, digits, `-` and `.` ([names](https://kubernetes.io/docs/concepts/overview/working-with-objects/names/)). A colon is refused.

## Known limits

- **The key does not name the Kubernetes cluster.** Two clusters that hold the same resource in the same namespace have equal keys. This does no harm while one run reads one cluster and has its own ledger. Telemetry from several clusters in one backend must also be matched on `k8s.cluster.name`, or the key must gain a part. See `join-result.md` for what holds until then.
- The conventions advise a prefix of a reverse domain name or an application name. `orchestration.` is neither, so another product could choose the same name.
