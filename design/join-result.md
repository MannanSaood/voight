# Joining a record to a trace

## Result

**The join works for a real divergence.** The record comes from `fixtures/seeds/seed-1/snapshot.json`, which was read from the live fixture on 25 December 2026 after a setting was changed on the broker. The trace is from our own client and was made afterwards. Earlier versions of this document said that no real divergence had been tried. That was out of date. One attribute, `orchestration.resource.key`, was enough. No second attribute and no schema for traces were needed.

| Case | Input | Result |
| --- | --- | --- |
| Trace of the same topic | A constructed record, and a trace from the fixture's client | One match |
| Trace of another topic | The same | No match |
| Trace without the attribute | The same | No match, counted as `no key` |
| A real divergence on a live topic | The record of seed 1, and traces from the fixture's client | One match, and none for the other topic |

## Who stamped the key

Our own test client, from `OTEL_RESOURCE_ATTRIBUTES`. **Strimzi does not emit this key.** The client writes OTLP JSON itself and is not an OpenTelemetry SDK.

## Can an emitter that we did not write carry it?

**Yes, according to its documentation.** Neither way has been tried.

- An application with a conforming SDK takes it from `OTEL_RESOURCE_ATTRIBUTES` ([Resource SDK](https://opentelemetry.io/docs/specs/otel/resource/sdk/)).
- An OpenTelemetry Collector can add it to the resource with the `resource` processor and the action `insert` ([README](https://github.com/open-telemetry/opentelemetry-collector-contrib/blob/main/processor/resourceprocessor/README.md)). That document says the `transform` processor has replaced it. One Collector adds one fixed key, so this suits a sidecar and not a shared gateway.

The join therefore depends on teams adopting the key.

## One Kubernetes cluster at a time

The key does not name the Kubernetes cluster. **Decision for now:** leave the key as it is, and give the join traces from one cluster only. Telemetry from several clusters in one place would match the wrong resource. Adding a part to the key would change a frozen contract, so that is for the project owner to decide.
