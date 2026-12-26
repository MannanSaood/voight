# Clients fail after Strimzi renews the cluster CA

**Short answer:** Strimzi renews the certificates of its own components. It does not restart your clients. A client that read the old CA certificate when it started keeps using it, and refuses brokers whose certificate comes from the new one. Restart that client.

## Which clients are at risk?

It depends on how the pod gets the Secret `<cluster>-cluster-ca-cert`:

| How the pod gets it | After a renewal |
| --- | --- |
| Environment variable | Old until the container restarts |
| Volume with `subPath` | Old until the container restarts |
| Volume without `subPath` | Kubernetes updates the file, but the client must read it again. Many read it once, at the start |

## Check it by hand

When was the current CA certificate made?

```
kubectl -n kafka get secret my-cluster-cluster-ca-cert -o jsonpath='{.data.ca\.crt}' | base64 -d | openssl x509 -noout -startdate -enddate
```

When did the client's containers start?

```
kubectl -n kafka get pods -o custom-columns=POD:.metadata.name,STARTED:.status.containerStatuses[*].state.running.startedAt
```

A container that started before the certificate was made, and gets it in one of the first two ways, still has the old one.

## Fix it

```
kubectl -n kafka rollout restart deployment/<client>
```

To prevent it, mount the Secret as a volume without `subPath`, and either have the client reload the file or restart it when the Secret changes.

## Check it with Voight

```
voight why
```

It compares both times for every client pod in the namespace of the cluster, and names the ones that hold the old CA. It cannot see clients in other namespaces, and says so. To see this problem without a cluster: `voight demo old-ca`. [Install Voight](../../README.md#try-it-now-without-a-cluster).
