#!/usr/bin/env bash
# The backup of the drill's own test. See design/backup-method.md.
# It stops the brokers, copies their volumes, and starts them again.
set -euo pipefail
k() { kubectl --namespace "$VOIGHT_NAMESPACE" "$@"; }
dir=$VOIGHT_BACKUP_DIR
of="strimzi.io/cluster=$VOIGHT_CLUSTER"

# The annotations hold the node IDs, which must fit the volumes.
k get kafka,kafkanodepool,kafkatopic,kafkauser -o json |
  jq '.items |= map({apiVersion, kind, spec, metadata: (.metadata | {name, labels, annotations: (.annotations // {} | with_entries(select(.key | startswith("strimzi.io/"))))})})' >"$dir/resources.json"
k get kafka "$VOIGHT_CLUSTER" -o jsonpath='{.status.clusterId}' >"$dir/cluster-id"

# Without the operator, nothing starts the brokers again.
k scale deployment strimzi-cluster-operator --replicas=0
k wait pod -l name=strimzi-cluster-operator --for=delete --timeout=120s
k delete pod -l "$of,strimzi.io/component-type=kafka" --wait --timeout=300s

for claim in $(k get pvc -l "$of" -o jsonpath='{.items[*].metadata.name}'); do
  k apply -f - <<EOF
apiVersion: v1
kind: Pod
metadata: { name: copy-$claim }
spec:
  terminationGracePeriodSeconds: 0
  containers:
    - name: copy
      image: busybox:1.37.0
      command: [sleep, "3600"]
      volumeMounts: [{ name: disk, mountPath: /disk }]
  volumes: [{ name: disk, persistentVolumeClaim: { claimName: $claim } }]
EOF
  k wait "pod/copy-$claim" --for=condition=Ready --timeout=180s
  k get pvc "$claim" -o json | jq '{apiVersion, kind, metadata: (.metadata | {name, labels}), spec: (.spec | del(.volumeName))}' >"$dir/$claim.json"
  k exec "copy-$claim" -- tar -C /disk -cf - . >"$dir/$claim.tar"
  k delete pod "copy-$claim" --wait
done

k scale deployment strimzi-cluster-operator --replicas=1
k rollout status deployment/strimzi-cluster-operator --timeout=300s
