#!/usr/bin/env bash
# The restore of the drill's own test. It gets a new cluster that has the operator
# and no Kafka. See design/backup-method.md for the source of each step.
set -euo pipefail
k() { kubectl --namespace "$VOIGHT_NAMESPACE" "$@"; }
dir=$VOIGHT_BACKUP_DIR

for file in "$dir"/*.tar; do
  claim=$(basename "$file" .tar)
  k apply -f "$dir/$claim.json"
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
  k exec -i "copy-$claim" -- tar -C /disk -xf - <"$file"
  k delete pod "copy-$claim" --wait
done

# Topics, users and pools first. Kafka starts only after it has its old ID.
jq '.items |= map(select(.kind != "Kafka"))' "$dir/resources.json" | k apply -f -
jq '.items |= map(select(.kind == "Kafka") | .metadata.annotations = {"strimzi.io/pause-reconciliation": "true"})' "$dir/resources.json" | k apply -f -
# The operator writes the status once when it sees the pause, from the copy that it
# read before. An ID that is patched in earlier can be lost.
k wait "kafka/$VOIGHT_CLUSTER" --for=condition=ReconciliationPaused --timeout=180s
k patch kafka "$VOIGHT_CLUSTER" --subresource=status --type=merge --patch "{\"status\":{\"clusterId\":\"$(cat "$dir/cluster-id")\"}}"
[ "$(k get kafka "$VOIGHT_CLUSTER" -o 'jsonpath={.status.clusterId}')" = "$(cat "$dir/cluster-id")" ]
k annotate kafka "$VOIGHT_CLUSTER" strimzi.io/pause-reconciliation-
