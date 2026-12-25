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
# "kubectl wait --for=condition" does not work here: a paused resource keeps an old
# observedGeneration, and kubectl then ignores its conditions.
paused() { k get kafka "$VOIGHT_CLUSTER" -o 'jsonpath={.status.conditions[?(@.type=="ReconciliationPaused")].status}'; }
end=$((SECONDS + 300))
until [ "$(paused)" = True ]; do
  if [ $SECONDS -ge $end ]; then
    echo "the operator did not confirm the pause" >&2
    k get kafka "$VOIGHT_CLUSTER" -o 'jsonpath={.metadata.generation} {.status}' >&2
    k logs deployment/strimzi-cluster-operator --tail=40 >&2
    exit 1
  fi
  sleep 2
done
# Another reconciliation may already run with the old copy, so look again later.
id=$(cat "$dir/cluster-id")
for _ in 1 2 3; do
  k patch kafka "$VOIGHT_CLUSTER" --subresource=status --type=merge --patch "{\"status\":{\"clusterId\":\"$id\"}}"
  sleep 10
  now=$(k get kafka "$VOIGHT_CLUSTER" -o 'jsonpath={.status.clusterId}')
  [ "$now" = "$id" ] && break
done
[ "$now" = "$id" ] || { echo "the cluster ID did not stay" >&2; exit 1; }
k annotate kafka "$VOIGHT_CLUSTER" strimzi.io/pause-reconciliation-
