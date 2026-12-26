#!/usr/bin/env bash
# Printed by "voight setup". Read it, then run it with your own kubectl, in the
# directory where you will use Voight.
#
# In the namespace of the cluster it makes one ServiceAccount with a read-only
# Role, and one KafkaUser that may only describe. It saves their credentials in
# .voight/, which Git ignores. Your own credential is not saved.
#
# The Kubernetes token expires after a day. Run this again for a new one.
set -euo pipefail
namespace=@NAMESPACE@ cluster=@CLUSTER@ listener=@LISTENER@ bootstrap=@BOOTSTRAP@
umask 077
k() { kubectl --namespace "$namespace" "$@"; }

if [ -z "$bootstrap" ]; then
  bootstrap=$(k get kafka "$cluster" -o "jsonpath={.status.listeners[?(@.name==\"$listener\")].bootstrapServers}")
fi
[ -n "$bootstrap" ] || { echo "setup: Kafka $cluster has no listener called $listener" >&2; exit 2; }

k apply -f - <<'YAML'
@RBAC@
YAML
k apply -f - <<'YAML'
@USER@
YAML
k wait kafkauser/voight-verifier --for=condition=Ready --timeout=3m

mkdir -p .voight
cd .voight
echo '*' >.gitignore
secret() { k get secret "$1" -o "jsonpath={.data.$2}" | base64 -d >"$3"; }
secret "$cluster-cluster-ca-cert" 'ca\.crt' ca.crt
secret voight-verifier 'user\.crt' user.crt
secret voight-verifier 'user\.key' user.key

server=$(kubectl config view --raw --minify --flatten -o 'jsonpath={.clusters[0].cluster}')
token=$(k create token voight-verifier --duration=24h)
cat >kubeconfig <<JSON
{"apiVersion": "v1", "kind": "Config", "current-context": "voight",
 "clusters": [{"name": "voight", "cluster": $server}],
 "users": [{"name": "voight", "user": {"token": "$token"}}],
 "contexts": [{"name": "voight", "context": {"cluster": "voight", "user": "voight", "namespace": "$namespace"}}]}
JSON
servers="\"${bootstrap//,/\", \"}\""
cat >kafka.json <<JSON
{"bootstrap": [$servers], "ca_file": "ca.crt", "cert_file": "user.crt", "key_file": "user.key",
 "listeners": {"$listener": "${bootstrap%%,*}"}}
JSON
cat >config.json <<JSON
{"namespace": "$namespace", "cluster": "$cluster",
 "kube_config": "kubeconfig", "kafka_config": "kafka.json", "ledger": "ledger.json"}
JSON
echo "Ready. Now run: voight why"
echo "This machine must be able to reach Kafka at $bootstrap."
