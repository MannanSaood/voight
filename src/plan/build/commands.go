package build

import (
	"fmt"
	"strings"

	"github.com/MannanSaood/voight/src/plan/refuse"
)

func checkpoint(c refuse.Change) string {
	what := map[string]string{
		Kubernetes:  "Every node and the API server report version " + c.To,
		CertManager: "cert-manager runs version " + c.To + " and its certificates are ready",
		Strimzi:     "The Cluster Operator runs version " + c.To,
		Kafka:       "Every broker runs Kafka " + c.To,
	}[c.Engine]
	return what + ", every client still trusts its listener, and Verify finds no difference."
}

// commands returns the text for both directions. A line that starts with # is
// for the reader. The second text is used only if a fact calls the step
// reversible.
func (b *builder) commands(s Step) (forward, reverse string) {
	ns, name := b.snap.Cluster.Namespace, b.snap.Cluster.Name
	const see = "\n# Follow the source of the facts for this step. This is not the whole procedure."
	operator := func(version string) string {
		return "# Edit the installation files of Strimzi " + version + " for your namespace first.\nkubectl replace -f install/cluster-operator" + see
	}
	kafka := func(version, first string) string {
		return first + fmt.Sprintf(`kubectl patch kafka %s -n %s --type merge -p '{"spec":{"kafka":{"version":"%s"}}}'`, name, ns, version)
	}
	const lower = "# First set spec.kafka.metadataVersion to one that both versions support, and wait until the status shows it.\n"
	switch s.Engine {
	case Kubernetes:
		return "# Use the latest patch if the version has only two parts.\nkubeadm upgrade apply v" + strings.TrimPrefix(s.To, "v") + see, ""
	case CertManager:
		return "# Upgrade the CRDs first if they were installed separately. Use the latest patch if the version has only two parts.\nhelm upgrade --reset-then-reuse-values --version v" + strings.TrimPrefix(s.To, "v") +
			" <release_name> oci://quay.io/jetstack/charts/cert-manager" + see, ""
	case Strimzi:
		return operator(s.To), operator(s.From)
	case Kafka:
		if s.Operation == "downgrade" {
			return kafka(s.To, lower) + see, kafka(s.From, "") + see
		}
		return kafka(s.To, "") + "\n# If spec.kafka.metadataVersion is set, raise it only after the checkpoint is met." + see, kafka(s.From, lower) + see
	case "strimzi-managed-ca":
		return fmt.Sprintf("kubectl annotate secret %s-cluster-ca-cert -n %s strimzi.io/force-renew=\"true\"\n# Then update the clients to trust the new certificate.", name, ns) + see, ""
	}
	return "# No command is known for this step." + see, ""
}
