// Package deploy holds the verifier's permissions.
package deploy

import _ "embed"

//go:embed verifier-rbac.yaml
var VerifierRBAC string
