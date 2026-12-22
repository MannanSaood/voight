// Package conditions holds one condition for each class of failure, and the
// classes that no condition can catch.
package conditions

import "embed"

//go:embed *.json
var Files embed.FS
