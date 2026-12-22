// Package facts holds the documented facts about versions, one file for each.
package facts

import "embed"

//go:embed */*.json
var Files embed.FS
