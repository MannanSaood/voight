// Package contracts makes the data files in this directory available to the
// code that needs them at run time.
package contracts

import _ "embed"

// Coverage says, for each declared field, which read operation checks it.
//
//go:embed coverage.json
var Coverage []byte

// Vocabulary has the wording for everything that is not known.
//
//go:embed vocabulary.json
var Vocabulary []byte
