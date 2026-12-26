// Command restore is "voight restore" on its own.
package main

import (
	"github.com/MannanSaood/voight/src/cli"
	"github.com/MannanSaood/voight/src/cli/restore"
)

func main() { cli.Main("restore", restore.Run) }
