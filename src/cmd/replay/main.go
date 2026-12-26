// Command replay is "voight replay" on its own.
package main

import (
	"github.com/MannanSaood/voight/src/cli"
	"github.com/MannanSaood/voight/src/cli/replay"
)

func main() { cli.Main("replay", replay.Run) }
