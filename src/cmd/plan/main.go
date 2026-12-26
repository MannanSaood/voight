// Command plan is "voight plan" on its own.
package main

import (
	"github.com/MannanSaood/voight/src/cli"
	"github.com/MannanSaood/voight/src/cli/plan"
)

func main() { cli.Main("plan", plan.Run) }
