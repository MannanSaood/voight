// Command verify is "voight check" on its own.
package main

import (
	"github.com/MannanSaood/voight/src/cli"
	"github.com/MannanSaood/voight/src/cli/verify"
)

func main() { cli.Main("verify", verify.Run) }
