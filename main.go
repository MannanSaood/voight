// Voight tells you where an Apache Kafka cluster on Kubernetes differs from the
// Strimzi resources that declare it, and why. It only reads.
//
//	go install github.com/MannanSaood/voight@latest
//	voight demo
package main

import (
	"embed"

	"github.com/MannanSaood/voight/src/cli"
	"github.com/MannanSaood/voight/src/cli/voight"
)

//go:embed fixtures/seeds/*/snapshot.json
var recordings embed.FS

func main() { cli.Main("voight", voight.Command(recordings)) }
