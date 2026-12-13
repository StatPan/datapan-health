// health-registry-preflight checks immutable public inputs only. There is no
// observation mode, credential lookup or subprocess execution in this command.
package main

import (
	"fmt"
	"os"

	"github.com/StatPan/datapan-health/internal/health/registryproducer"
)

func main() {
	if len(os.Args) != 3 || registryproducer.WritePreflight(os.Stdout, os.Args[1], os.Args[2], os.Getenv) != nil {
		fmt.Fprintln(os.Stderr, "keyless Registry preflight failed")
		os.Exit(1)
	}
}
