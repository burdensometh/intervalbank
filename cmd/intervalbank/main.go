package main

import (
	"flag"
	"fmt"
	"os"
	"strings"

	"intervalbank/engine"
)

func main() {
	// Positional subcommands provide file-oriented v2 workflows; any first
	// argument starting with "-" keeps the historical JSON-lines server mode.
	if len(os.Args) > 1 && !strings.HasPrefix(os.Args[1], "-") {
		if err := runV2Subcommand(os.Args[1], os.Args[2:]); err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
		return
	}

	data := flag.String("data", "./var/intervalbank", "database directory")
	flag.Parse()
	bank, err := engine.Open(*data)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	if err := engine.Serve(bank, os.Stdin, os.Stdout); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
