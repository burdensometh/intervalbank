package main

import (
	"flag"
	"fmt"
	"os"

	"intervalbank/engine"
)

func main() {
	// Subcommand mode: these do not serve the JSON-lines protocol and work
	// directly with exported proof files (verify-absence needs no database).
	if len(os.Args) > 1 {
		switch os.Args[1] {
		case "verify-absence":
			os.Exit(runVerifyAbsence(os.Args[2:]))
		case "export-absence":
			os.Exit(runExportAbsence(os.Args[2:]))
		case "-h", "--help", "help":
			printCLIUsage()
			return
		}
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

func printCLIUsage() {
	fmt.Fprintln(os.Stderr, "usage:")
	fmt.Fprintln(os.Stderr, "  intervalbank [-data DIR]            serve JSON-lines protocol on stdin/stdout")
	fmt.Fprintln(os.Stderr, "  intervalbank export-absence -data DIR -key K -valid-at V -recorded-at R -out PROOF.json")
	fmt.Fprintln(os.Stderr, "  intervalbank verify-absence PROOF.json [--export EXPORT.json]")
}
