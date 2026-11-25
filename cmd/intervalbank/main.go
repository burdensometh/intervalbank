package main

import (
	"flag"
	"fmt"
	"os"

	"intervalbank/engine"
)

func main() {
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
