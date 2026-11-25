package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"math"
	"os"

	"intervalbank/temporal"
)

func main() {
	out := flag.String("out", "examples/legacy-v1.json", "output fixture")
	flag.Parse()
	file, err := os.OpenFile(*out, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0o644)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	rows := []temporal.LegacyRow{
		{Key: "price/A", ValidFrom: 0, ValidThrough: 9, RecordedAt: 100, Value: json.RawMessage(`{"currency":"USD","amount":10}`), Reason: "legacy-seed"},
		{Key: "price/A", ValidFrom: 10, ValidThrough: math.MaxInt64, RecordedAt: 100, Value: json.RawMessage(`{"currency":"USD","amount":12}`), Reason: "legacy-open-end"},
		{Key: "status/B", ValidFrom: -5, ValidThrough: 5, RecordedAt: 101, Value: json.RawMessage(`"active"`), Reason: "legacy-inclusive-end"},
	}
	if err := temporal.EncodeLegacyV1(file, rows); err != nil {
		file.Close()
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	if err := file.Close(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
