package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"os"

	"intervalbank/engine"
	"intervalbank/tx"
)

// runV2Subcommand handles explicit CLI subcommands so v2 bundles can be used
// from scripts without speaking the JSON-lines session protocol. The default
// invocation (no positional subcommand) keeps serving JSON lines on stdin.
func runV2Subcommand(name string, args []string) error {
	switch name {
	case "export-v2":
		fs := flag.NewFlagSet("export-v2", flag.ContinueOnError)
		data := fs.String("data", "./var/intervalbank", "database directory")
		out := fs.String("out", "", "v2 bundle directory to write")
		if err := fs.Parse(args); err != nil {
			return err
		}
		if *out == "" {
			return fmt.Errorf("export-v2 requires -out <bundle directory>")
		}
		bank, err := engine.Open(*data)
		if err != nil {
			return err
		}
		report, err := bank.ExportV2(*out)
		if err != nil {
			return err
		}
		return encodeCLIJSON(report)
	case "verify-v2":
		fs := flag.NewFlagSet("verify-v2", flag.ContinueOnError)
		bundle := fs.String("bundle", "", "v2 bundle directory")
		if err := fs.Parse(args); err != nil {
			return err
		}
		if *bundle == "" {
			return fmt.Errorf("verify-v2 requires -bundle <directory>")
		}
		report, err := tx.ReadV2Bundle(*bundle)
		if err != nil {
			return err
		}
		return encodeCLIJSON(report.Report)
	case "migrate-v1":
		fs := flag.NewFlagSet("migrate-v1", flag.ContinueOnError)
		in := fs.String("in", "", "v1 export file (intervalbank-export-v1 JSON)")
		out := fs.String("out", "", "v2 bundle directory to write")
		if err := fs.Parse(args); err != nil {
			return err
		}
		if *in == "" || *out == "" {
			return fmt.Errorf("migrate-v1 requires -in <v1 export file> and -out <bundle directory>")
		}
		report, err := tx.MigrateExportV1ToV2(*in, *out)
		if err != nil {
			return err
		}
		return encodeCLIJSON(report)
	case "migrate-legacy-v1":
		fs := flag.NewFlagSet("migrate-legacy-v1", flag.ContinueOnError)
		in := fs.String("in", "", "legacy intervalbank-v1 row fixture")
		out := fs.String("out", "", "v2 bundle directory to write")
		requestID := fs.String("request-id", "legacy-v1-import", "request identity for the legacy import")
		if err := fs.Parse(args); err != nil {
			return err
		}
		if *in == "" || *out == "" {
			return fmt.Errorf("migrate-legacy-v1 requires -in <legacy file> and -out <bundle directory>")
		}
		report, err := tx.MigrateLegacyV1RowsToV2(*in, *out, *requestID)
		if err != nil {
			return err
		}
		return encodeCLIJSON(report)
	case "restore-v2":
		fs := flag.NewFlagSet("restore-v2", flag.ContinueOnError)
		bundle := fs.String("bundle", "", "v2 bundle directory")
		out := fs.String("out", "", "fresh database directory to restore into")
		if err := fs.Parse(args); err != nil {
			return err
		}
		if *bundle == "" || *out == "" {
			return fmt.Errorf("restore-v2 requires -bundle <directory> and -out <database directory>")
		}
		database, err := tx.RestoreV2(*bundle, *out)
		if err != nil {
			return err
		}
		state := database.DurableState()
		return encodeCLIJSON(map[string]any{
			"restored_directory": *out,
			"sequence":           state.Sequence,
			"audit_root":         state.Ledger.Root(),
			"rows":               len(state.Rows),
			"requests":           len(state.Requests),
			"healthy":            database.Validate().Healthy,
		})
	default:
		return fmt.Errorf("unknown subcommand %q (supported: export-v2, verify-v2, migrate-v1, migrate-legacy-v1, restore-v2)", name)
	}
}

func encodeCLIJSON(value any) error {
	encoder := json.NewEncoder(os.Stdout)
	encoder.SetIndent("", "  ")
	return encoder.Encode(value)
}
