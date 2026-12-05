package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"strings"

	"intervalbank/audit"
	"intervalbank/engine"
	"intervalbank/tx"
)

type cliResponse struct {
	OK     bool   `json:"ok"`
	Result any    `json:"result,omitempty"`
	Error  string `json:"error,omitempty"`
}

type cliVerifyResult struct {
	audit.AbsenceProofSummary
	ExportBound bool   `json:"export_bound,omitempty"`
	ExportPath  string `json:"export_path,omitempty"`
}

func emitCLIResponse(response cliResponse) {
	encoder := json.NewEncoder(os.Stdout)
	_ = encoder.Encode(response)
}

// runVerifyAbsence verifies an exported absence proof completely offline.
// With --export it additionally binds the proof to a digest-verified export
// envelope from the same producing generation. Flags may appear before or
// after the positional proof path.
func runVerifyAbsence(args []string) int {
	proofPath, exportPath, err := parseVerifyArgs(args)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		printVerifyUsage()
		return 2
	}
	if proofPath == "" {
		fmt.Fprintln(os.Stderr, "verify-absence requires a proof file path")
		printVerifyUsage()
		return 2
	}
	proof, err := audit.VerifyAbsenceProofFile(proofPath)
	if err != nil {
		emitCLIResponse(cliResponse{OK: false, Error: err.Error()})
		return 1
	}
	result := cliVerifyResult{AbsenceProofSummary: proof.Summary()}
	if exportPath != "" {
		envelope, err := tx.ReadExport(exportPath)
		if err != nil {
			emitCLIResponse(cliResponse{OK: false, Error: fmt.Sprintf("read export: %v", err)})
			return 1
		}
		if err := tx.VerifyAbsenceProofExport(proof, envelope); err != nil {
			emitCLIResponse(cliResponse{OK: false, Error: err.Error()})
			return 1
		}
		result.ExportBound = true
		result.ExportPath = exportPath
	}
	emitCLIResponse(cliResponse{OK: true, Result: result})
	return 0
}

func parseVerifyArgs(args []string) (proofPath string, exportPath string, err error) {
	var positional []string
	for idx := 0; idx < len(args); idx++ {
		arg := args[idx]
		switch {
		case arg == "-h" || arg == "--help":
			printVerifyUsage()
			os.Exit(0)
		case arg == "-path" || arg == "--path":
			if idx+1 >= len(args) {
				return "", "", fmt.Errorf("flag %s requires a value", arg)
			}
			idx++
			proofPath = args[idx]
		case strings.HasPrefix(arg, "-path=") || strings.HasPrefix(arg, "--path="):
			proofPath = strings.SplitN(arg, "=", 2)[1]
		case arg == "-export" || arg == "--export":
			if idx+1 >= len(args) {
				return "", "", fmt.Errorf("flag %s requires a value", arg)
			}
			idx++
			exportPath = args[idx]
		case strings.HasPrefix(arg, "-export=") || strings.HasPrefix(arg, "--export="):
			exportPath = strings.SplitN(arg, "=", 2)[1]
		case strings.HasPrefix(arg, "-"):
			return "", "", fmt.Errorf("unknown flag %q", arg)
		default:
			positional = append(positional, arg)
		}
	}
	if proofPath == "" && len(positional) > 0 {
		proofPath = positional[0]
	}
	return proofPath, exportPath, nil
}

func printVerifyUsage() {
	fmt.Fprintln(os.Stderr, "usage: intervalbank verify-absence PROOF.json [--export EXPORT.json]")
	fmt.Fprintln(os.Stderr, "       intervalbank verify-absence -path PROOF.json [-export EXPORT.json]")
}

// runExportAbsence opens a bank and writes a sealed absence proof file.
func runExportAbsence(args []string) int {
	flags := flag.NewFlagSet("export-absence", flag.ContinueOnError)
	flags.SetOutput(os.Stderr)
	dataDir := flags.String("data", "./var/intervalbank", "database directory")
	key := flags.String("key", "", "key to prove invisible")
	validAt := flags.Int64("valid-at", 0, "valid instant (inclusive start semantics)")
	recordedAt := flags.Int64("recorded-at", 0, "known recorded instant defining the generation root")
	out := flags.String("out", "", "output proof JSON path")
	if err := flags.Parse(args); err != nil {
		return 2
	}
	if *key == "" || *out == "" {
		fmt.Fprintln(os.Stderr, "export-absence requires -key and -out")
		flags.Usage()
		return 2
	}
	bank, err := engine.Open(*dataDir)
	if err != nil {
		emitCLIResponse(cliResponse{OK: false, Error: err.Error()})
		return 1
	}
	_, receipt, err := bank.WriteAbsenceProofFile(*out, *key, *validAt, *recordedAt)
	if err != nil {
		emitCLIResponse(cliResponse{OK: false, Error: err.Error()})
		return 1
	}
	emitCLIResponse(cliResponse{OK: true, Result: receipt})
	return 0
}
