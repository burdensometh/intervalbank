package tx

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"

	"intervalbank/audit"
)

const checkpointFormat = "intervalbank-checkpoint-v2"

type checkpointEnvelope struct {
	Format string       `json:"format"`
	State  DurableState `json:"state"`
	Digest string       `json:"digest"`
}

func checkpointPath(directory string) string { return filepath.Join(directory, "checkpoint.json") }

func writeCheckpoint(directory string, state DurableState) (string, error) {
	digest, err := checkpointDigest(state)
	if err != nil {
		return "", err
	}
	envelope := checkpointEnvelope{Format: checkpointFormat, State: state.Clone(), Digest: digest}
	encoded, err := json.MarshalIndent(envelope, "", "  ")
	if err != nil {
		return "", err
	}
	temporary := checkpointPath(directory) + ".tmp"
	file, err := os.OpenFile(temporary, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0o600)
	if err != nil {
		return "", err
	}
	if _, err := file.Write(append(encoded, '\n')); err != nil {
		file.Close()
		return "", err
	}
	if err := file.Sync(); err != nil {
		file.Close()
		return "", err
	}
	if err := file.Close(); err != nil {
		return "", err
	}
	if err := os.Rename(temporary, checkpointPath(directory)); err != nil {
		return "", err
	}
	return digest, nil
}

func readCheckpoint(directory string) (DurableState, bool, error) {
	data, err := os.ReadFile(checkpointPath(directory))
	if os.IsNotExist(err) {
		return emptyState(), false, nil
	}
	if err != nil {
		return DurableState{}, false, err
	}
	var envelope checkpointEnvelope
	if err := json.Unmarshal(data, &envelope); err != nil {
		return DurableState{}, false, fmt.Errorf("decode checkpoint: %w", err)
	}
	if envelope.Format != checkpointFormat || envelope.State.Format != checkpointFormat {
		return DurableState{}, false, fmt.Errorf("unsupported checkpoint format %q/%q", envelope.Format, envelope.State.Format)
	}
	digest, err := checkpointDigest(envelope.State)
	if err != nil {
		return DurableState{}, false, err
	}
	if digest != envelope.Digest {
		return DurableState{}, false, fmt.Errorf("checkpoint digest mismatch")
	}
	return envelope.State.Clone(), true, nil
}

func checkpointDigest(state DurableState) (string, error) {
	return audit.RequestDigest(state)
}

func emptyState() DurableState {
	return DurableState{
		Format: checkpointFormat, Ledger: *audit.NewLedger(), Requests: make(map[string]RequestRecord),
		Deferred: make(map[string]DeferredGroup),
	}
}
