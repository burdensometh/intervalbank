package engine

import (
	"fmt"
	"time"
)

type ScriptPolicy struct {
	StopOnError bool `json:"stop_on_error"`
	MaxCommands int  `json:"max_commands,omitempty"`
}

type CommandResult struct {
	Index      int    `json:"index"`
	Operation  string `json:"operation"`
	StartedNS  int64  `json:"started_ns"`
	DurationNS int64  `json:"duration_ns"`
	OK         bool   `json:"ok"`
	Result     any    `json:"result,omitempty"`
	Error      string `json:"error,omitempty"`
}

type ScriptResult struct {
	StartedNS  int64           `json:"started_ns"`
	DurationNS int64           `json:"duration_ns"`
	Completed  bool            `json:"completed"`
	Succeeded  int             `json:"succeeded"`
	Failed     int             `json:"failed"`
	Commands   []CommandResult `json:"commands"`
}

// ExecuteScript runs a bounded list through the same public operation path as
// JSON-lines clients. It is intentionally not an atomic transaction: callers
// use one grouped correct command when all-or-nothing business effects matter.
func (e *Engine) ExecuteScript(commands []Command, policy ScriptPolicy) (ScriptResult, error) {
	if policy.MaxCommands == 0 {
		policy.MaxCommands = 1000
	}
	if policy.MaxCommands < 1 || policy.MaxCommands > 100000 {
		return ScriptResult{}, fmt.Errorf("max_commands must be 1..100000")
	}
	if len(commands) > policy.MaxCommands {
		return ScriptResult{}, fmt.Errorf("script has %d commands, limit is %d", len(commands), policy.MaxCommands)
	}
	started := time.Now()
	report := ScriptResult{StartedNS: started.UnixNano(), Completed: true, Commands: make([]CommandResult, 0, len(commands))}
	for index, command := range commands {
		commandStarted := time.Now()
		result, err := e.Execute(command)
		item := CommandResult{Index: index, Operation: command.Op, StartedNS: commandStarted.UnixNano(), DurationNS: time.Since(commandStarted).Nanoseconds(), OK: err == nil, Result: result}
		if err != nil {
			item.Error = err.Error()
			item.Result = nil
			report.Failed++
		} else {
			report.Succeeded++
		}
		report.Commands = append(report.Commands, item)
		if err != nil && policy.StopOnError {
			report.Completed = false
			break
		}
	}
	report.DurationNS = time.Since(started).Nanoseconds()
	return report, nil
}
