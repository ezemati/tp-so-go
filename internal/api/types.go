package api

import (
	"encoding/json"
	"fmt"
)

type Opcode string

const (
	OpNoOp  Opcode = "NO_OP"
	OpIO    Opcode = "I/O"
	OpRead  Opcode = "READ"
	OpWrite Opcode = "WRITE"
	OpCopy  Opcode = "COPY"
	OpExit  Opcode = "EXIT"
)

// ArgCount returns the encoded argument count, or -1 for an unknown opcode.
func (op Opcode) ArgCount() int {
	switch op {
	case OpNoOp, OpExit:
		return 0
	case OpIO, OpRead:
		return 1
	case OpWrite, OpCopy:
		return 2
	default:
		return -1
	}
}

type Instruction struct {
	Op   Opcode   `json:"op"`
	Args []uint32 `json:"args,omitempty"`
}

func (i *Instruction) UnmarshalJSON(data []byte) error {
	var wire struct {
		Op   Opcode    `json:"op"`
		Args []*uint32 `json:"args"`
	}
	if err := json.Unmarshal(data, &wire); err != nil {
		return err
	}
	instruction := Instruction{Op: wire.Op}
	if wire.Args != nil {
		instruction.Args = make([]uint32, len(wire.Args))
	}
	for argIndex, arg := range wire.Args {
		// Decoding directly to uint32 would silently turn null into zero.
		if arg == nil {
			return fmt.Errorf("%s operand %d must be an unsigned integer", wire.Op, argIndex+1)
		}
		instruction.Args[argIndex] = *arg
	}
	*i = instruction
	return nil
}

type Submission struct {
	Size         uint32        `json:"size"`
	Instructions []Instruction `json:"instructions"`
}

func (s Submission) Validate() error {
	if s.Size == 0 {
		return fmt.Errorf("process size must be positive")
	}
	hasExit := false
	for i, instruction := range s.Instructions {
		if len(instruction.Args) != instruction.Op.ArgCount() {
			return fmt.Errorf("instruction %d: invalid opcode or arguments for %q", i+1, instruction.Op)
		}
		hasExit = hasExit || instruction.Op == OpExit
	}
	if !hasExit {
		return fmt.Errorf("program has no EXIT instruction")
	}
	return nil
}

type PID uint32

type PCB struct {
	PID          PID           `json:"pid"`
	Size         uint32        `json:"size"`
	Instructions []Instruction `json:"instructions"`
	PC           uint32        `json:"pc"`
	PageTable    uint32        `json:"page_table"`
}

type StopReason string

const (
	StopExit      StopReason = "EXIT"
	StopError     StopReason = "ERROR"
	StopIO        StopReason = "I/O"
	StopPreempted StopReason = "PREEMPTED"
)

// Kernel assigns a fresh nonzero ID on every dispatch, including resumes.
type DispatchRequest struct {
	DispatchID uint64 `json:"dispatch_id"`
	PCB        PCB    `json:"pcb"`
}

type InterruptRequest struct {
	DispatchID uint64 `json:"dispatch_id"`
}

type DispatchResult struct {
	DispatchID   uint64     `json:"dispatch_id"`
	PCB          PCB        `json:"pcb"`
	Reason       StopReason `json:"reason"`
	IODurationMS uint32     `json:"io_duration_ms,omitempty"`
	ExecutedMS   int64      `json:"executed_ms"`
}
