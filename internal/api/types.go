package api

type Opcode string

const (
	OpNoOp  Opcode = "NO_OP"
	OpIO    Opcode = "I/O"
	OpRead  Opcode = "READ"
	OpWrite Opcode = "WRITE"
	OpCopy  Opcode = "COPY"
	OpExit  Opcode = "EXIT"
)

type Instruction struct {
	Op   Opcode   `json:"op"`
	Args []uint32 `json:"args,omitempty"`
}

type Submission struct {
	Size         uint32        `json:"size"`
	Instructions []Instruction `json:"instructions"`
}

type PCB struct {
	PID          uint32        `json:"pid"`
	Size         uint32        `json:"size"`
	Instructions []Instruction `json:"instructions"`
	PC           uint32        `json:"pc"`
	PageTable    uint32        `json:"page_table"`
}

type StopReason string

const (
	StopExit      StopReason = "EXIT"
	StopIO        StopReason = "I/O"
	StopPreempted StopReason = "PREEMPTED"
)

type DispatchResult struct {
	PCB    PCB        `json:"pcb"`
	Reason StopReason `json:"reason"`
}
