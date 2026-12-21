package kernel

import (
	"time"

	"github.com/ezemati/tp-so-go/internal/api"
)

type State struct {
	newQueue         []process
	readyQueue       []process
	blockedQueue     []*blockedProcess
	suspendedReady   []process
	exec             *process
	dispatchAccepted chan struct{}
	lastPID          api.PID
	dispatchID       uint64
	allocating       bool
	occupiedSlots    int // Reserved from allocation/readmission until confirmed suspension or release.
}

type process struct {
	pcb        api.PCB
	reply      chan submissionResult
	estimateMS float64
	executedMS int64
}

func (p process) remainingMS() float64 {
	return p.estimateMS - float64(p.executedMS)
}

// Preemption pauses a CPU burst. Only reaching I/O gives us its full duration.
func (p *process) completeBurst(alpha float64) {
	p.estimateMS = alpha*float64(p.executedMS) + (1-alpha)*p.estimateMS
	p.executedMS = 0
}

type suspensionState uint8

const (
	notSuspended suspensionState = iota
	suspending
	suspended
)

type blockedProcess struct {
	process    process
	duration   time.Duration
	timer      *time.Timer
	ioDone     bool
	suspension suspensionState
}
