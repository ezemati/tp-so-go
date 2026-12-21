package kernel

import (
	"time"

	"github.com/ezemati/tp-so-go/internal/api"
)

type State struct {
	newQueue         []process
	readyQueue       []process
	blockedQueue     []blockedProcess
	exec             *process
	dispatchAccepted chan struct{}
	lastPID          api.PID
	dispatchID       uint64
	allocating       bool
	releasing        int

	// TODO: Uncomment and maintain this map when Kernel needs to look up arbitrary processes by PID.
	// processes map[api.PID]*process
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

type blockedProcess struct {
	process  process
	duration time.Duration
}
