package cpu

import "github.com/ezemati/tp-so-go/internal/api"

type CPUEvent interface {
	isCPUEvent()
}

type processDispatched struct {
	DispatchID uint64
	PCB        api.PCB
}

type interruptRequested struct {
	DispatchID uint64
}

func (processDispatched) isCPUEvent()  {}
func (interruptRequested) isCPUEvent() {}
