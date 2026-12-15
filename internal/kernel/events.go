package kernel

import "github.com/ezemati/tp-so-go/internal/api"

type KernelEvent interface {
	isKernelEvent()
}

type CpuFinished struct {
	Result api.DispatchResult
}

func (CpuFinished) isKernelEvent() {}
