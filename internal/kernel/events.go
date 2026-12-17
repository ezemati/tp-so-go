package kernel

import "github.com/ezemati/tp-so-go/internal/api"

type KernelEvent interface {
	isKernelEvent()
}

type programSubmitted struct {
	program api.Submission
	reply   chan submissionResult
}

type dispatchFailed struct {
	id  uint64
	err error
}

type CpuFinished struct {
	Result api.DispatchResult
}

type ioFinished struct {
	pid api.PID
}

func (ioFinished) isKernelEvent()       {}
func (programSubmitted) isKernelEvent() {}
func (dispatchFailed) isKernelEvent()   {}
func (CpuFinished) isKernelEvent()      {}
