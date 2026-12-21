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

type cpuFinished api.DispatchResult

type ioFinished struct {
	pid api.PID
}

type blockedTimeout struct{ request *blockedProcess }
type memorySuspended struct{ request *blockedProcess }

type memoryAllocated struct {
	table uint32
	err   error
}

type memoryReleased struct {
	reply  chan submissionResult
	result submissionResult
}

func (programSubmitted) isKernelEvent() {}
func (dispatchFailed) isKernelEvent()   {}
func (cpuFinished) isKernelEvent()      {}
func (ioFinished) isKernelEvent()       {}
func (blockedTimeout) isKernelEvent()   {}
func (memorySuspended) isKernelEvent()  {}
func (memoryAllocated) isKernelEvent()  {}
func (memoryReleased) isKernelEvent()   {}
