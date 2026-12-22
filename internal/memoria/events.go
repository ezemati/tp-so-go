package memoria

import "github.com/ezemati/tp-so-go/internal/api"

type MemoriaEvent interface {
	isMemoriaEvent()
}

type parametersRequested struct {
	reply chan api.PagingParameters
}

type allocationRequested struct {
	request api.Allocation
	reply   chan result
}

type suspendRequested struct {
	pid   api.PID
	reply chan result
}

type releaseRequested struct {
	pid   api.PID
	reply chan error
}

type secondLevelRequested struct {
	request api.TableLookup
	reply   chan result
}

type frameRequested struct {
	request api.TableLookup
	reply   chan result
}

type readRequested struct {
	request api.MemoryAccess
	reply   chan result
}

type writeRequested struct {
	request api.MemoryAccess
	reply   chan error
}

func (parametersRequested) isMemoriaEvent()  {}
func (allocationRequested) isMemoriaEvent()  {}
func (suspendRequested) isMemoriaEvent()     {}
func (releaseRequested) isMemoriaEvent()     {}
func (secondLevelRequested) isMemoriaEvent() {}
func (frameRequested) isMemoriaEvent()       {}
func (readRequested) isMemoriaEvent()        {}
func (writeRequested) isMemoriaEvent()       {}

type result struct {
	value         uint32
	err           error
	swapTransfers int // the handler waits for these before responding
}
