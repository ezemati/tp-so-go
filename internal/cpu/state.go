package cpu

import "github.com/ezemati/tp-so-go/internal/api"

type State struct {
	Current *api.DispatchResult // in progress, nil when idle
	tlb     []tlbEntry          // oldest first
}

func (s *State) Reset() {
	s.Current = nil
	s.tlb = s.tlb[:0]
}
