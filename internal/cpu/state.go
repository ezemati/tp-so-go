package cpu

import "github.com/ezemati/tp-so-go/internal/api"

type State struct {
	Current *api.DispatchResult // in progress, nil when idle
	TLB     map[uint32]uint32   // page number -> frame number
}

func (s *State) Reset() {
	s.Current = nil
	clear(s.TLB)
}
