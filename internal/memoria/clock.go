package memoria

import "strings"

func (s *State) selectVictim(proc *process) int {
	if strings.EqualFold(s.cfg.ReplacementAlgorithm, "CLOCK-M") {
		return s.clockModified(proc)
	}
	return s.clock(proc)
}

// The hand advances even when we pick a victim. The next fault starts after it.
func (p *process) nextFrame() int {
	frameIndex := p.residentFrames[p.clockHand]
	p.clockHand = (p.clockHand + 1) % len(p.residentFrames)
	return frameIndex
}

func (s *State) clock(proc *process) int {
	for {
		index := proc.nextFrame()
		candidate := &s.frames[index]
		if !candidate.used {
			return index
		}
		// Give a recently referenced page a second chance.
		candidate.used = false
	}
}

func (s *State) clockModified(proc *process) int {
	for {
		// Pass 1: prefer an unused, clean page. Leave use bits intact.
		for range proc.residentFrames {
			index := proc.nextFrame()
			candidate := s.frames[index]
			if !candidate.used && !candidate.dirty {
				return index
			}
		}

		// Pass 2: accept an unused, dirty page. Clear use bits as we go.
		for range proc.residentFrames {
			index := proc.nextFrame()
			candidate := &s.frames[index]
			if !candidate.used && candidate.dirty {
				return index
			}
			candidate.used = false
		}
	}
}
