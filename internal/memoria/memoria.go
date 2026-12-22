package memoria

import (
	"context"
	"fmt"
	"log"
	"math"
	"net/http"
	"os"
	"time"

	"github.com/ezemati/tp-so-go/internal/api"
)

type Memoria struct {
	events   chan MemoriaEvent
	done     <-chan struct{}
	swapSlot chan struct{} // held during a swap delay, so transfers never overlap
	State
}

func New(ctx context.Context, cfg Config) (*Memoria, error) {
	if cfg.PageSizeBytes < 4 || cfg.MemorySizeBytes < cfg.PageSizeBytes ||
		cfg.MemorySizeBytes > math.MaxUint32 || cfg.MemorySizeBytes%cfg.PageSizeBytes != 0 {
		return nil, fmt.Errorf("invalid memory size %d or page size %d", cfg.MemorySizeBytes, cfg.PageSizeBytes)
	}
	if cfg.EntriesPerTable <= 0 || cfg.EntriesPerTable > math.MaxUint32 || cfg.FramesPerProcess <= 0 {
		return nil, fmt.Errorf("invalid table size %d or frame limit %d", cfg.EntriesPerTable, cfg.FramesPerProcess)
	}
	if err := os.MkdirAll(cfg.SwapPath, 0700); err != nil {
		return nil, err
	}
	m := &Memoria{
		events:   make(chan MemoriaEvent),
		done:     ctx.Done(),
		swapSlot: make(chan struct{}, 1),
		State: State{
			cfg:       cfg,
			ram:       make([]byte, cfg.MemorySizeBytes),
			frames:    make([]frame, cfg.MemorySizeBytes/cfg.PageSizeBytes),
			processes: make(map[api.PID]*process),
		},
	}
	go m.run()
	return m, nil
}

func (m *Memoria) ListenAndServe() error {
	return http.ListenAndServe(m.cfg.ListenAddr, m.Routes())
}

func (m *Memoria) run() {
	// Never sleep here: HTTP handlers simulate the delays so they only hold up their own request.
	for {
		select {
		case <-m.done:
			return
		case event := <-m.events:
			m.swapTransfers = 0
			switch e := event.(type) {
			case parametersRequested:
				e.reply <- api.PagingParameters{
					PageSize:        uint32(m.cfg.PageSizeBytes),
					EntriesPerTable: uint32(m.cfg.EntriesPerTable),
				}
			case allocationRequested:
				rootTableID, err := m.allocate(e.request)
				e.reply <- result{value: rootTableID, err: err}
			case suspendRequested:
				err := m.suspend(e.pid)
				e.reply <- result{err: err, swapTransfers: m.swapTransfers}
			case releaseRequested:
				e.reply <- m.release(e.pid)
			case secondLevelRequested:
				secondLevelID, err := m.secondLevel(e.request)
				e.reply <- result{value: secondLevelID, err: err}
			case frameRequested:
				frameIndex, err := m.lookupFrame(e.request)
				e.reply <- result{value: frameIndex, err: err, swapTransfers: m.swapTransfers}
			case readRequested:
				value, err := m.read(e.request)
				e.reply <- result{value: value, err: err}
			case writeRequested:
				e.reply <- m.write(e.request)
			default:
				log.Printf("unhandled Memoria event: %T", e)
			}
		}
	}
}

func (m *Memoria) waitMemoryDelay() {
	time.Sleep(time.Duration(m.cfg.MemoryDelayMS) * time.Millisecond)
}

func (m *Memoria) waitSwapDelay(transfers int) {
	for range transfers {
		m.swapSlot <- struct{}{}
		time.Sleep(time.Duration(m.cfg.SwapDelayMS) * time.Millisecond)
		<-m.swapSlot
	}
}
