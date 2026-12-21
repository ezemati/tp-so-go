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
	events chan MemoriaEvent
	done   <-chan struct{}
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
		events: make(chan MemoriaEvent),
		done:   ctx.Done(),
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
	memoryDelay := time.Duration(m.cfg.MemoryDelayMS) * time.Millisecond
	// The loop also serializes every swap operation, including creation and removal.
	for {
		select {
		case <-m.done:
			return
		case event := <-m.events:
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
				e.reply <- m.suspend(e.pid)
			case releaseRequested:
				e.reply <- m.release(e.pid)
			case secondLevelRequested:
				time.Sleep(memoryDelay)
				secondLevelID, err := m.secondLevel(e.request)
				e.reply <- result{value: secondLevelID, err: err}
			case frameRequested:
				time.Sleep(memoryDelay)
				frameIndex, err := m.lookupFrame(e.request)
				e.reply <- result{value: frameIndex, err: err}
			case readRequested:
				time.Sleep(memoryDelay)
				value, err := m.read(e.request)
				e.reply <- result{value: value, err: err}
			case writeRequested:
				time.Sleep(memoryDelay)
				e.reply <- m.write(e.request)
			default:
				log.Printf("unhandled Memoria event: %T", e)
			}
		}
	}
}
