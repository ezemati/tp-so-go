package cpu

import (
	"context"
	"fmt"
	"log"
	"net/http"
	"sync/atomic"
	"time"

	"github.com/ezemati/tp-so-go/internal/api"
)

type CPU struct {
	cfg     Config
	kernel  *api.KernelClient
	memoria *api.MemoriaClient
	paging  api.PagingParameters
	events  chan CPUEvent
	busy    atomic.Bool
	State
}

func New(ctx context.Context, cfg Config) *CPU {
	c := &CPU{
		cfg:     cfg,
		kernel:  api.NewKernelClient(cfg.KernelURL),
		memoria: api.NewMemoriaClient(cfg.MemoriaURL),
		events:  make(chan CPUEvent, 100),
	}
	go c.run(ctx)
	return c
}

func (c *CPU) ListenAndServe() error {
	return http.ListenAndServe(c.cfg.ListenAddr, c.Routes())
}

func (c *CPU) run(ctx context.Context) {
	if c.cfg.MemoriaURL != "" {
		if err := c.loadPaging(ctx); err != nil {
			log.Printf("Memoria handshake: %v; will retry on memory access", err)
		}
	}
	for {
		select {
		case <-ctx.Done():
			return
		case event := <-c.events:
			switch e := event.(type) {
			case processDispatched:
				c.onDispatch(ctx, e)
			case interruptRequested:
				// No dispatch is executing between bursts.
				continue
			default:
				log.Printf("unhandled CPU event: %T", e)
			}
		}
	}
}

func (c *CPU) onDispatch(ctx context.Context, e processDispatched) {
	result := api.DispatchResult{DispatchID: e.DispatchID, PCB: e.PCB}
	c.Current = &result
	burstStart := time.Now()
	var err error
	result.Reason, err = c.execute(ctx)
	result.ExecutedMS = time.Since(burstStart).Milliseconds()
	c.Reset()
	c.busy.Store(false)
	if err != nil {
		log.Printf("PID %d: dispatch %d: %v", result.PCB.PID, result.DispatchID, err)
	}
	log.Printf("PID %d: %s (PC=%d)", result.PCB.PID, result.Reason, result.PCB.PC)
	c.reportCompletion(ctx, result)
}

func (c *CPU) execute(ctx context.Context) (api.StopReason, error) {
	current := c.Current
	pcb := &current.PCB
	log.Printf("PID %d: EXEC (PC=%d)", pcb.PID, pcb.PC)
	for {
		instruction := pcb.Instructions[pcb.PC]
		switch instruction.Op {
		case api.OpExit:
			pcb.PC++
			return api.StopExit, nil
		case api.OpIO:
			current.IODurationMS = instruction.Args[0]
			pcb.PC++
			return api.StopIO, nil
		case api.OpNoOp:
			time.Sleep(time.Duration(c.cfg.NoopDelayMS) * time.Millisecond)
			pcb.PC++
		case api.OpRead, api.OpWrite, api.OpCopy:
			if err := c.access(ctx, instruction); err != nil {
				return api.StopError, err
			}
			pcb.PC++
		default:
			return api.StopError, fmt.Errorf("unsupported instruction %q at PC=%d", instruction.Op, pcb.PC)
		}
		if c.checkInterrupts() {
			return api.StopPreempted, nil
		}
	}
}

func (c *CPU) checkInterrupts() bool {
	// While busy, only interrupts can enter the queue. Skip stale requests
	// so they don't delay a valid interrupt by another instruction.
	for range len(c.events) {
		interrupt, ok := (<-c.events).(interruptRequested)
		if ok && interrupt.DispatchID == c.Current.DispatchID {
			return true
		}
	}
	return false
}

func (c *CPU) reportCompletion(ctx context.Context, result api.DispatchResult) {
	for retryDelay := 100 * time.Millisecond; ; retryDelay = min(2*retryDelay, 5*time.Second) {
		reportCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
		err := c.kernel.CPUFinished(reportCtx, result)
		cancel()
		if err == nil || ctx.Err() != nil {
			return
		}
		if !api.IsRetryable(err) {
			log.Printf("PID %d: report dispatch %d: %v", result.PCB.PID, result.DispatchID, err)
			return
		}
		log.Printf("PID %d: report dispatch %d: %v; retrying in %s", result.PCB.PID, result.DispatchID, err, retryDelay)
		select {
		case <-ctx.Done():
			return
		case <-time.After(retryDelay):
		}
	}
}
