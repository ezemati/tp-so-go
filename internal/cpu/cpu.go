package cpu

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"net/http"
	"sync/atomic"
	"time"

	"github.com/ezemati/tp-so-go/internal/api"
)

type CPU struct {
	cfg        Config
	kernel     *api.KernelClient
	dispatches chan *dispatch
	current    atomic.Pointer[dispatch]
}

type dispatch struct {
	api.DispatchRequest
	interrupt    chan struct{}
	ioDurationMS uint32
}

func New(ctx context.Context, cfg Config) *CPU {
	c := &CPU{
		cfg:        cfg,
		kernel:     api.NewKernelClient(cfg.KernelURL),
		dispatches: make(chan *dispatch, 1),
	}
	go c.run(ctx)
	return c
}

func (c *CPU) ListenAndServe() error {
	return http.ListenAndServe(c.cfg.ListenAddr, c.handler())
}

func (c *CPU) run(ctx context.Context) {
	for {
		select {
		case <-ctx.Done():
			return
		case d := <-c.dispatches:
			// TODO: Flush the TLB when switching to a different process.
			start := time.Now()
			reason, err := c.execute(d)
			elapsed := time.Since(start).Milliseconds()
			c.current.Store(nil)
			if err != nil {
				log.Printf("PID %d: dispatch %d: %v", d.PCB.PID, d.DispatchID, err)
			}
			result := api.DispatchResult{
				DispatchID: d.DispatchID, PCB: d.PCB, Reason: reason,
				IODurationMS: d.ioDurationMS, ExecutedMS: elapsed,
			}
			log.Printf("PID %d: %s (PC=%d)", d.PCB.PID, reason, d.PCB.PC)
			c.reportCompletion(ctx, result)
		}
	}
}

func (c *CPU) reportCompletion(ctx context.Context, result api.DispatchResult) {
	for delay := 100 * time.Millisecond; ; delay = min(2*delay, 5*time.Second) {
		timeout, cancel := context.WithTimeout(ctx, 5*time.Second)
		err := c.kernel.CPUFinished(timeout, result)
		cancel()
		if err == nil || ctx.Err() != nil {
			return
		}
		if !api.IsRetryable(err) {
			log.Printf("PID %d: report dispatch %d: %v", result.PCB.PID, result.DispatchID, err)
			return
		}
		log.Printf("PID %d: report dispatch %d: %v; retrying in %s", result.PCB.PID, result.DispatchID, err, delay)
		select {
		case <-ctx.Done():
			return
		case <-time.After(delay):
		}
	}
}

func (c *CPU) handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("POST /dispatch", c.handleDispatch)
	mux.HandleFunc("POST /interrupt", c.handleInterrupt)
	return mux
}

func (c *CPU) handleDispatch(w http.ResponseWriter, r *http.Request) {
	var req api.DispatchRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil || req.DispatchID == 0 || req.PCB.PID == 0 || !validProgram(req.PCB) {
		http.Error(w, "invalid dispatch", http.StatusBadRequest)
		return
	}
	d := &dispatch{DispatchRequest: req, interrupt: make(chan struct{}, 1)}
	if !c.current.CompareAndSwap(nil, d) {
		http.Error(w, "CPU busy", http.StatusConflict)
		return
	}
	c.dispatches <- d
	w.WriteHeader(http.StatusAccepted)
}

func (c *CPU) handleInterrupt(w http.ResponseWriter, r *http.Request) {
	var req api.InterruptRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil || req.DispatchID == 0 {
		http.Error(w, "invalid interrupt", http.StatusBadRequest)
		return
	}
	if d := c.current.Load(); d != nil && d.DispatchID == req.DispatchID {
		select {
		case d.interrupt <- struct{}{}:
		default: // An interrupt is already pending for this dispatch.
		}
	}
	w.WriteHeader(http.StatusAccepted)
}

// Reject invalid programs before acknowledging the dispatch.
func validProgram(pcb api.PCB) bool {
	for pc := pcb.PC; pc < uint32(len(pcb.Instructions)); pc++ {
		switch pcb.Instructions[pc].Op {
		case api.OpExit:
			return true
		case api.OpIO:
			if len(pcb.Instructions[pc].Args) != 1 {
				return false
			}
		case api.OpNoOp, api.OpRead, api.OpWrite, api.OpCopy:
			continue
		default:
			return false
		}
	}
	return false
}

func (c *CPU) execute(d *dispatch) (api.StopReason, error) {
	pcb := &d.PCB
	log.Printf("PID %d: EXEC (PC=%d)", pcb.PID, pcb.PC)
	for {
		op := pcb.Instructions[pcb.PC].Op
		switch op {
		case api.OpExit:
			pcb.PC++
			return api.StopExit, nil
		case api.OpIO:
			d.ioDurationMS = pcb.Instructions[pcb.PC].Args[0]
			pcb.PC++
			return api.StopIO, nil
		case api.OpNoOp:
			time.Sleep(time.Duration(c.cfg.NoopDelayMS) * time.Millisecond)
			pcb.PC++
		default:
			// TODO: Translate logical addresses and execute READ, WRITE, and COPY through Memoria.
			// TODO: Apply FIFO/LRU TLB replacement and invalidate stale mappings on frame reuse.
			return api.StopError, fmt.Errorf("unsupported instruction %q at PC=%d", op, pcb.PC)
		}
		select {
		case <-d.interrupt:
			return api.StopPreempted, nil
		default:
		}
	}
}
