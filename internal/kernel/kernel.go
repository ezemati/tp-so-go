package kernel

import (
	"context"
	"fmt"
	"log"
	"math"
	"net/http"
	"slices"
	"time"

	"github.com/ezemati/tp-so-go/internal/api"
)

const eventQueueCapacity = 64
const dispatchTimeout = 5 * time.Second

type Kernel struct {
	cfg        Config
	cpu        *api.CPUClient
	events     chan KernelEvent
	done       <-chan struct{}
	ioRequests chan ioRequest
	State
}

func New(ctx context.Context, cfg Config) *Kernel {
	k := &Kernel{
		cfg:        cfg,
		cpu:        api.NewCPUClient(cfg.CPUURL),
		events:     make(chan KernelEvent, eventQueueCapacity),
		done:       ctx.Done(),
		ioRequests: make(chan ioRequest, 1),
	}
	go k.runIODevice(ctx)
	go k.run(ctx)
	return k
}

func (k *Kernel) ListenAndServe() error {
	return http.ListenAndServe(k.cfg.ListenAddr, k.Routes())
}

func (k *Kernel) run(ctx context.Context) {
	for {
		select {
		case <-ctx.Done():
			return
		case event := <-k.events:
			switch e := event.(type) {
			case programSubmitted:
				k.onSubmit(e)
			case cpuFinished:
				k.onCPUFinished(e)
			case ioFinished:
				k.onIOFinished(ctx, e)
			case dispatchFailed:
				if k.exec != nil && e.id == k.dispatchID {
					k.finish(http.StatusBadGateway, fmt.Errorf("CPU dispatch failed: %w", e.err))
				}
			default:
				log.Printf("unhandled kernel event: %T", e)
			}
			k.schedule(ctx)
		}
	}
}

func (k *Kernel) onSubmit(e programSubmitted) {
	if k.lastPID == math.MaxUint32 {
		e.reply <- submissionResult{http.StatusServiceUnavailable, fmt.Errorf("no PIDs available")}
		return
	}
	k.lastPID++
	pcb := api.PCB{PID: k.lastPID, Size: e.program.Size, Instructions: e.program.Instructions}
	k.newQueue = append(k.newQueue, process{pcb: pcb, reply: e.reply, estimateMS: float64(k.cfg.InitialEstimateMS)})
	log.Printf("PID %d: NEW", pcb.PID)
}

func (k *Kernel) schedule(ctx context.Context) {
	admitted := len(k.readyQueue) + len(k.blockedQueue)
	if k.exec != nil {
		admitted++
	}
	// TODO: Prefer SUSPENDED-READY processes over NEW when admitting into READY.
	for len(k.newQueue) > 0 && admitted < k.cfg.MultiprogrammingDegree {
		p := k.newQueue[0]
		// TODO: Allocate the page tables and swap file through Memoria before moving NEW to READY.
		k.newQueue = slices.Delete(k.newQueue, 0, 1)
		k.makeReady(ctx, p, "NEW")
		admitted++
	}
	if k.exec != nil || len(k.readyQueue) == 0 {
		return
	}
	best := 0
	if k.cfg.SchedulingAlgorithm == "SRT" {
		for i := range k.readyQueue {
			if k.readyQueue[i].remainingMS() < k.readyQueue[best].remainingMS() {
				best = i
			}
		}
	}
	p := k.readyQueue[best]
	k.readyQueue = slices.Delete(k.readyQueue, best, best+1)
	k.exec = &p
	k.dispatchID++
	req := api.DispatchRequest{DispatchID: k.dispatchID, PCB: p.pcb}
	log.Printf("PID %d: READY -> EXEC (dispatch %d)", p.pcb.PID, req.DispatchID)
	k.dispatchAccepted = make(chan struct{})
	go k.dispatch(ctx, req, k.dispatchAccepted)
}

func (k *Kernel) makeReady(ctx context.Context, p process, from string) {
	k.readyQueue = append(k.readyQueue, p)
	log.Printf("PID %d: %s -> READY", p.pcb.PID, from)
	if k.exec != nil && k.cfg.SchedulingAlgorithm == "SRT" {
		go k.interrupt(ctx, k.dispatchID, k.dispatchAccepted)
	}
}

func (k *Kernel) interrupt(ctx context.Context, id uint64, dispatchAccepted <-chan struct{}) {
	timeout, cancel := context.WithTimeout(ctx, dispatchTimeout)
	defer cancel()
	// A READY arrival can race the dispatch HTTP request.
	select {
	case <-dispatchAccepted:
	case <-timeout.Done():
		return
	}
	if err := k.cpu.Interrupt(timeout, api.InterruptRequest{DispatchID: id}); err != nil {
		log.Printf("interrupt dispatch %d: %v", id, err)
	}
}

func (k *Kernel) dispatch(ctx context.Context, req api.DispatchRequest, dispatchAccepted chan<- struct{}) {
	timeout, cancel := context.WithTimeout(ctx, dispatchTimeout)
	defer cancel()
	if err := k.cpu.Dispatch(timeout, req); err != nil {
		select {
		case k.events <- dispatchFailed{id: req.DispatchID, err: err}:
		case <-ctx.Done():
		}
		return
	}
	close(dispatchAccepted)
}

func (k *Kernel) onCPUFinished(result cpuFinished) {
	if k.exec == nil || result.DispatchID != k.dispatchID || result.PCB.PID != k.exec.pcb.PID {
		return
	}
	p := k.exec
	p.pcb = result.PCB
	p.executedMS += result.ExecutedMS
	switch result.Reason {
	case api.StopExit:
		k.finish(http.StatusNoContent, nil)
	case api.StopPreempted:
		k.exec = nil
		k.readyQueue = append(k.readyQueue, *p)
		log.Printf("PID %d: EXEC -> READY (preempted)", p.pcb.PID)
	case api.StopIO:
		k.exec = nil
		p.estimateMS = k.cfg.Alpha*float64(p.executedMS) + (1-k.cfg.Alpha)*p.estimateMS
		p.executedMS = 0
		// TODO: Suspend processes that exceed the blocked timeout and readmit them after I/O completes.
		duration := time.Duration(result.IODurationMS) * time.Millisecond
		k.blockedQueue = append(k.blockedQueue, blockedProcess{*p, duration})
		log.Printf("PID %d: EXEC -> BLOCKED (%s)", p.pcb.PID, duration)
		// Only the head is ever sent, so the one-slot channel cannot fill up.
		if len(k.blockedQueue) == 1 {
			k.startIO()
		}
	default:
		k.finish(http.StatusInternalServerError, fmt.Errorf("CPU stopped with reason %s", result.Reason))
	}
}

func (k *Kernel) startIO() {
	head := k.blockedQueue[0]
	k.ioRequests <- ioRequest{pid: head.process.pcb.PID, duration: head.duration}
}

func (k *Kernel) onIOFinished(ctx context.Context, e ioFinished) {
	if len(k.blockedQueue) == 0 || k.blockedQueue[0].process.pcb.PID != e.pid {
		return
	}
	p := k.blockedQueue[0].process
	k.blockedQueue = slices.Delete(k.blockedQueue, 0, 1)
	k.makeReady(ctx, p, "BLOCKED")
	if len(k.blockedQueue) > 0 {
		k.startIO()
	}
}

type ioRequest struct {
	pid      api.PID
	duration time.Duration
}

func (k *Kernel) runIODevice(ctx context.Context) {
	for {
		select {
		case <-ctx.Done():
			return
		case req := <-k.ioRequests:
			log.Printf("PID %d: I/O service started (%s)", req.pid, req.duration)
			select {
			case <-ctx.Done():
				return
			case <-time.After(req.duration):
			}
			select {
			case <-ctx.Done():
				return
			case k.events <- ioFinished{pid: req.pid}:
			}
		}
	}
}

func (k *Kernel) finish(status int, err error) {
	// TODO: Have Memoria release the process's frames and swap file before freeing its slot and replying.
	p := k.exec
	k.exec = nil
	if err != nil {
		log.Printf("PID %d: EXEC -> EXIT (PC=%d): %v", p.pcb.PID, p.pcb.PC, err)
		err = fmt.Errorf("PID %d: %w", p.pcb.PID, err)
	} else {
		log.Printf("PID %d: EXEC -> EXIT (PC=%d)", p.pcb.PID, p.pcb.PC)
	}
	p.reply <- submissionResult{status: status, err: err}
}
