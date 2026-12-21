package kernel

import (
	"context"
	"errors"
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
	cfg           Config
	cpu           *api.CPUClient
	memoria       *api.MemoriaClient
	memoryTimeout time.Duration
	events        chan KernelEvent
	done          <-chan struct{}
	ioRequests    chan ioRequest
	State
}

func New(ctx context.Context, cfg Config) *Kernel {
	k := &Kernel{
		cfg:           cfg,
		cpu:           api.NewCPUClient(cfg.CPUURL),
		memoria:       api.NewMemoriaClient(cfg.MemoriaURL),
		memoryTimeout: 30 * time.Second,
		events:        make(chan KernelEvent, eventQueueCapacity),
		done:          ctx.Done(),
		ioRequests:    make(chan ioRequest, 1),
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
				k.onCPUFinished(ctx, e)
			case memoryAllocated:
				k.onMemoryAllocated(ctx, e)
			case memoryReleased:
				k.releasing--
				e.reply <- e.result
			case ioFinished:
				k.onIOFinished(ctx, e)
			case dispatchFailed:
				if k.exec != nil && e.id == k.dispatchID {
					k.finish(ctx, http.StatusBadGateway, fmt.Errorf("CPU dispatch failed: %w", e.err))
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
	occupiedSlots := len(k.readyQueue) + len(k.blockedQueue) + k.releasing
	if k.exec != nil {
		occupiedSlots++
	}
	// TODO: Prefer SUSPENDED-READY processes over NEW when admitting into READY.
	// Admit only the head of NEW so response timing cannot reorder arrivals.
	if !k.allocating && len(k.newQueue) > 0 && occupiedSlots < k.cfg.MultiprogrammingDegree {
		k.allocating = true
		go k.allocate(ctx, k.newQueue[0].pcb)
	}
	if k.exec != nil || len(k.readyQueue) == 0 {
		return
	}
	nextReadyIndex := 0
	if k.cfg.SchedulingAlgorithm == "SRT" {
		for i := range k.readyQueue {
			if k.readyQueue[i].remainingMS() < k.readyQueue[nextReadyIndex].remainingMS() {
				nextReadyIndex = i
			}
		}
	}
	nextProcess := k.readyQueue[nextReadyIndex]
	k.readyQueue = slices.Delete(k.readyQueue, nextReadyIndex, nextReadyIndex+1)
	k.exec = &nextProcess
	k.dispatchID++
	req := api.DispatchRequest{DispatchID: k.dispatchID, PCB: nextProcess.pcb}
	log.Printf("PID %d: READY -> EXEC (dispatch %d)", nextProcess.pcb.PID, req.DispatchID)
	k.dispatchAccepted = make(chan struct{})
	go k.dispatch(ctx, req, k.dispatchAccepted)
}

func (k *Kernel) allocate(ctx context.Context, pcb api.PCB) {
	allocationCtx, cancel := context.WithTimeout(ctx, k.memoryTimeout)
	rootTableID, err := k.memoria.Allocate(allocationCtx, pcb.PID, pcb.Size)
	cancel()
	select {
	case k.events <- memoryAllocated{rootTableID, err}:
	case <-ctx.Done():
	}
}

func (k *Kernel) onMemoryAllocated(ctx context.Context, e memoryAllocated) {
	k.allocating = false
	newProcess := k.newQueue[0]
	k.newQueue = slices.Delete(k.newQueue, 0, 1)
	if e.err == nil {
		newProcess.pcb.PageTable = e.table
		k.makeReady(ctx, newProcess, "NEW")
		return
	}

	log.Printf("PID %d: NEW -> EXIT: %v", newProcess.pcb.PID, e.err)
	result := submissionResult{http.StatusBadGateway, fmt.Errorf("PID %d: allocation failed: %w", newProcess.pcb.PID, e.err)}
	if errors.Is(e.err, api.ErrAllocationUnconfirmed) {
		k.startRelease(ctx, newProcess, result)
	} else {
		newProcess.reply <- result
	}
}

func (k *Kernel) makeReady(ctx context.Context, proc process, previousState string) {
	k.readyQueue = append(k.readyQueue, proc)
	log.Printf("PID %d: %s -> READY", proc.pcb.PID, previousState)
	if k.exec != nil && k.cfg.SchedulingAlgorithm == "SRT" {
		go k.interrupt(ctx, k.dispatchID, k.dispatchAccepted)
	}
}

func (k *Kernel) interrupt(ctx context.Context, dispatchID uint64, dispatchAccepted <-chan struct{}) {
	interruptCtx, cancel := context.WithTimeout(ctx, dispatchTimeout)
	defer cancel()
	// A READY arrival can race the dispatch HTTP request.
	select {
	case <-dispatchAccepted:
	case <-interruptCtx.Done():
		return
	}
	if err := k.cpu.Interrupt(interruptCtx, api.InterruptRequest{DispatchID: dispatchID}); err != nil {
		log.Printf("interrupt dispatch %d: %v", dispatchID, err)
	}
}

func (k *Kernel) dispatch(ctx context.Context, req api.DispatchRequest, dispatchAccepted chan<- struct{}) {
	dispatchCtx, cancel := context.WithTimeout(ctx, dispatchTimeout)
	defer cancel()
	if err := k.cpu.Dispatch(dispatchCtx, req); err != nil {
		select {
		case k.events <- dispatchFailed{id: req.DispatchID, err: err}:
		case <-ctx.Done():
		}
		return
	}
	close(dispatchAccepted)
}

func (k *Kernel) onCPUFinished(ctx context.Context, result cpuFinished) {
	if k.exec == nil || result.DispatchID != k.dispatchID || result.PCB.PID != k.exec.pcb.PID {
		return
	}
	running := k.exec
	running.pcb.PC = result.PCB.PC
	running.executedMS += result.ExecutedMS
	switch result.Reason {
	case api.StopExit:
		k.finish(ctx, http.StatusNoContent, nil)
	case api.StopPreempted:
		k.exec = nil
		k.readyQueue = append(k.readyQueue, *running)
		log.Printf("PID %d: EXEC -> READY (preempted)", running.pcb.PID)
	case api.StopIO:
		k.exec = nil
		running.estimateMS = k.cfg.Alpha*float64(running.executedMS) + (1-k.cfg.Alpha)*running.estimateMS
		running.executedMS = 0
		// TODO: Suspend processes that exceed the blocked timeout and readmit them after I/O completes.
		ioDuration := time.Duration(result.IODurationMS) * time.Millisecond
		k.blockedQueue = append(k.blockedQueue, blockedProcess{*running, ioDuration})
		log.Printf("PID %d: EXEC -> BLOCKED (%s)", running.pcb.PID, ioDuration)
		// Only the head is ever sent, so the one-slot channel cannot fill up.
		if len(k.blockedQueue) == 1 {
			k.startIO()
		}
	default:
		k.finish(ctx, http.StatusInternalServerError, fmt.Errorf("CPU stopped with reason %s", result.Reason))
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
	unblocked := k.blockedQueue[0].process
	k.blockedQueue = slices.Delete(k.blockedQueue, 0, 1)
	k.makeReady(ctx, unblocked, "BLOCKED")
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

func (k *Kernel) finish(ctx context.Context, status int, err error) {
	exiting := k.exec
	k.exec = nil
	if err != nil {
		log.Printf("PID %d: EXEC -> EXIT (PC=%d): %v", exiting.pcb.PID, exiting.pcb.PC, err)
		err = fmt.Errorf("PID %d: %w", exiting.pcb.PID, err)
	} else {
		log.Printf("PID %d: EXEC -> EXIT (PC=%d)", exiting.pcb.PID, exiting.pcb.PC)
	}
	k.startRelease(ctx, *exiting, submissionResult{status, err})
}

func (k *Kernel) startRelease(ctx context.Context, proc process, result submissionResult) {
	k.releasing++
	go k.release(ctx, proc.pcb.PID, memoryReleased{proc.reply, result})
}

func (k *Kernel) release(ctx context.Context, pid api.PID, completion memoryReleased) {
	for retryDelay := 100 * time.Millisecond; ; retryDelay = min(2*retryDelay, 5*time.Second) {
		attemptCtx, cancel := context.WithTimeout(ctx, k.memoryTimeout)
		err := k.memoria.Release(attemptCtx, pid)
		cancel()
		if err == nil {
			break
		}
		log.Printf("PID %d: release failed: %v; retrying in %s", pid, err, retryDelay)
		select {
		case <-ctx.Done():
			return
		case <-time.After(retryDelay):
		}
	}
	select {
	case k.events <- completion:
	case <-ctx.Done():
	}
}
