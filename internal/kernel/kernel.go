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
				k.occupiedSlots--
				e.reply <- e.result
			case blockedTimeout:
				k.onBlockedTimeout(ctx, e.request)
			case memorySuspended:
				k.onMemorySuspended(e.request)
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
	k.admit(ctx)
	if k.exec != nil || len(k.readyQueue) == 0 {
		return
	}
	k.exec = k.takeNextReady()
	k.dispatchID++
	req := api.DispatchRequest{DispatchID: k.dispatchID, PCB: k.exec.pcb}
	log.Printf("PID %d: READY -> EXEC (dispatch %d)", req.PCB.PID, req.DispatchID)
	k.dispatchAccepted = make(chan struct{})
	go k.dispatch(ctx, req, k.dispatchAccepted)
}

// FIFO takes the head. SRT keeps FIFO order for equal remaining times.
func (k *Kernel) takeNextReady() *process {
	next := 0
	if k.cfg.SchedulingAlgorithm == "SRT" {
		for i, candidate := range k.readyQueue {
			if candidate.remainingMS() < k.readyQueue[next].remainingMS() {
				next = i
			}
		}
	}
	proc := k.readyQueue[next]
	k.readyQueue = slices.Delete(k.readyQueue, next, next+1)
	return &proc
}

func (k *Kernel) admit(ctx context.Context) {
	for len(k.suspendedReady) > 0 && k.occupiedSlots < k.cfg.MultiprogrammingDegree {
		proc := k.suspendedReady[0]
		k.suspendedReady = slices.Delete(k.suspendedReady, 0, 1)
		k.occupiedSlots++
		k.makeReady(ctx, proc, "SUSPENDED-READY")
	}
	// Admit only the head of NEW so response timing cannot reorder arrivals.
	if !k.allocating && len(k.newQueue) > 0 && k.occupiedSlots < k.cfg.MultiprogrammingDegree {
		k.occupiedSlots++
		k.allocating = true
		go k.allocate(ctx, k.newQueue[0].pcb)
	}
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
		k.occupiedSlots--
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
		running.completeBurst(k.cfg.Alpha)
		ioDuration := time.Duration(result.IODurationMS) * time.Millisecond
		k.block(ctx, *running, ioDuration)
	default:
		k.finish(ctx, http.StatusInternalServerError, fmt.Errorf("CPU stopped with reason %s", result.Reason))
	}
}

func (k *Kernel) block(ctx context.Context, proc process, duration time.Duration) {
	request := &blockedProcess{process: proc, duration: duration}
	k.blockedQueue = append(k.blockedQueue, request)
	request.timer = time.AfterFunc(time.Duration(k.cfg.MaxBlockedTimeMS)*time.Millisecond, func() {
		select {
		case k.events <- blockedTimeout{request}:
		case <-ctx.Done():
		}
	})
	log.Printf("PID %d: EXEC -> BLOCKED (%s)", proc.pcb.PID, duration)
	// Only the head is ever sent, so the one-slot channel cannot fill up.
	if len(k.blockedQueue) == 1 {
		k.startIO()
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
	request := k.blockedQueue[0]
	k.blockedQueue = slices.Delete(k.blockedQueue, 0, 1)
	request.timer.Stop()
	request.ioDone = true
	// While suspending, onMemorySuspended handles the transition.
	switch request.suspension {
	case notSuspended:
		k.makeReady(ctx, request.process, "BLOCKED")
	case suspended:
		k.enqueueSuspendedReady(request.process)
	}
	if len(k.blockedQueue) > 0 {
		k.startIO()
	}
}

func (k *Kernel) onBlockedTimeout(ctx context.Context, request *blockedProcess) {
	// Stop cannot retract a timeout already queued for an earlier I/O.
	if request.ioDone || request.suspension != notSuspended {
		return
	}
	request.suspension = suspending
	pid := request.process.pcb.PID
	log.Printf("PID %d: BLOCKED -> SUSPENDING", pid)
	go k.retryMemory(ctx, pid, "suspend", k.memoria.Suspend, memorySuspended{request})
}

func (k *Kernel) onMemorySuspended(request *blockedProcess) {
	if request.suspension != suspending {
		return
	}
	request.suspension = suspended
	k.occupiedSlots--
	log.Printf("PID %d: SUSPENDING -> SUSPENDED-BLOCKED", request.process.pcb.PID)
	if request.ioDone {
		k.enqueueSuspendedReady(request.process)
	}
}

func (k *Kernel) enqueueSuspendedReady(proc process) {
	k.suspendedReady = append(k.suspendedReady, proc)
	log.Printf("PID %d: SUSPENDED-BLOCKED -> SUSPENDED-READY", proc.pcb.PID)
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
	go k.retryMemory(ctx, proc.pcb.PID, "release", k.memoria.Release, memoryReleased{proc.reply, result})
}

func (k *Kernel) retryMemory(ctx context.Context, pid api.PID, operation string, call func(context.Context, api.PID) error, completion KernelEvent) {
	for retryDelay := 100 * time.Millisecond; ; retryDelay = min(2*retryDelay, 5*time.Second) {
		attemptCtx, cancel := context.WithTimeout(ctx, k.memoryTimeout)
		err := call(attemptCtx, pid)
		cancel()
		if err == nil {
			break
		}
		log.Printf("PID %d: %s failed: %v; retrying in %s", pid, operation, err, retryDelay)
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
