package kernel

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"math"
	"net/http"
	"time"

	"github.com/ezemati/tp-so-go/internal/api"
)

const eventQueueCapacity = 64
const dispatchTimeout = 5 * time.Second

type Kernel struct {
	cfg    Config
	cpu    *api.CPUClient
	events chan KernelEvent
	done   <-chan struct{}

	newQueue   []process
	readyQueue []process
	exec       *process
	lastPID    api.PID
	dispatchID uint64

	// TODO: Uncomment and maintain this map when Kernel needs to look up arbitrary processes by PID.
	// processes map[api.PID]*process
}

type process struct {
	pcb   api.PCB
	reply chan submissionResult
}

type submissionResult struct {
	status int
	err    error
}

func New(ctx context.Context, cfg Config) *Kernel {
	k := &Kernel{
		cfg:    cfg,
		cpu:    api.NewCPUClient(cfg.CPUURL),
		events: make(chan KernelEvent, eventQueueCapacity),
		done:   ctx.Done(),
	}
	go k.run(ctx)
	return k
}

func (k *Kernel) ListenAndServe() error {
	return http.ListenAndServe(k.cfg.ListenAddr, k.handler())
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
			case CpuFinished:
				k.onCPUFinished(e.Result)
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
	k.newQueue = append(k.newQueue, process{pcb: pcb, reply: e.reply})
	log.Printf("PID %d: NEW", pcb.PID)
}

func (k *Kernel) schedule(ctx context.Context) {
	admitted := len(k.readyQueue)
	if k.exec != nil {
		admitted++
	}
	// TODO: Prefer SUSPENDED-READY processes over NEW when admitting into READY.
	for len(k.newQueue) > 0 && admitted < k.cfg.MultiprogrammingDegree {
		p := k.newQueue[0]
		// TODO: Allocate the page tables and swap file through Memoria before moving NEW to READY.
		k.newQueue[0] = process{}
		k.newQueue = k.newQueue[1:]
		k.readyQueue = append(k.readyQueue, p)
		admitted++
		log.Printf("PID %d: NEW -> READY", p.pcb.PID)
	}
	// TODO: Under SRT, request an interrupt when a process joins READY while the CPU is busy.
	if k.exec != nil || len(k.readyQueue) == 0 {
		return
	}
	// TODO: Select the shortest remaining burst under SRT; keep head-of-queue selection for FIFO.
	p := k.readyQueue[0]
	k.readyQueue[0] = process{}
	k.readyQueue = k.readyQueue[1:]
	k.exec = &p
	k.dispatchID++
	req := api.DispatchRequest{DispatchID: k.dispatchID, PCB: p.pcb}
	log.Printf("PID %d: READY -> EXEC (dispatch %d)", p.pcb.PID, req.DispatchID)
	go k.dispatch(ctx, req)
}

func (k *Kernel) dispatch(ctx context.Context, req api.DispatchRequest) {
	timeout, cancel := context.WithTimeout(ctx, dispatchTimeout)
	defer cancel()
	if err := k.cpu.Dispatch(timeout, req); err != nil {
		select {
		case k.events <- dispatchFailed{id: req.DispatchID, err: err}:
		case <-ctx.Done():
		}
	}
}

func (k *Kernel) onCPUFinished(result api.DispatchResult) {
	if k.exec == nil || result.DispatchID != k.dispatchID || result.PCB.PID != k.exec.pcb.PID {
		return
	}
	k.exec.pcb = result.PCB
	// TODO: Update the SRT burst estimate when a CPU burst ends.
	if result.Reason == api.StopExit {
		k.finish(http.StatusNoContent, nil)
		return
	}
	// TODO: On StopPreempted, requeue in READY with the remaining burst estimate.
	// TODO: On StopIO, join the FIFO BLOCKED queue and move back to READY when I/O completes.
	// TODO: Suspend processes that exceed the blocked timeout and readmit them after I/O completes.
	k.finish(http.StatusInternalServerError, fmt.Errorf("CPU stopped with reason %s", result.Reason))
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

func (k *Kernel) handleSubmit(w http.ResponseWriter, r *http.Request) {
	var program api.Submission
	if !decodeRequest(r, &program) {
		http.Error(w, "invalid submission", http.StatusBadRequest)
		return
	}
	if err := program.Validate(); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	if k.cfg.MultiprogrammingDegree <= 0 {
		http.Error(w, "no admission slots configured", http.StatusServiceUnavailable)
		return
	}

	reply := make(chan submissionResult, 1)
	select {
	case k.events <- programSubmitted{program: program, reply: reply}:
	case <-r.Context().Done():
		return
	case <-k.done:
		http.Error(w, "Kernel stopped", http.StatusServiceUnavailable)
		return
	}
	select {
	case result := <-reply:
		if result.err != nil {
			http.Error(w, result.err.Error(), result.status)
			return
		}
		w.WriteHeader(result.status)
	case <-r.Context().Done():
	case <-k.done:
		http.Error(w, "Kernel stopped", http.StatusServiceUnavailable)
	}
}

func (k *Kernel) handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("POST /submit", k.handleSubmit)
	mux.HandleFunc("POST /cpu-finished", func(w http.ResponseWriter, r *http.Request) {
		var result api.DispatchResult
		if !decodeRequest(r, &result) || result.DispatchID == 0 || result.PCB.PID == 0 {
			http.Error(w, "invalid dispatch result", http.StatusBadRequest)
			return
		}
		switch result.Reason {
		case api.StopExit, api.StopError, api.StopIO, api.StopPreempted:
		default:
			http.Error(w, "invalid dispatch result", http.StatusBadRequest)
			return
		}
		select {
		case k.events <- CpuFinished{Result: result}:
			w.WriteHeader(http.StatusAccepted)
		case <-r.Context().Done():
		case <-k.done:
			http.Error(w, "Kernel stopped", http.StatusServiceUnavailable)
		}
	})
	return mux
}

func decodeRequest(r *http.Request, value any) bool {
	decoder := json.NewDecoder(r.Body)
	return decoder.Decode(value) == nil && decoder.Decode(new(json.RawMessage)) == io.EOF
}
