package kernel

import (
	"context"
	"encoding/json"
	"log"
	"net/http"

	"github.com/ezemati/tp-so-go/internal/api"
)

const eventQueueCapacity = 64

type Kernel struct {
	cfg    Config
	events chan KernelEvent
}

func New(ctx context.Context, cfg Config) *Kernel {
	k := &Kernel{cfg: cfg, events: make(chan KernelEvent, eventQueueCapacity)}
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
			case CpuFinished:
				k.onCPUFinished(e.Result)
			default:
				log.Printf("unhandled kernel event: %T", e)
			}
		}
	}
}

func (k *Kernel) onCPUFinished(result api.DispatchResult) {
	log.Printf("PID %d: dispatch %d stopped: %s (PC=%d)", result.PCB.PID, result.DispatchID, result.Reason, result.PCB.PC)
	// TODO: Update process state and dispatch the next ready process.
}

func (k *Kernel) handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("POST /cpu-finished", func(w http.ResponseWriter, r *http.Request) {
		var result api.DispatchResult
		if err := json.NewDecoder(r.Body).Decode(&result); err != nil || result.DispatchID == 0 || result.Reason == "" {
			http.Error(w, "invalid dispatch result", http.StatusBadRequest)
			return
		}
		select {
		case k.events <- CpuFinished{Result: result}:
			w.WriteHeader(http.StatusAccepted)
		case <-r.Context().Done():
		}
	})
	return mux
}
