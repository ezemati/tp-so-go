package kernel

import (
	"net/http"

	"github.com/ezemati/tp-so-go/internal/api"
)

func (k *Kernel) Routes() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("POST /submit", k.handleSubmit)
	mux.HandleFunc("POST /cpu-finished", k.handleCPUFinished)
	return mux
}

func (k *Kernel) handleCPUFinished(w http.ResponseWriter, r *http.Request) {
	var result api.DispatchResult
	if !api.DecodeRequest(r, &result) || result.DispatchID == 0 || result.PCB.PID == 0 || result.ExecutedMS < 0 {
		http.Error(w, "invalid dispatch result", http.StatusBadRequest)
		return
	}
	switch result.Reason {
	case api.StopExit, api.StopError, api.StopIO, api.StopPreempted:
	default:
		http.Error(w, "invalid dispatch result", http.StatusBadRequest)
		return
	}
	event := cpuFinished(result)
	select {
	case k.events <- event:
		w.WriteHeader(http.StatusAccepted)
	case <-r.Context().Done():
	case <-k.done:
		http.Error(w, "Kernel stopped", http.StatusServiceUnavailable)
	}
}

type submissionResult struct {
	status int
	err    error
}

func (k *Kernel) handleSubmit(w http.ResponseWriter, r *http.Request) {
	var program api.Submission
	if !api.DecodeRequest(r, &program) {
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
