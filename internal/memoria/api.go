package memoria

import (
	"encoding/json"
	"errors"
	"net/http"
	"os"

	"github.com/ezemati/tp-so-go/internal/api"
)

func (m *Memoria) Routes() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("POST /parameters", m.handleParameters)
	mux.HandleFunc("POST /allocate", m.handleAllocate)
	mux.HandleFunc("POST /suspend", m.handleSuspend)
	mux.HandleFunc("POST /release", m.handleRelease)
	mux.HandleFunc("POST /second-level", m.handleSecondLevel)
	mux.HandleFunc("POST /frame", m.handleFrame)
	mux.HandleFunc("POST /read", m.handleRead)
	mux.HandleFunc("POST /write", m.handleWrite)
	return mux
}

func (m *Memoria) handleParameters(w http.ResponseWriter, r *http.Request) {
	var req struct{}
	if !api.DecodeRequest(r, &req) {
		http.Error(w, "invalid request", http.StatusBadRequest)
		return
	}
	event := parametersRequested{reply: make(chan api.PagingParameters, 1)}
	if m.sendEvent(w, r, event) {
		params := <-event.reply
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(params)
	}
}

func (m *Memoria) handleAllocate(w http.ResponseWriter, r *http.Request) {
	var req api.Allocation
	if !api.DecodeRequest(r, &req) {
		http.Error(w, "invalid request", http.StatusBadRequest)
		return
	}
	event := allocationRequested{request: req, reply: make(chan result, 1)}
	if m.sendEvent(w, r, event) {
		writeResult(w, <-event.reply)
	}
}

func (m *Memoria) handleSuspend(w http.ResponseWriter, r *http.Request) {
	var pid api.PID
	if !api.DecodeRequest(r, &pid) {
		http.Error(w, "invalid request", http.StatusBadRequest)
		return
	}
	event := suspendRequested{pid: pid, reply: make(chan result, 1)}
	if m.sendEvent(w, r, event) {
		res := <-event.reply
		m.waitSwapDelay(res.swapTransfers)
		writeStatus(w, res.err)
	}
}

func (m *Memoria) handleRelease(w http.ResponseWriter, r *http.Request) {
	var pid api.PID
	if !api.DecodeRequest(r, &pid) {
		http.Error(w, "invalid request", http.StatusBadRequest)
		return
	}
	event := releaseRequested{pid: pid, reply: make(chan error, 1)}
	if m.sendEvent(w, r, event) {
		writeStatus(w, <-event.reply)
	}
}

func (m *Memoria) handleSecondLevel(w http.ResponseWriter, r *http.Request) {
	var req api.TableLookup
	if !api.DecodeRequest(r, &req) {
		http.Error(w, "invalid request", http.StatusBadRequest)
		return
	}
	m.waitMemoryDelay()
	event := secondLevelRequested{request: req, reply: make(chan result, 1)}
	if m.sendEvent(w, r, event) {
		writeResult(w, <-event.reply)
	}
}

func (m *Memoria) handleFrame(w http.ResponseWriter, r *http.Request) {
	var req api.TableLookup
	if !api.DecodeRequest(r, &req) {
		http.Error(w, "invalid request", http.StatusBadRequest)
		return
	}
	m.waitMemoryDelay()
	event := frameRequested{request: req, reply: make(chan result, 1)}
	if m.sendEvent(w, r, event) {
		res := <-event.reply
		m.waitSwapDelay(res.swapTransfers)
		writeResult(w, res)
	}
}

func (m *Memoria) handleRead(w http.ResponseWriter, r *http.Request) {
	var req api.MemoryAccess
	if !api.DecodeRequest(r, &req) {
		http.Error(w, "invalid request", http.StatusBadRequest)
		return
	}
	m.waitMemoryDelay()
	event := readRequested{request: req, reply: make(chan result, 1)}
	if m.sendEvent(w, r, event) {
		writeResult(w, <-event.reply)
	}
}

func (m *Memoria) handleWrite(w http.ResponseWriter, r *http.Request) {
	var req api.MemoryAccess
	if !api.DecodeRequest(r, &req) {
		http.Error(w, "invalid request", http.StatusBadRequest)
		return
	}
	m.waitMemoryDelay()
	event := writeRequested{request: req, reply: make(chan error, 1)}
	if m.sendEvent(w, r, event) {
		writeStatus(w, <-event.reply)
	}
}

func (m *Memoria) sendEvent(w http.ResponseWriter, r *http.Request, event MemoriaEvent) bool {
	select {
	case m.events <- event:
		return true
	case <-r.Context().Done():
		return false
	case <-m.done:
		http.Error(w, "memory stopped", http.StatusServiceUnavailable)
		return false
	}
}

func writeResult(w http.ResponseWriter, res result) {
	if res.err != nil {
		writeStatus(w, res.err)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(res.value)
}

func writeStatus(w http.ResponseWriter, err error) {
	if err == nil {
		w.WriteHeader(http.StatusNoContent)
		return
	}
	status := http.StatusBadRequest
	var pathErr *os.PathError
	if errors.As(err, &pathErr) {
		status = http.StatusInternalServerError
	}
	http.Error(w, err.Error(), status)
}
