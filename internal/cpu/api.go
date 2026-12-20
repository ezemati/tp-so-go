package cpu

import (
	"encoding/json"
	"net/http"

	"github.com/ezemati/tp-so-go/internal/api"
)

func (c *CPU) Routes() http.Handler {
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
	// Reserve the single execution slot before acknowledging the dispatch.
	if !c.busy.CompareAndSwap(false, true) {
		http.Error(w, "CPU busy", http.StatusConflict)
		return
	}
	c.events <- processDispatched{DispatchID: req.DispatchID, PCB: req.PCB}
	w.WriteHeader(http.StatusAccepted)
}

func (c *CPU) handleInterrupt(w http.ResponseWriter, r *http.Request) {
	var req api.InterruptRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil || req.DispatchID == 0 {
		http.Error(w, "invalid interrupt", http.StatusBadRequest)
		return
	}
	c.events <- interruptRequested{DispatchID: req.DispatchID}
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
