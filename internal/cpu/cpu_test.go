package cpu

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/ezemati/tp-so-go/internal/api"
)

func newTestCPU(t *testing.T, delayMS int) (*api.CPUClient, <-chan api.DispatchResult) {
	t.Helper()
	finished := make(chan api.DispatchResult, 2)
	kernel := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var result api.DispatchResult
		if r.Method != "POST" || r.URL.Path != "/cpu-finished" || json.NewDecoder(r.Body).Decode(&result) != nil {
			t.Error("invalid completion request")
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		finished <- result
		w.WriteHeader(http.StatusAccepted)
	}))
	t.Cleanup(kernel.Close)
	cpu := New(t.Context(), Config{KernelURL: kernel.URL, NoopDelayMS: delayMS})
	server := httptest.NewServer(cpu.handler())
	t.Cleanup(server.Close)
	return api.NewCPUClient(server.URL), finished
}

func checkResult(t *testing.T, finished <-chan api.DispatchResult, want api.DispatchResult) {
	t.Helper()
	select {
	case got := <-finished:
		if !reflect.DeepEqual(got, want) {
			t.Fatalf("got %+v, want %+v", got, want)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("missing completion")
	}
}

func TestDispatchAndInterrupt(t *testing.T) {
	client, finished := newTestCPU(t, 100)
	pcb := api.PCB{
		PID: 7, Size: 64, PageTable: 3, PC: 1,
		Instructions: []api.Instruction{
			{Op: api.OpExit}, {Op: api.OpNoOp}, {Op: api.OpNoOp}, {Op: api.OpExit}, {Op: api.OpNoOp},
		},
	}
	start := time.Now()
	if err := client.Dispatch(t.Context(), api.DispatchRequest{DispatchID: 1, PCB: pcb}); err != nil {
		t.Fatal(err)
	}
	if err := client.Dispatch(t.Context(), api.DispatchRequest{DispatchID: 2, PCB: pcb}); err == nil || !strings.Contains(err.Error(), "409") {
		t.Fatalf("expected busy CPU, got %v", err)
	}
	if err := client.Interrupt(t.Context(), api.InterruptRequest{DispatchID: 1}); err != nil {
		t.Fatal(err)
	}
	pcb.PC = 2
	checkResult(t, finished, api.DispatchResult{DispatchID: 1, PCB: pcb, Reason: api.StopPreempted})

	if err := client.Dispatch(t.Context(), api.DispatchRequest{DispatchID: 2, PCB: pcb}); err != nil {
		t.Fatal(err)
	}
	if err := client.Interrupt(t.Context(), api.InterruptRequest{DispatchID: 1}); err != nil {
		t.Fatal(err)
	}
	pcb.PC = 4
	checkResult(t, finished, api.DispatchResult{DispatchID: 2, PCB: pcb, Reason: api.StopExit})
	if time.Since(start) < 200*time.Millisecond {
		t.Error("expected both NO_OP delays")
	}
}

func TestDispatchRejectsInvalidPrograms(t *testing.T) {
	server := httptest.NewServer(New(t.Context(), Config{}).handler())
	defer server.Close()
	client := api.NewCPUClient(server.URL)
	for _, pcb := range []api.PCB{
		{PC: 2, Instructions: []api.Instruction{{Op: api.OpExit}}},
		{Instructions: []api.Instruction{{Op: api.OpNoOp}}},
		{Instructions: []api.Instruction{{Op: "UNKNOWN"}, {Op: api.OpExit}}},
	} {
		if err := client.Dispatch(t.Context(), api.DispatchRequest{DispatchID: 1, PCB: pcb}); err == nil {
			t.Errorf("accepted invalid PCB: %+v", pcb)
		}
	}
}

func TestUnsupportedInstructionReportsFailure(t *testing.T) {
	client, finished := newTestCPU(t, 0)
	// All known opcodes pass validation. Execution stops at the first unsupported one.
	pcb := api.PCB{Instructions: []api.Instruction{
		{Op: api.OpNoOp}, {Op: api.OpRead}, {Op: api.OpWrite},
		{Op: api.OpCopy}, {Op: api.OpIO}, {Op: api.OpExit},
	}}
	req := api.DispatchRequest{DispatchID: 3, PCB: pcb}
	if err := client.Dispatch(t.Context(), req); err != nil {
		t.Fatal(err)
	}
	pcb.PC = 1
	checkResult(t, finished, api.DispatchResult{DispatchID: 3, PCB: pcb, Reason: api.StopError})
}
