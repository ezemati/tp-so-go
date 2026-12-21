package cpu

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ezemati/tp-so-go/internal/api"
)

func newTestCPU(t *testing.T, cfg Config) (*api.CPUClient, <-chan api.DispatchResult) {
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
	cfg.KernelURL = kernel.URL
	cpu := New(t.Context(), cfg)
	server := httptest.NewServer(cpu.Routes())
	t.Cleanup(server.Close)
	return api.NewCPUClient(server.URL), finished
}

func checkResult(t *testing.T, finished <-chan api.DispatchResult, want api.DispatchResult) {
	t.Helper()
	select {
	case got := <-finished:
		if got.ExecutedMS < want.ExecutedMS {
			t.Fatalf("executed %dms, want at least %dms", got.ExecutedMS, want.ExecutedMS)
		}
		want.ExecutedMS = got.ExecutedMS
		if !reflect.DeepEqual(got, want) {
			t.Fatalf("got %+v, want %+v", got, want)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("missing completion")
	}
}

func TestExitClearsProcessState(t *testing.T) {
	kernel := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusAccepted)
	}))
	defer kernel.Close()
	cpu := New(t.Context(), Config{KernelURL: kernel.URL})
	cpu.TLB[3] = 7
	pcb := api.PCB{PID: 1, Instructions: []api.Instruction{{Op: api.OpExit}}}
	cpu.onDispatch(t.Context(), processDispatched{DispatchID: 1, PCB: pcb})

	if cpu.Current != nil || len(cpu.TLB) != 0 {
		t.Fatalf("process state retained after EXIT: %+v", cpu.State)
	}
}

func TestDispatchYieldsOnIO(t *testing.T) {
	client, finished := newTestCPU(t, Config{NoopDelayMS: 10})
	pcb := api.PCB{PID: 1, Instructions: []api.Instruction{
		{Op: api.OpNoOp}, {Op: api.OpIO, Args: []uint32{5000}}, {Op: api.OpExit},
	}}
	if err := client.Dispatch(t.Context(), api.DispatchRequest{DispatchID: 1, PCB: pcb}); err != nil {
		t.Fatal(err)
	}
	pcb.PC = 2
	checkResult(t, finished, api.DispatchResult{DispatchID: 1, PCB: pcb, Reason: api.StopIO, IODurationMS: 5000, ExecutedMS: 10})
}

func TestDispatchAndInterrupt(t *testing.T) {
	client, finished := newTestCPU(t, Config{NoopDelayMS: 100})
	pcb := api.PCB{
		PID: 7, Size: 64, PageTable: 3, PC: 1,
		Instructions: []api.Instruction{
			{Op: api.OpExit}, {Op: api.OpNoOp}, {Op: api.OpNoOp}, {Op: api.OpExit}, {Op: api.OpNoOp},
		},
	}
	if err := client.Dispatch(t.Context(), api.DispatchRequest{DispatchID: 1, PCB: pcb}); err != nil {
		t.Fatal(err)
	}
	if err := client.Dispatch(t.Context(), api.DispatchRequest{DispatchID: 2, PCB: pcb}); err == nil || !strings.Contains(err.Error(), "409") {
		t.Errorf("expected busy CPU, got %v", err)
	}
	if err := client.Interrupt(t.Context(), api.InterruptRequest{DispatchID: 99}); err != nil {
		t.Fatal(err)
	}
	if err := client.Interrupt(t.Context(), api.InterruptRequest{DispatchID: 1}); err != nil {
		t.Fatal(err)
	}
	pcb.PC = 2
	checkResult(t, finished, api.DispatchResult{DispatchID: 1, PCB: pcb, Reason: api.StopPreempted, ExecutedMS: 100})

	if err := client.Dispatch(t.Context(), api.DispatchRequest{DispatchID: 2, PCB: pcb}); err != nil {
		t.Fatal(err)
	}
	if err := client.Interrupt(t.Context(), api.InterruptRequest{DispatchID: 1}); err != nil {
		t.Fatal(err)
	}
	pcb.PC = 4
	checkResult(t, finished, api.DispatchResult{DispatchID: 2, PCB: pcb, Reason: api.StopExit, ExecutedMS: 100})
}

func TestCompletionRetries(t *testing.T) {
	want := api.DispatchResult{DispatchID: 3, PCB: api.PCB{PID: 7, PC: 1}, Reason: api.StopExit}
	for status, wantCalls := range map[int]int32{http.StatusServiceUnavailable: 2, http.StatusBadRequest: 1} {
		t.Run(http.StatusText(status), func(t *testing.T) {
			var calls atomic.Int32
			kernel := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				var got api.DispatchResult
				if err := json.NewDecoder(r.Body).Decode(&got); err != nil || !reflect.DeepEqual(got, want) {
					t.Errorf("completion: got %+v, want %+v (decode error: %v)", got, want, err)
				}
				if calls.Add(1) == 1 {
					w.WriteHeader(status)
				}
			}))
			defer kernel.Close()

			cpu := CPU{kernel: api.NewKernelClient(kernel.URL)}
			cpu.reportCompletion(t.Context(), want)
			if got := calls.Load(); got != wantCalls {
				t.Fatalf("got %d completion attempts, want %d", got, wantCalls)
			}
		})
	}
}

func TestDispatchRejectsInvalidPrograms(t *testing.T) {
	server := httptest.NewServer(New(t.Context(), Config{}).Routes())
	defer server.Close()
	client := api.NewCPUClient(server.URL)
	for _, pcb := range []api.PCB{
		{PID: 1, PC: 2, Instructions: []api.Instruction{{Op: api.OpExit}}},
		{PID: 1, Instructions: []api.Instruction{{Op: api.OpNoOp}}},
		{PID: 1, Instructions: []api.Instruction{{Op: "UNKNOWN"}, {Op: api.OpExit}}},
		{PID: 1, Instructions: []api.Instruction{{Op: api.OpIO}, {Op: api.OpExit}}},
		{PID: 0, Instructions: []api.Instruction{{Op: api.OpExit}}},
	} {
		if err := client.Dispatch(t.Context(), api.DispatchRequest{DispatchID: 1, PCB: pcb}); err == nil {
			t.Errorf("accepted invalid PCB: %+v", pcb)
		}
	}
}

func TestUnsupportedInstructionReportsFailure(t *testing.T) {
	client, finished := newTestCPU(t, Config{})
	// All known opcodes pass validation. Execution stops at the first unsupported one.
	pcb := api.PCB{PID: 1, Instructions: []api.Instruction{
		{Op: api.OpNoOp}, {Op: api.OpRead}, {Op: api.OpWrite},
		{Op: api.OpCopy}, {Op: api.OpIO, Args: []uint32{1}}, {Op: api.OpExit},
	}}
	req := api.DispatchRequest{DispatchID: 3, PCB: pcb}
	if err := client.Dispatch(t.Context(), req); err != nil {
		t.Fatal(err)
	}
	pcb.PC = 1
	checkResult(t, finished, api.DispatchResult{DispatchID: 3, PCB: pcb, Reason: api.StopError})
}
