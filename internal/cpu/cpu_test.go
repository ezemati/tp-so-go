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
	"github.com/ezemati/tp-so-go/internal/memoria"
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
	pcb := api.PCB{PID: 1, Instructions: []api.Instruction{{Op: api.OpExit}}}
	cpu.onDispatch(t.Context(), processDispatched{DispatchID: 1, PCB: pcb})

	if cpu.Current != nil {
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
	routes := New(t.Context(), Config{}).Routes()
	body := strings.NewReader(`{"dispatch_id":1,"pcb":{"pid":1,"instructions":[{"op":"EXIT"}]}} {}`)
	response := httptest.NewRecorder()
	routes.ServeHTTP(response, httptest.NewRequest(http.MethodPost, "/dispatch", body))
	if response.Code != http.StatusBadRequest {
		t.Fatalf("dispatch with trailing JSON: got %d, want 400", response.Code)
	}

	server := httptest.NewServer(routes)
	defer server.Close()
	client := api.NewCPUClient(server.URL)
	for _, pcb := range []api.PCB{
		{PID: 1, PC: 2, Instructions: []api.Instruction{{Op: api.OpExit}}},
		{PID: 1, Instructions: []api.Instruction{{Op: api.OpNoOp}}},
		{PID: 1, Instructions: []api.Instruction{{Op: "UNKNOWN"}, {Op: api.OpExit}}},
		{PID: 1, Instructions: []api.Instruction{{Op: api.OpIO}, {Op: api.OpExit}}},
		{PID: 1, Instructions: []api.Instruction{{Op: api.OpRead}, {Op: api.OpExit}}},
		{PID: 1, Instructions: []api.Instruction{{Op: api.OpWrite, Args: []uint32{0}}, {Op: api.OpExit}}},
		{PID: 1, Instructions: []api.Instruction{{Op: api.OpCopy, Args: []uint32{4}}, {Op: api.OpExit}}},
		{PID: 0, Instructions: []api.Instruction{{Op: api.OpExit}}},
	} {
		if err := client.Dispatch(t.Context(), api.DispatchRequest{DispatchID: 1, PCB: pcb}); err == nil {
			t.Errorf("accepted invalid PCB: %+v", pcb)
		}
	}
}

func TestTLBReplacement(t *testing.T) {
	for _, test := range []struct {
		policy       string
		evictedPage  uint32
		retainedPage uint32
	}{
		{policy: "FIFO", evictedPage: 0, retainedPage: 1},
		{policy: "LRU", evictedPage: 1, retainedPage: 0},
	} {
		t.Run(test.policy, func(t *testing.T) {
			cpu := CPU{cfg: Config{TLBEntries: 2, TLBReplacement: test.policy}}
			cpu.cacheFrame(0, 10)
			cpu.cacheFrame(1, 11)
			// Page 0 is now both the oldest insertion and the most recent access.
			if frame, hit := cpu.cachedFrame(0); !hit || frame != 10 {
				t.Fatal("expected page 0 in frame 10")
			}
			cpu.cacheFrame(2, 12)
			if _, hit := cpu.cachedFrame(test.evictedPage); hit {
				t.Fatalf("page %d should have been evicted", test.evictedPage)
			}
			if _, hit := cpu.cachedFrame(test.retainedPage); !hit {
				t.Fatalf("page %d should still be cached", test.retainedPage)
			}
			if frame, hit := cpu.cachedFrame(2); !hit || frame != 12 {
				t.Fatal("expected new page 2 in frame 12")
			}
		})
	}
}

func TestTLBDisabled(t *testing.T) {
	cpu := CPU{cfg: Config{TLBEntries: 0}}
	cpu.cacheFrame(0, 10)
	if _, hit := cpu.cachedFrame(0); hit {
		t.Fatal("disabled TLB cached a translation")
	}
}

func TestTLBHitAndProcessSwitch(t *testing.T) {
	ctx := t.Context()
	memory, err := memoria.New(ctx, memoria.Config{
		MemorySizeBytes: 16, PageSizeBytes: 8, EntriesPerTable: 1,
		FramesPerProcess: 1, SwapPath: t.TempDir(),
	})
	if err != nil {
		t.Fatal(err)
	}
	var firstLevel, secondLevel atomic.Int32
	routes := memory.Routes()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/second-level":
			firstLevel.Add(1)
		case "/frame":
			secondLevel.Add(1)
		}
		routes.ServeHTTP(w, r)
	}))
	defer server.Close()
	client := api.NewMemoriaClient(server.URL)
	cpu, finished := newTestCPU(t, Config{MemoriaURL: server.URL, TLBEntries: 1, TLBReplacement: "FIFO"})

	// Both processes read page 0 twice. Only the first read per PID should walk the tables.
	for _, pid := range []api.PID{1, 2} {
		root, err := client.Allocate(ctx, pid, 8)
		if err != nil {
			t.Fatal(err)
		}
		pcb := api.PCB{PID: pid, Size: 8, PageTable: root, Instructions: []api.Instruction{
			{Op: api.OpRead, Args: []uint32{0}},
			{Op: api.OpRead, Args: []uint32{4}},
			{Op: api.OpExit},
		}}
		if err := cpu.Dispatch(ctx, api.DispatchRequest{DispatchID: uint64(pid), PCB: pcb}); err != nil {
			t.Fatal(err)
		}
		pcb.PC = 3
		checkResult(t, finished, api.DispatchResult{DispatchID: uint64(pid), PCB: pcb, Reason: api.StopExit})
	}
	if firstLevel.Load() != 2 || secondLevel.Load() != 2 {
		t.Fatalf("expected two walks, got %d first-level and %d second-level lookups", firstLevel.Load(), secondLevel.Load())
	}
}

func TestMemoryInstructions(t *testing.T) {
	ctx := t.Context()
	memory, err := memoria.New(ctx, memoria.Config{
		MemorySizeBytes: 128, PageSizeBytes: 64, EntriesPerTable: 4,
		FramesPerProcess: 1, SwapPath: t.TempDir(),
	})
	if err != nil {
		t.Fatal(err)
	}
	memoryServer := httptest.NewServer(memory.Routes())
	defer memoryServer.Close()
	memoryClient := api.NewMemoriaClient(memoryServer.URL)
	rootTableID, err := memoryClient.Allocate(ctx, 1, 328)
	if err != nil {
		t.Fatal(err)
	}
	cpuClient, finished := newTestCPU(t, Config{MemoriaURL: memoryServer.URL, TLBEntries: 2, TLBReplacement: "FIFO"})
	pcb := api.PCB{PID: 1, Size: 328, PageTable: rootTableID, Instructions: []api.Instruction{
		{Op: api.OpWrite, Args: []uint32{8, 0xfedcba98}},
		{Op: api.OpCopy, Args: []uint32{324, 8}},
		{Op: api.OpRead, Args: []uint32{324}},
		// Page 5 now occupies page 0's frame. A stale hit would copy from offset 8 of page 5.
		{Op: api.OpCopy, Args: []uint32{320, 8}},
		{Op: api.OpExit},
	}}
	if err := cpuClient.Dispatch(ctx, api.DispatchRequest{DispatchID: 1, PCB: pcb}); err != nil {
		t.Fatal(err)
	}
	pcb.PC = 5
	checkResult(t, finished, api.DispatchResult{DispatchID: 1, PCB: pcb, Reason: api.StopExit})

	// Address 324 is page 5 (table 1, entry 1), byte offset 4.
	secondLevelID, err := memoryClient.SecondLevel(ctx, 1, rootTableID, 1)
	if err != nil {
		t.Fatal(err)
	}
	frameIndex, err := memoryClient.Frame(ctx, 1, secondLevelID, 1)
	if err != nil {
		t.Fatal(err)
	}
	if got, err := memoryClient.Read(ctx, 1, frameIndex*64+4); err != nil || got != 0xfedcba98 {
		t.Fatalf("destination: %#x %v", got, err)
	}
	if got, err := memoryClient.Read(ctx, 1, frameIndex*64); err != nil || got != 0xfedcba98 {
		t.Fatalf("copy after frame reuse: %#x %v", got, err)
	}

	// A word may not cross a page boundary, the process end, or wrap around.
	pcb.PC = 2
	for i, address := range []uint32{61, 325, ^uint32(0)} {
		pcb.Instructions[2].Args[0] = address
		dispatchID := uint64(i + 2)
		if err := cpuClient.Dispatch(ctx, api.DispatchRequest{DispatchID: dispatchID, PCB: pcb}); err != nil {
			t.Fatal(err)
		}
		checkResult(t, finished, api.DispatchResult{DispatchID: dispatchID, PCB: pcb, Reason: api.StopError})
	}
}
