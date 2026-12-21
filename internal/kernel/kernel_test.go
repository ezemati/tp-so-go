package kernel

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"reflect"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/ezemati/tp-so-go/internal/api"
	"github.com/ezemati/tp-so-go/internal/memoria"
)

func TestStalledMemoryLifecycle(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	var releaseAttempts atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// Consume the body so the server notices when the client cancels.
		var body json.RawMessage
		if !api.DecodeRequest(r, &body) {
			t.Error("invalid memory request")
			return
		}
		if r.URL.Path == "/release" && releaseAttempts.Add(1) == 2 {
			w.WriteHeader(http.StatusNoContent)
			return
		}
		select {
		case <-r.Context().Done():
		case <-ctx.Done():
		}
	}))
	t.Cleanup(server.Close)
	k := &Kernel{
		cfg:           Config{MultiprogrammingDegree: 1},
		memoria:       api.NewMemoriaClient(server.URL),
		memoryTimeout: 100 * time.Millisecond,
		events:        make(chan KernelEvent, 4),
	}
	go k.run(ctx)
	reply := make(chan submissionResult, 1)
	k.events <- programSubmitted{program: api.Submission{Size: 8}, reply: reply}
	if result := receive(t, ctx, reply); result.status != http.StatusBadGateway || releaseAttempts.Load() != 2 {
		t.Fatalf("expected allocation failure after a release retry, got %+v", result)
	}
}

func testMemoryRoutes(t *testing.T, swapDir string) http.Handler {
	t.Helper()
	memory, err := memoria.New(t.Context(), memoria.Config{
		MemorySizeBytes: 64, PageSizeBytes: 64, EntriesPerTable: 4,
		FramesPerProcess: 1, SwapPath: swapDir,
	})
	if err != nil {
		t.Fatal(err)
	}
	return memory.Routes()
}

func TestLostAllocationResponse(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	swapDir := t.TempDir()
	routes := testMemoryRoutes(t, swapDir)
	memoryServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/allocate" {
			allocationResponse := httptest.NewRecorder()
			routes.ServeHTTP(allocationResponse, r)
			if allocationResponse.Code != http.StatusOK {
				t.Errorf("allocation failed: %s", allocationResponse.Body)
			}
			panic(http.ErrAbortHandler) // Lose the response after committing the allocation.
		}
		routes.ServeHTTP(w, r)
	}))
	defer memoryServer.Close()
	k := New(ctx, Config{MemoriaURL: memoryServer.URL, MultiprogrammingDegree: 1})
	reply := make(chan submissionResult, 1)
	k.events <- programSubmitted{program: api.Submission{Size: 64}, reply: reply}
	if result := receive(t, ctx, reply); result.status != http.StatusBadGateway {
		t.Fatalf("unexpected result: %+v", result)
	}
	if files, err := os.ReadDir(swapDir); err != nil || len(files) != 0 {
		t.Fatalf("swap after failed admission: %v %v", files, err)
	}
}

func TestSubmitRejectsNullOperand(t *testing.T) {
	k := New(t.Context(), Config{MultiprogrammingDegree: 1})
	body := strings.NewReader(`{"size":64,"instructions":[{"op":"WRITE","args":[0,null]},{"op":"EXIT"}]}`)
	req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/submit", body)
	res := httptest.NewRecorder()
	k.Routes().ServeHTTP(res, req)
	if res.Code != http.StatusBadRequest {
		t.Fatalf("expected 400 for null operand, got %d: %s", res.Code, res.Body)
	}
}

func stubMemoria(t *testing.T, release func(api.PID)) string {
	t.Helper()
	mux := http.NewServeMux()
	mux.HandleFunc("POST /allocate", func(w http.ResponseWriter, r *http.Request) {
		var req api.Allocation
		if !api.DecodeRequest(r, &req) {
			t.Error("invalid allocation request")
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		json.NewEncoder(w).Encode(100 + req.PID)
	})
	mux.HandleFunc("POST /release", func(w http.ResponseWriter, r *http.Request) {
		var pid api.PID
		if !api.DecodeRequest(r, &pid) {
			t.Error("invalid release request")
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		if release != nil {
			release(pid)
		}
		w.WriteHeader(http.StatusNoContent)
	})
	server := httptest.NewServer(mux)
	t.Cleanup(server.Close)
	return server.URL
}

func TestDelayedRelease(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	cpuURL, dispatches := stubCPU(t, func(api.DispatchRequest) int {
		return http.StatusAccepted
	})

	releaseStarted, allowRelease := make(chan struct{}), make(chan struct{})
	memURL := stubMemoria(t, func(pid api.PID) {
		if pid == 1 {
			close(releaseStarted)
			select {
			case <-allowRelease:
			case <-ctx.Done():
			}
		}
	})
	k := New(ctx, Config{CPUURL: cpuURL, MemoriaURL: memURL, MultiprogrammingDegree: 2, MaxBlockedTimeMS: 1000})
	var replies [3]chan submissionResult
	for i := range replies {
		replies[i] = make(chan submissionResult, 1)
		k.events <- programSubmitted{program: api.Submission{Size: 64}, reply: replies[i]}
	}
	nextDispatch := func(pid api.PID) api.DispatchRequest {
		t.Helper()
		req := receive(t, ctx, dispatches)
		if req.PCB.PID != pid || req.PCB.PageTable != 100+uint32(pid) {
			t.Fatalf("expected PID %d with its allocated table, got %+v", pid, req.PCB)
		}
		return req
	}
	exit := func(req api.DispatchRequest) {
		k.events <- cpuFinished{DispatchID: req.DispatchID, PCB: req.PCB, Reason: api.StopExit}
	}

	exit(nextDispatch(1))
	receive(t, ctx, releaseStarted)

	// PID 2 can finish I/O while PID 1 still holds its slot. PID 3 must wait.
	secondDispatch := nextDispatch(2)
	k.events <- cpuFinished{DispatchID: secondDispatch.DispatchID, PCB: secondDispatch.PCB, Reason: api.StopIO, IODurationMS: 30}
	resumed := nextDispatch(2)
	if len(replies[0]) != 0 {
		t.Fatal("replied before release")
	}
	close(allowRelease)
	exit(resumed)
	exit(nextDispatch(3))
	for _, reply := range replies {
		if res := receive(t, ctx, reply); res.err != nil {
			t.Fatal(res.err)
		}
	}
}

func TestStaleTimeoutAfterReblocking(t *testing.T) {
	k := &Kernel{cfg: Config{MaxBlockedTimeMS: 1000}, ioRequests: make(chan ioRequest, 1)}
	ctx := t.Context()
	k.block(ctx, process{pcb: api.PCB{PID: 1}}, time.Second)
	first := k.blockedQueue[0]
	<-k.ioRequests
	k.onIOFinished(ctx, ioFinished{pid: 1})
	k.block(ctx, k.readyQueue[0], time.Second)
	k.readyQueue = nil
	k.onBlockedTimeout(ctx, first)
	k.onIOFinished(ctx, ioFinished{pid: 1})
	if first.suspension != notSuspended || len(k.readyQueue) != 1 {
		t.Fatal("stale timeout affected a completed or subsequent request")
	}
}

func TestTimeoutIncludesQueuedIO(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		k := &Kernel{cfg: Config{MaxBlockedTimeMS: 20}, events: make(chan KernelEvent, 4), ioRequests: make(chan ioRequest, 1)}
		start := time.Now()
		k.block(ctx, process{pcb: api.PCB{PID: 1}}, 100*time.Millisecond)
		time.Sleep(5 * time.Millisecond)
		k.block(ctx, process{pcb: api.PCB{PID: 2}}, 100*time.Millisecond)
		for i, want := range []time.Duration{20 * time.Millisecond, 25 * time.Millisecond} {
			event := receive(t, ctx, k.events).(blockedTimeout)
			if event.request != k.blockedQueue[i] || time.Since(start) != want {
				t.Fatalf("timeout at %v, want %v", time.Since(start), want)
			}
		}
		// PID 2 is suspended while waiting; PID 1 finishes I/O before its confirmation.
		k.occupiedSlots = 2
		first, second := k.blockedQueue[0], k.blockedQueue[1]
		first.suspension, second.suspension = suspending, suspending
		k.onMemorySuspended(second)
		if req := receive(t, ctx, k.ioRequests); req.pid != 1 || k.occupiedSlots != 1 {
			t.Fatalf("wrong head or slot count: %+v, %d", req, k.occupiedSlots)
		}
		k.onIOFinished(ctx, ioFinished{pid: 1})
		if req := receive(t, ctx, k.ioRequests); req.pid != 2 || k.occupiedSlots != 1 || len(k.readyQueue) != 0 {
			t.Fatal("pending suspension blocked the device or released its slot")
		}
		k.onIOFinished(ctx, ioFinished{pid: 2})
		k.onMemorySuspended(first)
		k.onMemorySuspended(first)
		if k.occupiedSlots != 0 || len(k.suspendedReady) != 2 || k.suspendedReady[0].pcb.PID != 2 || k.suspendedReady[1].pcb.PID != 1 {
			t.Fatalf("slots %d, suspended ready %+v", k.occupiedSlots, k.suspendedReady)
		}
	})
}

func TestSuspensionReadmission(t *testing.T) {
	for _, tc := range []struct {
		name    string
		ioFirst bool
	}{
		{"IO finishes during suspension retry", true},
		{"NEW runs while suspended process waits for IO", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
			defer cancel()
			cpuURL, dispatches := stubCPU(t, func(api.DispatchRequest) int { return http.StatusAccepted })
			memory := testMemoryRoutes(t, t.TempDir())
			events := make(chan KernelEvent, 8)
			var attempts atomic.Int32
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if tc.ioFirst && r.URL.Path == "/suspend" && attempts.Add(1) == 1 {
					events <- ioFinished{pid: 1}
					w.WriteHeader(http.StatusInternalServerError)
					return
				}
				memory.ServeHTTP(w, r)
			}))
			t.Cleanup(server.Close)
			// Drive device completion explicitly while the real Kernel loop runs.
			k := &Kernel{
				cfg: Config{MultiprogrammingDegree: 1, MaxBlockedTimeMS: 1},
				cpu: api.NewCPUClient(cpuURL), memoria: api.NewMemoriaClient(server.URL),
				memoryTimeout: time.Second, events: events, ioRequests: make(chan ioRequest, 1),
			}
			go k.run(ctx)
			for range 3 {
				k.events <- programSubmitted{program: api.Submission{Size: 8}, reply: make(chan submissionResult, 1)}
			}
			first := receive(t, ctx, dispatches)
			first.PCB.PC = 1
			k.events <- cpuFinished{DispatchID: first.DispatchID, PCB: first.PCB, Reason: api.StopIO}
			if !tc.ioFirst {
				second := receive(t, ctx, dispatches)
				if second.PCB.PID != 2 {
					t.Fatalf("expected NEW while PID 1 still blocked, got %+v", second)
				}
				k.events <- ioFinished{pid: first.PCB.PID}
				k.events <- cpuFinished{DispatchID: second.DispatchID, PCB: second.PCB, Reason: api.StopExit}
			}
			if got := receive(t, ctx, dispatches); !reflect.DeepEqual(got.PCB, first.PCB) {
				t.Fatalf("expected original PCB before NEW: got %+v, want %+v", got.PCB, first.PCB)
			}
			if tc.ioFirst && attempts.Load() != 2 {
				t.Fatal("resumed without retrying the failed suspension")
			}
		})
	}
}

func TestFIFOIO(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		k := &Kernel{
			cfg:        Config{MaxBlockedTimeMS: 100},
			ioRequests: make(chan ioRequest, 1), events: make(chan KernelEvent, 2),
		}
		go k.runIODevice(ctx)
		start := time.Now()
		k.block(ctx, process{pcb: api.PCB{PID: 1}}, 60*time.Millisecond)
		k.block(ctx, process{pcb: api.PCB{PID: 2}}, 10*time.Millisecond)

		k.onIOFinished(ctx, ioFinished{pid: 2})
		if len(k.readyQueue) != 0 {
			t.Fatal("a completion for the queued PID released the active request")
		}

		for i, want := range []time.Duration{60 * time.Millisecond, 70 * time.Millisecond} {
			event := receive(t, ctx, k.events).(ioFinished)
			pid := api.PID(i + 1)
			if event.pid != pid || time.Since(start) != want {
				t.Fatalf("got %+v at %v, want PID %d at %v", event, time.Since(start), pid, want)
			}
			k.onIOFinished(ctx, event)
		}
		k.onIOFinished(ctx, ioFinished{pid: 2})
		if len(k.readyQueue) != 2 || k.readyQueue[0].pcb.PID != 1 || k.readyQueue[1].pcb.PID != 2 {
			t.Fatalf("want READY [1, 2], got %+v", k.readyQueue)
		}
	})
}

func TestBurstEstimateAcrossPreemptions(t *testing.T) {
	k := &Kernel{cfg: Config{InitialEstimateMS: 1000, Alpha: .25, SchedulingAlgorithm: "SRT"}, ioRequests: make(chan ioRequest, 1)}
	k.onSubmit(programSubmitted{reply: make(chan submissionResult, 1)})
	k.exec = &k.newQueue[0]
	k.newQueue = nil
	for _, wantRemainingMS := range []float64{700, 400} {
		k.dispatchID++
		k.onCPUFinished(t.Context(), cpuFinished{DispatchID: k.dispatchID, PCB: k.exec.pcb, Reason: api.StopPreempted, ExecutedMS: 300})
		k.exec = &k.readyQueue[0]
		k.readyQueue = nil
		if k.exec.remainingMS() != wantRemainingMS || k.exec.estimateMS != 1000 {
			t.Fatalf("want %vms remaining with unchanged estimate, got %+v", wantRemainingMS, k.exec)
		}
	}
	k.dispatchID++
	k.onCPUFinished(t.Context(), cpuFinished{DispatchID: k.dispatchID, PCB: k.exec.pcb, Reason: api.StopIO, ExecutedMS: 200})
	blocked := k.blockedQueue[0].process
	if blocked.estimateMS != 950 || blocked.remainingMS() != 950 {
		t.Fatalf("expected 25%% of 800ms + 75%% of 1000ms with a fresh burst, got %+v", blocked)
	}
}

func TestSRTPreemptionAndResume(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	dispatches := make(chan api.DispatchRequest, 4)
	interrupts := make(chan api.InterruptRequest, 2)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/interrupt" {
			var req api.InterruptRequest
			json.NewDecoder(r.Body).Decode(&req)
			interrupts <- req
		} else {
			var req api.DispatchRequest
			json.NewDecoder(r.Body).Decode(&req)
			dispatches <- req
		}
		w.WriteHeader(http.StatusAccepted)
	}))
	t.Cleanup(server.Close)
	k := New(ctx, Config{
		CPUURL: server.URL, MemoriaURL: stubMemoria(t, nil), MultiprogrammingDegree: 2,
		SchedulingAlgorithm: "SRT", InitialEstimateMS: 1000, Alpha: .5, MaxBlockedTimeMS: 1000,
	})
	firstReply, secondReply := make(chan submissionResult, 1), make(chan submissionResult, 1)
	k.events <- programSubmitted{reply: firstReply}
	k.events <- programSubmitted{reply: secondReply}
	firstRun := receive(t, ctx, dispatches)
	if got := receive(t, ctx, interrupts); got.DispatchID != firstRun.DispatchID {
		t.Fatalf("wrong interrupt: %+v", got)
	}
	firstRun.PCB.PC++
	k.events <- cpuFinished{DispatchID: firstRun.DispatchID, PCB: firstRun.PCB, Reason: api.StopPreempted, ExecutedMS: 100}
	resumed := receive(t, ctx, dispatches)
	if resumed.PCB.PID != firstRun.PCB.PID || resumed.PCB.PC != 1 || resumed.DispatchID == firstRun.DispatchID {
		t.Fatalf("shortest process not resumed: %+v", resumed)
	}
	k.events <- cpuFinished{DispatchID: firstRun.DispatchID, PCB: firstRun.PCB, Reason: api.StopError}
	resumed.PCB.PC++
	k.events <- cpuFinished{DispatchID: resumed.DispatchID, PCB: resumed.PCB, Reason: api.StopIO, IODurationMS: 5, ExecutedMS: 100}
	secondRun := receive(t, ctx, dispatches)
	if got := receive(t, ctx, interrupts); got.DispatchID != secondRun.DispatchID || secondRun.PCB.PID == firstRun.PCB.PID {
		t.Fatalf("wrong I/O return interrupt: %+v for %+v", got, secondRun)
	}
	secondRun.PCB.PC++
	k.events <- cpuFinished{DispatchID: secondRun.DispatchID, PCB: secondRun.PCB, Reason: api.StopPreempted, ExecutedMS: 200}
	for i, reply := range []chan submissionResult{firstReply, secondReply} {
		req := receive(t, ctx, dispatches)
		if req.PCB.PID != api.PID(i+1) || req.PCB.PC != uint32(2-i) || req.DispatchID <= secondRun.DispatchID || len(reply) != 0 {
			t.Fatalf("incorrect resume or premature reply: %+v", req)
		}
		k.events <- cpuFinished{DispatchID: req.DispatchID, PCB: req.PCB, Reason: api.StopExit}
		if result := receive(t, ctx, reply); result.err != nil {
			t.Fatal(result.err)
		}
	}
}

func TestSubmitWaitsForMatchingCompletion(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	cpuURL, dispatches := stubCPU(t, func(req api.DispatchRequest) int {
		if req.PCB.Size == 64 {
			// Hold the first acknowledgment so completion must reach Kernel first.
			<-ctx.Done()
		}
		return http.StatusAccepted
	})
	client := newTestKernelClient(t, ctx, cpuURL, t.TempDir())

	firstReply := submitAsync(ctx, client, 64)
	firstRun := receive(t, ctx, dispatches)
	secondReply := submitAsync(ctx, client, 128)
	postResult := func(dispatchID uint64, pcb api.PCB, reason api.StopReason) {
		t.Helper()
		if err := client.CPUFinished(ctx, api.DispatchResult{DispatchID: dispatchID, PCB: pcb, Reason: reason}); err != nil {
			t.Fatal(err)
		}
	}
	firstRun.PCB.PC++
	postResult(firstRun.DispatchID, firstRun.PCB, api.StopExit)
	if err := receive(t, ctx, firstReply); err != nil {
		t.Fatal(err)
	}
	secondRun := receive(t, ctx, dispatches)
	if firstRun.PCB.Size != 64 || secondRun.PCB.Size != 128 || firstRun.PCB.PID == secondRun.PCB.PID ||
		firstRun.DispatchID == 0 || secondRun.DispatchID == 0 || firstRun.DispatchID == secondRun.DispatchID {
		t.Fatalf("incorrect dispatches: %+v then %+v", firstRun, secondRun)
	}
	postResult(firstRun.DispatchID, firstRun.PCB, api.StopExit)
	postResult(firstRun.DispatchID, secondRun.PCB, api.StopExit)
	postResult(secondRun.DispatchID, firstRun.PCB, api.StopExit)
	postResult(secondRun.DispatchID, secondRun.PCB, api.StopError)
	if err := receive(t, ctx, secondReply); err == nil || !strings.Contains(err.Error(), "500 Internal Server Error") {
		t.Fatalf("second submission should report StopError, got %v", err)
	}
}

func TestDispatchFailureReleasesSlot(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	cpuURL, dispatches := stubCPU(t, func(req api.DispatchRequest) int {
		if req.PCB.Size == 64 {
			return http.StatusConflict
		}
		return http.StatusAccepted
	})
	swapDir := t.TempDir()
	client := newTestKernelClient(t, ctx, cpuURL, swapDir)

	firstReply := submitAsync(ctx, client, 64)
	if err := receive(t, ctx, firstReply); err == nil || !strings.Contains(err.Error(), "502 Bad Gateway") {
		t.Fatalf("first submission should report dispatch failure, got %v", err)
	}
	receive(t, ctx, dispatches) // Discard the rejected dispatch.
	if files, err := os.ReadDir(swapDir); err != nil || len(files) != 0 {
		t.Fatalf("swap after failed dispatch: %v %v", files, err)
	}
	secondReply := submitAsync(ctx, client, 128)
	req := receive(t, ctx, dispatches)
	req.PCB.PC++
	if err := client.CPUFinished(ctx, api.DispatchResult{DispatchID: req.DispatchID, PCB: req.PCB, Reason: api.StopExit}); err != nil {
		t.Fatal(err)
	}
	if err := receive(t, ctx, secondReply); err != nil {
		t.Fatal(err)
	}
}

func stubCPU(t *testing.T, status func(api.DispatchRequest) int) (string, <-chan api.DispatchRequest) {
	t.Helper()
	dispatches := make(chan api.DispatchRequest, 4)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req api.DispatchRequest
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			t.Error(err)
			http.Error(w, "invalid request", http.StatusBadRequest)
			return
		}
		dispatches <- req
		w.WriteHeader(status(req))
	}))
	t.Cleanup(server.Close)
	return server.URL, dispatches
}

func newTestKernelClient(t *testing.T, ctx context.Context, cpuURL, swapDir string) *api.KernelClient {
	t.Helper()
	memoryServer := httptest.NewServer(testMemoryRoutes(t, swapDir))
	t.Cleanup(memoryServer.Close)
	kernel := New(ctx, Config{CPUURL: cpuURL, MemoriaURL: memoryServer.URL, MultiprogrammingDegree: 1})
	server := httptest.NewServer(kernel.Routes())
	t.Cleanup(server.Close)
	return api.NewKernelClient(server.URL)
}

func submitAsync(ctx context.Context, client *api.KernelClient, size uint32) <-chan error {
	done := make(chan error, 1)
	go func() {
		done <- client.Submit(ctx, api.Submission{Size: size, Instructions: []api.Instruction{{Op: api.OpExit}}})
	}()
	return done
}

func receive[T any](t *testing.T, ctx context.Context, ch <-chan T) T {
	t.Helper()
	select {
	case value := <-ch:
		return value
	case <-ctx.Done():
		t.Fatalf("waiting for %T: %v", ch, ctx.Err())
		var zero T
		return zero
	}
}

func TestCPUFinished(t *testing.T) {
	k := &Kernel{events: make(chan KernelEvent, 1)}
	server := httptest.NewServer(k.Routes())
	defer server.Close()
	result := api.DispatchResult{DispatchID: 2, PCB: api.PCB{PID: 7, PC: 3}, Reason: api.StopExit}
	if err := api.NewKernelClient(server.URL).CPUFinished(t.Context(), result); err != nil {
		t.Fatal(err)
	}
	select {
	case got := <-k.events:
		if !reflect.DeepEqual(got, cpuFinished(result)) {
			t.Fatalf("unexpected event: %+v", got)
		}
	default:
		t.Fatal("missing completion event")
	}
}
