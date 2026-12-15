package kernel

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/ezemati/tp-so-go/internal/api"
)

func TestSubmitRejectsNullOperand(t *testing.T) {
	k := New(t.Context(), Config{MultiprogrammingDegree: 1})
	body := strings.NewReader(`{"size":64,"instructions":[{"op":"WRITE","args":[0,null]},{"op":"EXIT"}]}`)
	req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/submit", body)
	res := httptest.NewRecorder()
	k.handler().ServeHTTP(res, req)
	if res.Code != http.StatusBadRequest {
		t.Fatalf("expected 400 for null operand, got %d: %s", res.Code, res.Body)
	}
}

func TestAdmissionAndDispatchFIFO(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	cpuURL, dispatches := stubCPU(t, func(api.DispatchRequest) int {
		return http.StatusAccepted
	})

	// Drive the scheduler synchronously so all arrivals precede the first completion.
	k := &Kernel{
		cfg: Config{MultiprogrammingDegree: 2}, cpu: api.NewCPUClient(cpuURL),
		events: make(chan KernelEvent, 4),
	}
	sizes := []uint32{64, 128, 256, 512}
	for _, size := range sizes {
		k.onSubmit(programSubmitted{
			program: api.Submission{Size: size, Instructions: []api.Instruction{{Op: api.OpExit}}},
			reply:   make(chan submissionResult, 1),
		})
		k.schedule(ctx)
	}
	for i, size := range sizes {
		// Before the last dispatch there should always be one more process in READY.
		wantReady := min(1, len(sizes)-i-1)
		wantNew := len(sizes) - i - 1 - wantReady
		if k.exec == nil || len(k.readyQueue) != wantReady || len(k.newQueue) != wantNew {
			t.Fatalf("before dispatch %d: EXEC=%v, READY=%d, NEW=%d; want one EXEC, %d READY, %d NEW",
				i+1, k.exec != nil, len(k.readyQueue), len(k.newQueue), wantReady, wantNew)
		}
		req := receive(t, ctx, dispatches)
		if req.PCB.Size != size {
			t.Fatalf("dispatch %d: got size %d, want %d", i+1, req.PCB.Size, size)
		}
		req.PCB.PC++
		k.onCPUFinished(api.DispatchResult{DispatchID: req.DispatchID, PCB: req.PCB, Reason: api.StopExit})
		k.schedule(ctx)
	}
	if k.exec != nil || len(k.readyQueue) != 0 || len(k.newQueue) != 0 {
		t.Fatal("scheduler not empty after final EXIT")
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
	client := newTestKernelClient(t, ctx, cpuURL)

	first := submitAsync(ctx, client, 64)
	firstRun := receive(t, ctx, dispatches)
	second := submitAsync(ctx, client, 128)
	postResult := func(id uint64, pcb api.PCB, reason api.StopReason) {
		t.Helper()
		if err := client.CPUFinished(ctx, api.DispatchResult{DispatchID: id, PCB: pcb, Reason: reason}); err != nil {
			t.Fatal(err)
		}
	}
	firstRun.PCB.PC++
	postResult(firstRun.DispatchID, firstRun.PCB, api.StopExit)
	if err := receive(t, ctx, first); err != nil {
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
	if err := receive(t, ctx, second); err == nil || !strings.Contains(err.Error(), "500 Internal Server Error") {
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
	client := newTestKernelClient(t, ctx, cpuURL)

	first := submitAsync(ctx, client, 64)
	if err := receive(t, ctx, first); err == nil || !strings.Contains(err.Error(), "502 Bad Gateway") {
		t.Fatalf("first submission should report dispatch failure, got %v", err)
	}
	receive(t, ctx, dispatches) // Discard the rejected dispatch.
	second := submitAsync(ctx, client, 128)
	req := receive(t, ctx, dispatches)
	req.PCB.PC++
	if err := client.CPUFinished(ctx, api.DispatchResult{DispatchID: req.DispatchID, PCB: req.PCB, Reason: api.StopExit}); err != nil {
		t.Fatal(err)
	}
	if err := receive(t, ctx, second); err != nil {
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

func newTestKernelClient(t *testing.T, ctx context.Context, cpuURL string) *api.KernelClient {
	t.Helper()
	server := httptest.NewServer(New(ctx, Config{CPUURL: cpuURL, MultiprogrammingDegree: 1}).handler())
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
	server := httptest.NewServer(k.handler())
	defer server.Close()
	result := api.DispatchResult{DispatchID: 2, PCB: api.PCB{PID: 7, PC: 3}, Reason: api.StopExit}
	if err := api.NewKernelClient(server.URL).CPUFinished(t.Context(), result); err != nil {
		t.Fatal(err)
	}
	select {
	case got := <-k.events:
		if !reflect.DeepEqual(got, CpuFinished{Result: result}) {
			t.Fatalf("unexpected event: %+v", got)
		}
	default:
		t.Fatal("missing completion event")
	}
}
