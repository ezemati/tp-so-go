package kernel

import (
	"net/http/httptest"
	"reflect"
	"testing"

	"github.com/ezemati/tp-so-go/internal/api"
)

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
