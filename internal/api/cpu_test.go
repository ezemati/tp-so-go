package api

import (
	"io"
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestCPUClient(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		want := map[string]string{
			"/dispatch":  `{"dispatch_id":9,"pcb":{"pid":7,"size":64,"instructions":[{"op":"EXIT"}],"pc":0,"page_table":3}}`,
			"/interrupt": `{"dispatch_id":9}`,
		}
		body, err := io.ReadAll(r.Body)
		if err != nil || r.Method != "POST" || string(body) != want[r.URL.Path] {
			t.Errorf("unexpected request: %s %s %s: %v", r.Method, r.URL.Path, body, err)
		}
		w.WriteHeader(http.StatusAccepted)
	}))
	defer server.Close()
	client := NewCPUClient(server.URL)
	pcb := PCB{PID: 7, Size: 64, Instructions: []Instruction{{Op: OpExit}}, PageTable: 3}
	if err := client.Dispatch(t.Context(), DispatchRequest{DispatchID: 9, PCB: pcb}); err != nil {
		t.Fatal(err)
	}
	if err := client.Interrupt(t.Context(), InterruptRequest{DispatchID: 9}); err != nil {
		t.Fatal(err)
	}
}
