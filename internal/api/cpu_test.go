package api

import (
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"reflect"
	"testing"
)

func TestCPUClientDispatch(t *testing.T) {
	pcb := PCB{PID: 7, Size: 64, Instructions: []Instruction{{Op: OpExit}}, PageTable: 3}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost || r.URL.Path != "/dispatch" || r.Header.Get("Content-Type") != "application/json" {
			t.Errorf("unexpected request: %s %s %s", r.Method, r.URL.Path, r.Header.Get("Content-Type"))
		}
		var got PCB
		if err := json.NewDecoder(r.Body).Decode(&got); err != nil || !reflect.DeepEqual(got, pcb) {
			t.Errorf("unexpected PCB: %+v, error: %v", got, err)
		}
		io.WriteString(w, `{"pcb":{"pid":7,"size":64,"instructions":[{"op":"EXIT"}],"pc":1,"page_table":3},"reason":"EXIT"}`)
	}))
	defer server.Close()

	cpu := NewCPUClient(server.URL + "/")
	result, err := cpu.Dispatch(t.Context(), pcb)
	if err != nil {
		t.Fatal(err)
	}
	want := pcb
	want.PC = 1
	if !reflect.DeepEqual(result.PCB, want) || result.Reason != StopExit {
		t.Fatalf("unexpected result: %+v", result)
	}
}

func TestCPUClientDispatchErrors(t *testing.T) {
	for _, tc := range []struct {
		name   string
		status int
		body   string
	}{
		{"server error", 500, "{}"},
		{"malformed JSON", 200, "oops"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.WriteHeader(tc.status)
				io.WriteString(w, tc.body)
			}))
			defer server.Close()
			if _, err := NewCPUClient(server.URL).Dispatch(t.Context(), PCB{}); err == nil {
				t.Fatal("expected dispatch to fail")
			}
		})
	}
}
