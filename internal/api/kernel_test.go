package api

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestKernelClientSubmit(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost || r.URL.Path != "/submit" {
			t.Errorf("unexpected request: %s %s", r.Method, r.URL.Path)
		}
		body, err := io.ReadAll(r.Body)
		const want = `{"size":64,"instructions":[{"op":"NO_OP"},{"op":"WRITE","args":[0,42]},{"op":"EXIT"}]}`
		if err != nil || string(body) != want {
			t.Errorf("unexpected submission: %s, error: %v", body, err)
		}
		w.WriteHeader(http.StatusNoContent)
	}))
	defer server.Close()

	kernel := NewKernelClient(server.URL)
	program := Submission{Size: 64, Instructions: []Instruction{
		{Op: OpNoOp},
		{Op: OpWrite, Args: []uint32{0, 42}},
		{Op: OpExit},
	}}
	if err := kernel.Submit(t.Context(), program); err != nil {
		t.Fatal(err)
	}
}

func TestKernelClientSubmitCanceled(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	err := NewKernelClient("http://localhost").Submit(ctx, Submission{})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("got %v, want context.Canceled", err)
	}
}
