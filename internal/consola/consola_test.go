package consola

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"sync/atomic"
	"testing"

	"github.com/ezemati/tp-so-go/internal/api"
)

func TestRunSubmitsExpandedProgram(t *testing.T) {
	path := writeProgram(t, "// example\r\n\r\n no_op\t2\r\nNO_OP 0\r\nWRITE 0 4294967295\r\nEXIT")
	var submitted atomic.Bool
	kernel := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		submitted.Store(true)
		var got api.Submission
		want := api.Submission{Size: 128, Instructions: []api.Instruction{
			{Op: api.OpNoOp}, {Op: api.OpNoOp}, {Op: api.OpWrite, Args: []uint32{0, 4294967295}}, {Op: api.OpExit},
		}}
		if err := json.NewDecoder(r.Body).Decode(&got); err != nil || !reflect.DeepEqual(got, want) {
			t.Errorf("submission = %+v (%v), want %+v", got, err, want)
		}
		w.WriteHeader(http.StatusNoContent)
	}))
	defer kernel.Close()

	if err := Run(t.Context(), Config{KernelURL: kernel.URL}, []string{path, "128"}); err != nil {
		t.Fatal(err)
	}
	if !submitted.Load() {
		t.Fatal("program was not submitted")
	}
}

func TestRunRejectsInvalidInput(t *testing.T) {
	kernel := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// Accept any request so a submission that slips past validation fails the test.
		w.WriteHeader(http.StatusNoContent)
	}))
	defer kernel.Close()

	for _, tc := range []struct {
		name, source, size string
	}{
		{"bad size", "EXIT", "-1"},
		{"missing repeat count", "NO_OP\nEXIT", "64"},
		{"out of range operand", "READ 4294967296\nEXIT", "64"},
		{"oversized expansion", "NO_OP 1048577\nEXIT", "64"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			path := writeProgram(t, tc.source)
			if err := Run(t.Context(), Config{KernelURL: kernel.URL}, []string{path, tc.size}); err == nil {
				t.Fatal("expected an input error")
			}
		})
	}
}

func writeProgram(t *testing.T, source string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "program")
	if err := os.WriteFile(path, []byte(source), 0600); err != nil {
		t.Fatal(err)
	}
	return path
}
