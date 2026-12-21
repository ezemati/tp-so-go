package memoria

import (
	"encoding/binary"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/ezemati/tp-so-go/internal/api"
)

func newTestMemoria(t *testing.T, swapDir string, frameCount int) *api.MemoriaClient {
	t.Helper()
	memory, err := New(t.Context(), Config{
		MemorySizeBytes: frameCount * 8, PageSizeBytes: 8, EntriesPerTable: 2,
		FramesPerProcess: 1, SwapPath: swapDir,
	})
	if err != nil {
		t.Fatal(err)
	}
	server := httptest.NewServer(memory.Routes())
	t.Cleanup(server.Close)
	return api.NewMemoriaClient(server.URL)
}

func TestRejectsTrailingJSONBeforeAllocation(t *testing.T) {
	swapDir := t.TempDir()
	memory, err := New(t.Context(), Config{
		MemorySizeBytes: 8, PageSizeBytes: 8, EntriesPerTable: 1,
		FramesPerProcess: 1, SwapPath: swapDir,
	})
	if err != nil {
		t.Fatal(err)
	}
	body := strings.NewReader(`{"pid":1,"size":8} {}`)
	req := httptest.NewRequest(http.MethodPost, "/allocate", body)
	response := httptest.NewRecorder()
	memory.Routes().ServeHTTP(response, req)
	if response.Code != http.StatusBadRequest {
		t.Fatalf("expected 400, got %d", response.Code)
	}
	if files, err := os.ReadDir(swapDir); err != nil || len(files) != 0 {
		t.Fatalf("unexpected swap after malformed request: %v %v", files, err)
	}
}

func TestDemandPagingAndFrameLimit(t *testing.T) {
	ctx := t.Context()
	swapDir := t.TempDir()
	client := newTestMemoria(t, swapDir, 2)
	if _, err := client.Allocate(ctx, 1, 33); err == nil {
		t.Fatal("accepted oversized process")
	}
	rootTableID, err := client.Allocate(ctx, 1, 21)
	if err != nil {
		t.Fatal(err)
	}
	lastTableID, err := client.SecondLevel(ctx, 1, rootTableID, 1)
	if err != nil {
		t.Fatal(err)
	}
	swapPath := filepath.Join(swapDir, "1.swap")
	// Seed the partial last page before its first access.
	swapData, err := os.ReadFile(swapPath)
	if err != nil || len(swapData) != 21 {
		t.Fatalf("swap size: %d, err: %v", len(swapData), err)
	}
	binary.LittleEndian.PutUint32(swapData[16:], 42)
	if err := os.WriteFile(swapPath, swapData, 0600); err != nil {
		t.Fatal(err)
	}
	frameIndex, err := client.Frame(ctx, 1, lastTableID, 0)
	if err != nil {
		t.Fatal(err)
	}
	physicalAddress := frameIndex * 8
	if got, err := client.Read(ctx, 1, physicalAddress); err != nil || got != 42 {
		t.Fatalf("page in: %d %v", got, err)
	}
	if _, err := client.Read(ctx, 1, physicalAddress+2); err == nil {
		t.Fatal("read past process end")
	}
	if _, err := client.Frame(ctx, 1, lastTableID, 1); err == nil {
		t.Fatal("nonexistent page")
	}

	// A free frame exists, but PID 1 already has its full allowance.
	firstTableID, err := client.SecondLevel(ctx, 1, rootTableID, 0)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := client.Frame(ctx, 1, firstTableID, 0); err == nil {
		t.Fatal("exceeded frame limit")
	}
	if got, err := client.Read(ctx, 1, physicalAddress); err != nil || got != 42 {
		t.Fatalf("lost resident word: %d %v", got, err)
	}
}

func TestIsolationAndFrameReuse(t *testing.T) {
	ctx := t.Context()
	swapDir := t.TempDir()
	// PID 2 also has stale swap from a previous run.
	if err := os.WriteFile(filepath.Join(swapDir, "2.swap"), []byte("old data"), 0600); err != nil {
		t.Fatal(err)
	}
	client := newTestMemoria(t, swapDir, 1)
	allocate := func(pid api.PID) uint32 {
		t.Helper()
		rootTableID, err := client.Allocate(ctx, pid, 8)
		if err != nil {
			t.Fatal(err)
		}
		secondLevelID, err := client.SecondLevel(ctx, pid, rootTableID, 0)
		if err != nil {
			t.Fatal(err)
		}
		return secondLevelID
	}
	pid1Table, pid2Table := allocate(1), allocate(2)
	if _, err := client.Frame(ctx, 2, pid1Table, 0); err == nil {
		t.Fatal("accepted another process's second-level table")
	}
	frameIndex, err := client.Frame(ctx, 1, pid1Table, 0)
	if err != nil {
		t.Fatal(err)
	}
	physicalAddress := frameIndex * 8
	if err := client.Write(ctx, 1, physicalAddress, 71); err != nil {
		t.Fatal(err)
	}
	if _, err := client.Read(ctx, 2, physicalAddress); err == nil {
		t.Fatal("foreign read")
	}
	if err := client.Write(ctx, 2, physicalAddress, 0); err == nil {
		t.Fatal("foreign write")
	}

	// PID 2 must reuse the only frame without seeing either source of stale data.
	if err := client.Release(ctx, 1); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(filepath.Join(swapDir, "1.swap")); !os.IsNotExist(err) {
		t.Fatalf("swap removal: %v", err)
	}
	if _, err := client.Frame(ctx, 1, pid1Table, 0); err == nil {
		t.Fatal("released table still accessible")
	}
	reusedFrame, err := client.Frame(ctx, 2, pid2Table, 0)
	if err != nil || reusedFrame != frameIndex {
		t.Fatalf("frame reuse: %d %v", reusedFrame, err)
	}
	if got, err := client.Read(ctx, 2, physicalAddress); err != nil || got != 0 {
		t.Fatalf("stale word: %d %v", got, err)
	}
}
