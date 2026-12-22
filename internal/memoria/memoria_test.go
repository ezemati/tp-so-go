package memoria

import (
	"encoding/binary"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"testing/synctest"
	"time"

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
	if err := client.Write(ctx, 1, physicalAddress, 99); err != nil {
		t.Fatal(err)
	}
	if got, err := client.Frame(ctx, 1, firstTableID, 0); err != nil || got != frameIndex {
		t.Fatalf("replacement frame: %d %v", got, err)
	}
	if got, err := client.Read(ctx, 1, physicalAddress); err != nil || got != 0 {
		t.Fatalf("new page: %d %v", got, err)
	}
	if info, err := os.Stat(swapPath); err != nil || info.Size() != 21 {
		t.Fatalf("partial page extended swap: %v %v", info, err)
	}
	if got, err := client.Frame(ctx, 1, lastTableID, 0); err != nil || got != frameIndex {
		t.Fatalf("reload frame: %d %v", got, err)
	}
	if got, err := client.Read(ctx, 1, physicalAddress); err != nil || got != 99 {
		t.Fatalf("dirty reload: %d %v", got, err)
	}
}

// These tests use one process with a single second-level table.
func allocateTestPages(t *testing.T, memory *Memoria, size uint32) uint32 {
	t.Helper()
	root, err := memory.allocate(api.Allocation{PID: 1, Size: size})
	if err != nil {
		t.Fatal(err)
	}
	table, err := memory.secondLevel(api.TableLookup{PID: 1, Table: root, Entry: 0})
	if err != nil {
		t.Fatal(err)
	}
	return table
}

// post calls the handler directly, so it works with synctest's fake clock.
func post(t *testing.T, m *Memoria, path string, body any) {
	t.Helper()
	data, _ := json.Marshal(body)
	response := httptest.NewRecorder()
	m.Routes().ServeHTTP(response, httptest.NewRequest(http.MethodPost, path, strings.NewReader(string(data))))
	if response.Code >= 300 {
		t.Errorf("%s: %d %s", path, response.Code, response.Body)
	}
}

func TestSwapDelayPerTransfer(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		m, err := New(t.Context(), Config{
			MemorySizeBytes: 8, PageSizeBytes: 8, EntriesPerTable: 2,
			FramesPerProcess: 1, SwapPath: t.TempDir(), SwapDelayMS: 10,
		})
		if err != nil {
			t.Fatal(err)
		}
		table := allocateTestPages(t, m, 16)
		lookup := func(entry uint32, want time.Duration) {
			t.Helper()
			start := time.Now()
			post(t, m, "/frame", api.TableLookup{PID: 1, Table: table, Entry: entry})
			if got := time.Since(start); got != want {
				t.Fatalf("page %d: swap delay %v, want %v", entry, got, want)
			}
		}
		lookup(0, 10*time.Millisecond)
		lookup(0, 0)
		lookup(1, 10*time.Millisecond) // clean victim
		if err := m.write(api.MemoryAccess{PID: 1, Value: 42}); err != nil {
			t.Fatal(err)
		}
		lookup(0, 20*time.Millisecond) // dirty write and page-in
	})
}

func TestSwapDelayBlocksOnlyOtherSwaps(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		m, err := New(t.Context(), Config{
			MemorySizeBytes: 24, PageSizeBytes: 8, EntriesPerTable: 3,
			FramesPerProcess: 3, SwapPath: t.TempDir(), SwapDelayMS: 10,
		})
		if err != nil {
			t.Fatal(err)
		}
		table := allocateTestPages(t, m, 24)
		post(t, m, "/frame", api.TableLookup{PID: 1, Table: table, Entry: 0})

		start := time.Now()
		go post(t, m, "/frame", api.TableLookup{PID: 1, Table: table, Entry: 1})
		synctest.Wait() // page 1 is now in its swap delay
		post(t, m, "/read", api.MemoryAccess{PID: 1, Address: 0})
		if got := time.Since(start); got != 0 {
			t.Fatalf("resident read waited %v for another request's swap", got)
		}
		post(t, m, "/frame", api.TableLookup{PID: 1, Table: table, Entry: 2})
		if got := time.Since(start); got != 20*time.Millisecond {
			t.Fatalf("two page faults took %v, want 20ms in sequence", got)
		}
	})
}

func TestSuspendSavesDirtyPagesBeforeFreeingFrames(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		m, err := New(t.Context(), Config{
			MemorySizeBytes: 24, PageSizeBytes: 8, EntriesPerTable: 4,
			FramesPerProcess: 3, SwapPath: t.TempDir(), SwapDelayMS: 10,
		})
		if err != nil {
			t.Fatal(err)
		}
		table := allocateTestPages(t, m, 28)
		load := func(page uint32) uint32 {
			t.Helper()
			index, err := m.lookupFrame(api.TableLookup{PID: 1, Table: table, Entry: page})
			if err != nil {
				t.Fatal(err)
			}
			return index * 8
		}
		load(0)
		for _, page := range []uint32{1, 3} {
			if err := m.write(api.MemoryAccess{PID: 1, Address: load(page), Value: page + 40}); err != nil {
				t.Fatal(err)
			}
		}
		proc := m.processes[1]
		proc.clockHand = 2
		path := proc.swap
		proc.swap = t.TempDir()
		if err := m.suspend(1); err == nil {
			t.Fatal("suspended with an unwritable swap path")
		}
		if len(proc.residentFrames) != 3 || len(proc.tables[0]) != 3 || proc.clockHand != 2 {
			t.Fatal("failed suspension changed resident state")
		}
		proc.swap = path
		start := time.Now()
		post(t, m, "/suspend", 1)
		if elapsed := time.Since(start); elapsed != 20*time.Millisecond {
			t.Fatalf("two dirty pages took %v", elapsed)
		}
		if len(proc.residentFrames) != 0 || len(proc.tables[0]) != 0 || proc.clockHand != 0 {
			t.Fatal("resident state survived suspension")
		}
		clear(m.ram)
		for _, page := range []uint32{3, 1} {
			if got, err := m.read(api.MemoryAccess{PID: 1, Address: load(page)}); err != nil || got != page+40 {
				t.Fatalf("page %d: got %d, %v", page, got, err)
			}
		}
	})
}

func TestLocalReplacement(t *testing.T) {
	for _, test := range []struct {
		policy       string
		firstVictim  uint32
		secondVictim uint32
	}{
		{policy: "CLOCK", firstVictim: 0, secondVictim: 2},
		{policy: "CLOCK-M", firstVictim: 1, secondVictim: 0},
	} {
		t.Run(test.policy, func(t *testing.T) {
			memory, err := New(t.Context(), Config{
				MemorySizeBytes: 24, PageSizeBytes: 8, EntriesPerTable: 5,
				FramesPerProcess: 3, ReplacementAlgorithm: test.policy, SwapPath: t.TempDir(),
			})
			if err != nil {
				t.Fatal(err)
			}
			table := allocateTestPages(t, memory, 40)
			checkFrame := func(page, want uint32) {
				t.Helper()
				got, err := memory.lookupFrame(api.TableLookup{PID: 1, Table: table, Entry: page})
				if err != nil || got != want {
					t.Fatalf("page %d: frame %d, want %d: %v", page, got, want, err)
				}
			}
			checkFrame(0, 0)
			checkFrame(1, 1)
			checkFrame(2, 2)
			// Dirty page 0. CLOCK takes it first; CLOCK-M prefers clean page 1.
			if err := memory.write(api.MemoryAccess{PID: 1, Address: 0, Value: 42}); err != nil {
				t.Fatal(err)
			}
			checkFrame(3, test.firstVictim)
			// A TLB hit references the next candidate without a table walk.
			nextFrame := test.firstVictim + 1
			if _, err := memory.read(api.MemoryAccess{PID: 1, Address: nextFrame * 8}); err != nil {
				t.Fatal(err)
			}
			checkFrame(4, test.secondVictim)
		})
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
