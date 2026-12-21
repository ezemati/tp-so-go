package memoria

import (
	"encoding/binary"
	"errors"
	"fmt"
	"log"
	"math"
	"os"
	"path/filepath"
	"slices"
	"time"

	"github.com/ezemati/tp-so-go/internal/api"
)

type State struct {
	cfg         Config
	ram         []byte
	frames      []frame
	processes   map[api.PID]*process
	lastTableID uint32
}

type frame struct {
	pid  api.PID
	page int
}

type process struct {
	rootTableID uint32
	size        int
	swap        string
	tables      []map[uint32]uint32 // second-level entry -> resident frame
	resident    int
}

func (s *State) allocate(req api.Allocation) (uint32, error) {
	processSize := int(req.Size)
	pageCount := (processSize + s.cfg.PageSizeBytes - 1) / s.cfg.PageSizeBytes
	tableCount := (pageCount + s.cfg.EntriesPerTable - 1) / s.cfg.EntriesPerTable
	if req.PID == 0 || s.processes[req.PID] != nil || processSize == 0 || tableCount > s.cfg.EntriesPerTable {
		return 0, fmt.Errorf("invalid allocation for PID %d, size %d", req.PID, processSize)
	}
	// Reserve consecutive IDs: the root followed by its second-level tables.
	if uint64(s.lastTableID)+1+uint64(tableCount) > math.MaxUint32 {
		return 0, fmt.Errorf("no page table IDs available")
	}
	swapPath := filepath.Join(s.cfg.SwapPath, fmt.Sprintf("%d.swap", req.PID))
	if err := createSwap(swapPath, processSize); err != nil {
		return 0, err
	}
	newProcess := &process{
		rootTableID: s.lastTableID + 1,
		size:        processSize,
		swap:        swapPath,
		tables:      make([]map[uint32]uint32, tableCount),
	}
	for i := range newProcess.tables {
		newProcess.tables[i] = make(map[uint32]uint32)
	}
	s.lastTableID = newProcess.rootTableID + uint32(tableCount)
	s.processes[req.PID] = newProcess
	log.Printf("PID %d: allocated %d pages", req.PID, pageCount)
	return newProcess.rootTableID, nil
}

// Replace any swap left by a previous run only after the new file is ready.
func createSwap(path string, size int) error {
	tempFile, err := os.CreateTemp(filepath.Dir(path), ".swap-*")
	if err != nil {
		return err
	}
	err = errors.Join(tempFile.Truncate(int64(size)), tempFile.Close())
	if err == nil {
		err = os.Rename(tempFile.Name(), path)
	}
	if err != nil {
		os.Remove(tempFile.Name())
	}
	return err
}

func (s *State) release(pid api.PID) error {
	proc := s.processes[pid]
	if proc == nil { // A lost response can cause a retry.
		return nil
	}
	if err := os.Remove(proc.swap); err != nil && !os.IsNotExist(err) {
		return err
	}
	for _, table := range proc.tables {
		for _, frameIndex := range table {
			s.frames[frameIndex] = frame{}
		}
	}
	delete(s.processes, pid)
	log.Printf("PID %d: released memory and swap", pid)
	return nil
}

func (s *State) secondLevel(req api.TableLookup) (uint32, error) {
	proc := s.processes[req.PID]
	if proc == nil || req.Table != proc.rootTableID || int(req.Entry) >= len(proc.tables) {
		return 0, fmt.Errorf("invalid first-level lookup")
	}
	return proc.rootTableID + 1 + req.Entry, nil
}

func (s *State) lookupFrame(req api.TableLookup) (uint32, error) {
	proc := s.processes[req.PID]
	if proc == nil {
		return 0, fmt.Errorf("unknown PID %d", req.PID)
	}
	tableIndex := int(req.Table) - int(proc.rootTableID) - 1
	if tableIndex < 0 || tableIndex >= len(proc.tables) || int(req.Entry) >= s.cfg.EntriesPerTable {
		return 0, fmt.Errorf("invalid second-level lookup")
	}
	table := proc.tables[tableIndex]
	if frameIndex, resident := table[req.Entry]; resident {
		return frameIndex, nil
	}
	pageNumber := tableIndex*s.cfg.EntriesPerTable + int(req.Entry)
	pageSize := s.cfg.PageSizeBytes
	if pageNumber > (proc.size-1)/pageSize {
		return 0, fmt.Errorf("page outside process")
	}
	if proc.resident >= s.cfg.FramesPerProcess {
		return 0, fmt.Errorf("process frame limit reached")
	}
	freeFrame := slices.Index(s.frames, frame{})
	if freeFrame < 0 {
		return 0, fmt.Errorf("no free frames")
	}
	time.Sleep(time.Duration(s.cfg.SwapDelayMS) * time.Millisecond)
	swapFile, err := os.Open(proc.swap)
	if err != nil {
		return 0, err
	}
	defer swapFile.Close()
	frameBytes := s.ram[freeFrame*pageSize : (freeFrame+1)*pageSize]
	clear(frameBytes)
	swapOffset := pageNumber * pageSize
	validBytes := min(pageSize, proc.size-swapOffset)
	if _, err := swapFile.ReadAt(frameBytes[:validBytes], int64(swapOffset)); err != nil {
		return 0, err
	}
	s.frames[freeFrame] = frame{pid: req.PID, page: pageNumber}
	table[req.Entry] = uint32(freeFrame)
	proc.resident++
	log.Printf("PID %d: page %d -> frame %d", req.PID, pageNumber, freeFrame)
	return uint32(freeFrame), nil
}

func (s *State) word(req api.MemoryAccess) ([]byte, error) {
	physicalAddress, pageSize := int(req.Address), s.cfg.PageSizeBytes
	frameIndex, pageOffset := physicalAddress/pageSize, physicalAddress%pageSize
	proc := s.processes[req.PID]
	if proc == nil || frameIndex >= len(s.frames) || s.frames[frameIndex].pid != req.PID {
		return nil, fmt.Errorf("invalid physical address %d for PID %d", physicalAddress, req.PID)
	}
	logicalAddress := s.frames[frameIndex].page*pageSize + pageOffset
	if pageOffset+4 > pageSize || logicalAddress+4 > proc.size {
		return nil, fmt.Errorf("word at address %d exceeds page or process bounds", physicalAddress)
	}
	return s.ram[physicalAddress : physicalAddress+4], nil
}

func (s *State) read(req api.MemoryAccess) (uint32, error) {
	word, err := s.word(req)
	if err != nil {
		return 0, err
	}
	return binary.LittleEndian.Uint32(word), nil
}

func (s *State) write(req api.MemoryAccess) error {
	word, err := s.word(req)
	if err != nil {
		return err
	}
	binary.LittleEndian.PutUint32(word, req.Value)
	return nil
}
