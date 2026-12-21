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
	pid   api.PID
	page  int
	used  bool
	dirty bool
}

type process struct {
	rootTableID    uint32
	size           int
	swap           string
	tables         []map[uint32]uint32 // second-level entry -> resident frame
	residentFrames []int               // frame indices in allocation order
	clockHand      int                 // position of the next candidate in residentFrames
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

func (s *State) suspend(pid api.PID) error {
	proc := s.processes[pid]
	if proc == nil {
		return fmt.Errorf("unknown PID %d", pid)
	}
	if err := s.saveDirtyPages(proc); err != nil {
		return err
	}
	s.freeResidentFrames(proc)
	log.Printf("PID %d: suspended, frames freed", pid)
	return nil
}

// Keep the page tables themselves so the same PCB can fault pages back in.
func (s *State) freeResidentFrames(proc *process) {
	for _, index := range proc.residentFrames {
		s.frames[index] = frame{}
	}
	for _, table := range proc.tables {
		clear(table)
	}
	proc.residentFrames = nil
	proc.clockHand = 0
}

func (s *State) saveDirtyPages(proc *process) error {
	file, err := os.OpenFile(proc.swap, os.O_WRONLY, 0)
	if err != nil {
		return err
	}
	for _, index := range proc.residentFrames {
		f := s.frames[index]
		if !f.dirty {
			continue
		}
		err = s.writePageToSwap(file, proc.size, f.page, s.frameBytes(index))
		if err != nil {
			break
		}
	}
	return errors.Join(err, file.Close())
}

func (s *State) release(pid api.PID) error {
	proc := s.processes[pid]
	if proc == nil { // A lost response can cause a retry.
		return nil
	}
	if err := os.Remove(proc.swap); err != nil && !os.IsNotExist(err) {
		return err
	}
	for _, frameIndex := range proc.residentFrames {
		s.frames[frameIndex] = frame{}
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
		s.frames[frameIndex].used = true
		return frameIndex, nil
	}
	pageNumber := tableIndex*s.cfg.EntriesPerTable + int(req.Entry)
	if pageNumber > (proc.size-1)/s.cfg.PageSizeBytes {
		return 0, fmt.Errorf("page outside process")
	}
	return s.handlePageFault(req.PID, proc, pageNumber)
}

func (s *State) handlePageFault(pid api.PID, proc *process, pageNumber int) (uint32, error) {
	frameIndex, err := s.selectFrame(proc)
	if err != nil {
		return 0, err
	}
	if err := s.loadPageIntoFrame(proc, pageNumber, frameIndex); err != nil {
		return 0, err
	}
	// Change both mappings only after the swap transfers succeed.
	s.mapPageToFrame(pid, proc, pageNumber, frameIndex)
	return uint32(frameIndex), nil
}

func (s *State) selectFrame(proc *process) (int, error) {
	// At the per-process limit, replace a local page even if RAM has free frames.
	if len(proc.residentFrames) == s.cfg.FramesPerProcess {
		return s.selectVictim(proc), nil
	}
	index := slices.Index(s.frames, frame{})
	if index < 0 {
		return 0, fmt.Errorf("no free frames")
	}
	return index, nil
}

func (s *State) frameBytes(index int) []byte {
	start := index * s.cfg.PageSizeBytes
	return s.ram[start : start+s.cfg.PageSizeBytes]
}

func (s *State) loadPageIntoFrame(proc *process, pageNumber, frameIndex int) error {
	swapFile, err := os.OpenFile(proc.swap, os.O_RDWR, 0)
	if err != nil {
		return err
	}
	defer swapFile.Close()
	frameBytes := s.frameBytes(frameIndex)
	previous := s.frames[frameIndex]
	if previous.dirty {
		if err := s.writePageToSwap(swapFile, proc.size, previous.page, frameBytes); err != nil {
			return err
		}
	}
	// Keep the resident page intact if the incoming read fails.
	incoming, err := s.readPageFromSwap(swapFile, proc.size, pageNumber)
	if err != nil {
		return err
	}
	copy(frameBytes, incoming)
	return nil
}

func (s *State) mapPageToFrame(pid api.PID, proc *process, pageNumber, frameIndex int) {
	entries := s.cfg.EntriesPerTable
	previous := s.frames[frameIndex]
	replacingPage := previous.pid != 0
	if replacingPage {
		oldTable := proc.tables[previous.page/entries]
		delete(oldTable, uint32(previous.page%entries))
		log.Printf("PID %d: evicted page %d (dirty=%t)", pid, previous.page, previous.dirty)
	} else {
		proc.residentFrames = append(proc.residentFrames, frameIndex)
	}
	newTable := proc.tables[pageNumber/entries]
	newTable[uint32(pageNumber%entries)] = uint32(frameIndex)
	s.frames[frameIndex] = frame{pid: pid, page: pageNumber, used: true}
	log.Printf("PID %d: page %d -> frame %d", pid, pageNumber, frameIndex)
}

func (s *State) writePageToSwap(file *os.File, processSize, pageNumber int, data []byte) error {
	offset := pageNumber * s.cfg.PageSizeBytes
	validBytes := min(s.cfg.PageSizeBytes, processSize-offset)
	time.Sleep(time.Duration(s.cfg.SwapDelayMS) * time.Millisecond)
	_, err := file.WriteAt(data[:validBytes], int64(offset))
	return err
}

func (s *State) readPageFromSwap(file *os.File, processSize, pageNumber int) ([]byte, error) {
	offset := pageNumber * s.cfg.PageSizeBytes
	validBytes := min(s.cfg.PageSizeBytes, processSize-offset)
	data := make([]byte, s.cfg.PageSizeBytes)
	time.Sleep(time.Duration(s.cfg.SwapDelayMS) * time.Millisecond)
	_, err := file.ReadAt(data[:validBytes], int64(offset))
	return data, err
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
	s.frames[frameIndex].used = true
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
	s.frames[int(req.Address)/s.cfg.PageSizeBytes].dirty = true
	return nil
}
