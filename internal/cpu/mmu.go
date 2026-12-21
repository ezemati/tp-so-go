package cpu

import (
	"context"
	"fmt"
	"log"
	"slices"
	"strings"

	"github.com/ezemati/tp-so-go/internal/api"
)

type tlbEntry struct {
	page, frame uint32
}

func (c *CPU) cachedFrame(page uint32) (uint32, bool) {
	for i, entry := range c.tlb {
		if entry.page != page {
			continue
		}
		// FIFO keeps insertion order. LRU moves the last access to the back.
		if strings.EqualFold(c.cfg.TLBReplacement, "LRU") {
			c.tlb = slices.Delete(c.tlb, i, i+1)
			c.tlb = append(c.tlb, entry)
		}
		return entry.frame, true
	}
	return 0, false
}

func (c *CPU) cacheFrame(page, frame uint32) {
	if c.cfg.TLBEntries <= 0 {
		return
	}
	// Memoria may have reused a cached frame for this page.
	c.tlb = slices.DeleteFunc(c.tlb, func(entry tlbEntry) bool {
		return entry.frame == frame
	})
	if len(c.tlb) == c.cfg.TLBEntries {
		c.tlb = slices.Delete(c.tlb, 0, 1)
	}
	c.tlb = append(c.tlb, tlbEntry{page: page, frame: frame})
}

func (c *CPU) loadPaging(ctx context.Context) error {
	params, err := c.memoria.Parameters(ctx)
	if err != nil {
		return err
	}
	if params.PageSize < 4 || params.EntriesPerTable == 0 {
		return fmt.Errorf("invalid paging parameters: %+v", params)
	}
	c.paging = params
	return nil
}

func (c *CPU) translate(ctx context.Context, logicalAddress uint32) (uint32, error) {
	if c.paging.PageSize == 0 {
		if err := c.loadPaging(ctx); err != nil {
			return 0, err
		}
	}
	pageNumber, pageOffset := logicalAddress/c.paging.PageSize, logicalAddress%c.paging.PageSize
	if uint64(logicalAddress)+4 > uint64(c.Current.PCB.Size) || pageOffset > c.paging.PageSize-4 {
		return 0, fmt.Errorf("invalid word at logical address %d", logicalAddress)
	}
	frameIndex, err := c.resolveFrame(ctx, pageNumber)
	if err != nil {
		return 0, err
	}
	return frameIndex*c.paging.PageSize + pageOffset, nil
}

func (c *CPU) resolveFrame(ctx context.Context, pageNumber uint32) (uint32, error) {
	if frameIndex, hit := c.cachedFrame(pageNumber); hit {
		log.Printf("PID %d: TLB HIT page %d -> frame %d", c.Current.PCB.PID, pageNumber, frameIndex)
		return frameIndex, nil
	}
	log.Printf("PID %d: TLB MISS page %d", c.Current.PCB.PID, pageNumber)
	frameIndex, err := c.walkPageTables(ctx, pageNumber)
	if err != nil {
		return 0, err
	}
	c.cacheFrame(pageNumber, frameIndex)
	return frameIndex, nil
}

func (c *CPU) walkPageTables(ctx context.Context, pageNumber uint32) (uint32, error) {
	rootEntry := pageNumber / c.paging.EntriesPerTable
	secondLevelID, err := c.memoria.SecondLevel(ctx, c.Current.PCB.PID, c.Current.PCB.PageTable, rootEntry)
	if err != nil {
		return 0, err
	}
	secondLevelEntry := pageNumber % c.paging.EntriesPerTable
	return c.memoria.Frame(ctx, c.Current.PCB.PID, secondLevelID, secondLevelEntry)
}

func (c *CPU) readWord(ctx context.Context, logicalAddress uint32) (uint32, error) {
	physicalAddress, err := c.translate(ctx, logicalAddress)
	if err != nil {
		return 0, err
	}
	return c.memoria.Read(ctx, c.Current.PCB.PID, physicalAddress)
}

func (c *CPU) writeWord(ctx context.Context, logicalAddress, value uint32) error {
	physicalAddress, err := c.translate(ctx, logicalAddress)
	if err != nil {
		return err
	}
	return c.memoria.Write(ctx, c.Current.PCB.PID, physicalAddress, value)
}

func (c *CPU) access(ctx context.Context, instruction api.Instruction) error {
	address := instruction.Args[0]
	var value uint32
	var err error
	switch instruction.Op {
	case api.OpRead:
		value, err = c.readWord(ctx, address)
	case api.OpWrite:
		value = instruction.Args[1]
		err = c.writeWord(ctx, address, value)
	case api.OpCopy:
		value, err = c.readWord(ctx, instruction.Args[1])
		if err != nil {
			return err
		}
		err = c.writeWord(ctx, address, value)
	}
	if err == nil {
		log.Printf("PID %d: %s %d = %d", c.Current.PCB.PID, instruction.Op, address, value)
	}
	return err
}
