package cpu

import (
	"context"
	"fmt"
	"log"

	"github.com/ezemati/tp-so-go/internal/api"
)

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
	pcb := &c.Current.PCB
	pageSize, entriesPerTable := c.paging.PageSize, c.paging.EntriesPerTable
	pageNumber, pageOffset := logicalAddress/pageSize, logicalAddress%pageSize
	if uint64(logicalAddress)+4 > uint64(pcb.Size) || pageOffset > pageSize-4 {
		return 0, fmt.Errorf("invalid word at logical address %d", logicalAddress)
	}
	secondLevelID, err := c.memoria.SecondLevel(ctx, pcb.PID, pcb.PageTable, pageNumber/entriesPerTable)
	if err != nil {
		return 0, err
	}
	frameIndex, err := c.memoria.Frame(ctx, pcb.PID, secondLevelID, pageNumber%entriesPerTable)
	if err != nil {
		return 0, err
	}
	return frameIndex*pageSize + pageOffset, nil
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
