package api

import (
	"context"
	"errors"
	"fmt"
	"net"
	"strings"
)

type PagingParameters struct {
	PageSize        uint32 `json:"page_size"`
	EntriesPerTable uint32 `json:"entries_per_table"`
}

type Allocation struct {
	PID  PID    `json:"pid"`
	Size uint32 `json:"size"`
}

type TableLookup struct {
	PID   PID    `json:"pid"`
	Table uint32 `json:"table"`
	Entry uint32 `json:"entry"`
}

type MemoryAccess struct {
	PID     PID    `json:"pid"`
	Address uint32 `json:"address"`
	Value   uint32 `json:"value"`
}

type MemoriaClient struct {
	baseURL string
}

func (c *MemoriaClient) Parameters(ctx context.Context) (PagingParameters, error) {
	return postJSON[PagingParameters](ctx, c.baseURL+"/parameters", struct{}{})
}

var ErrAllocationUnconfirmed = errors.New("allocation outcome unknown")

func (c *MemoriaClient) Allocate(ctx context.Context, pid PID, size uint32) (uint32, error) {
	rootTableID, err := postJSON[uint32](ctx, c.baseURL+"/allocate", Allocation{pid, size})
	if err == nil {
		return rootTableID, nil
	}
	// A rejection or failed connection didn't create a process. A lost reply may have.
	var httpErr httpError
	var networkErr *net.OpError
	if errors.As(err, &httpErr) || (errors.As(err, &networkErr) && networkErr.Op == "dial") {
		return 0, err
	}
	return 0, fmt.Errorf("%w: %w", ErrAllocationUnconfirmed, err)
}

func (c *MemoriaClient) Suspend(ctx context.Context, pid PID) error {
	_, err := sendJSON(ctx, c.baseURL+"/suspend", pid)
	return err
}

func (c *MemoriaClient) Release(ctx context.Context, pid PID) error {
	_, err := sendJSON(ctx, c.baseURL+"/release", pid)
	return err
}

func (c *MemoriaClient) SecondLevel(ctx context.Context, pid PID, rootTableID, entry uint32) (uint32, error) {
	return postJSON[uint32](ctx, c.baseURL+"/second-level", TableLookup{pid, rootTableID, entry})
}

func (c *MemoriaClient) Frame(ctx context.Context, pid PID, secondLevelID, entry uint32) (uint32, error) {
	return postJSON[uint32](ctx, c.baseURL+"/frame", TableLookup{pid, secondLevelID, entry})
}

func (c *MemoriaClient) Read(ctx context.Context, pid PID, address uint32) (uint32, error) {
	return postJSON[uint32](ctx, c.baseURL+"/read", MemoryAccess{PID: pid, Address: address})
}

func (c *MemoriaClient) Write(ctx context.Context, pid PID, address, value uint32) error {
	_, err := sendJSON(ctx, c.baseURL+"/write", MemoryAccess{pid, address, value})
	return err
}

func NewMemoriaClient(baseURL string) *MemoriaClient {
	return &MemoriaClient{baseURL: strings.TrimRight(baseURL, "/")}
}
