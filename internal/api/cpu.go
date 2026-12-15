package api

import (
	"context"
	"strings"
)

type CPUClient struct {
	baseURL string
}

func NewCPUClient(baseURL string) *CPUClient {
	return &CPUClient{baseURL: strings.TrimRight(baseURL, "/")}
}

func (c *CPUClient) Dispatch(ctx context.Context, req DispatchRequest) error {
	_, err := sendJSON(ctx, c.baseURL+"/dispatch", req)
	return err
}

func (c *CPUClient) Interrupt(ctx context.Context, req InterruptRequest) error {
	_, err := sendJSON(ctx, c.baseURL+"/interrupt", req)
	return err
}
