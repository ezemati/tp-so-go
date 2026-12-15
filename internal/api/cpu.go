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

func (c *CPUClient) Dispatch(ctx context.Context, pcb PCB) (DispatchResult, error) {
	return postJSON[DispatchResult](ctx, c.baseURL+"/dispatch", pcb)
}
