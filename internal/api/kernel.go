package api

import (
	"context"
	"strings"
)

type KernelClient struct {
	baseURL string
}

func NewKernelClient(baseURL string) *KernelClient {
	return &KernelClient{baseURL: strings.TrimRight(baseURL, "/")}
}

func (c *KernelClient) Submit(ctx context.Context, program Submission) error {
	_, err := sendJSON(ctx, c.baseURL+"/submit", program)
	return err
}

func (c *KernelClient) CPUFinished(ctx context.Context, result DispatchResult) error {
	_, err := sendJSON(ctx, c.baseURL+"/cpu-finished", result)
	return err
}
