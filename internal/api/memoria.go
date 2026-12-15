package api

import "strings"

// TODO: Add client methods for process lifecycle, paging parameters, and memory access.
type MemoriaClient struct {
	baseURL string
}

func NewMemoriaClient(baseURL string) *MemoriaClient {
	return &MemoriaClient{baseURL: strings.TrimRight(baseURL, "/")}
}
