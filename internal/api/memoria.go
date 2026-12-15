package api

import "strings"

type MemoriaClient struct {
	baseURL string
}

func NewMemoriaClient(baseURL string) *MemoriaClient {
	return &MemoriaClient{baseURL: strings.TrimRight(baseURL, "/")}
}
