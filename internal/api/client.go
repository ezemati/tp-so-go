package api

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"strings"
)

type httpError struct {
	error
	status int
}

func IsRetryable(err error) bool {
	var httpErr httpError
	if errors.As(err, &httpErr) {
		switch httpErr.status {
		case 408, 429, 500, 502, 503, 504:
			return true
		}
		return false
	}
	var networkErr *net.OpError
	return errors.As(err, &networkErr) || errors.Is(err, context.DeadlineExceeded) ||
		errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF)
}

func postJSON[T any](ctx context.Context, url string, request any) (T, error) {
	var response T
	body, err := sendJSON(ctx, url, request)
	if err != nil {
		return response, err
	}
	if err := json.Unmarshal(body, &response); err != nil {
		return response, fmt.Errorf("decode response from %s: %w", url, err)
	}
	return response, nil
}

func sendJSON(ctx context.Context, url string, request any) ([]byte, error) {
	data, err := json.Marshal(request)
	if err != nil {
		return nil, fmt.Errorf("encode request: %w", err)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewReader(data))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", "application/json")

	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 1024))
		message := resp.Status
		if detail := strings.TrimSpace(string(body)); detail != "" {
			message += ": " + detail
		}
		return nil, httpError{fmt.Errorf("POST %s: %s", url, message), resp.StatusCode}
	}
	return io.ReadAll(resp.Body)
}
