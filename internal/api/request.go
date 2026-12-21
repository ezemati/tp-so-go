package api

import (
	"encoding/json"
	"io"
	"net/http"
)

// DecodeRequest accepts exactly one JSON value, followed only by whitespace.
func DecodeRequest[T any](r *http.Request, target *T) bool {
	decoder := json.NewDecoder(r.Body)
	return decoder.Decode(target) == nil && decoder.Decode(new(json.RawMessage)) == io.EOF
}
