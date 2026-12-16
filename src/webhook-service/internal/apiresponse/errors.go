// Package apiresponse defines the JSON error contract for the webhook API.
package apiresponse

import (
	"bytes"
	"encoding/json"
	"net/http"
)

// Error writes a safe error message without exposing internal database or network details.
func Error(w http.ResponseWriter, message string, status int) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(struct {
		Error string `json:"error"`
	}{Error: message})
}

// Routes preserves ServeMux routing and Allow headers while returning JSON for unmatched API routes.
func Routes(mux *http.ServeMux) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		h, pattern := mux.Handler(r)
		if pattern != "" {
			mux.ServeHTTP(w, r)
			return
		}
		capture := &routeResponse{header: make(http.Header)}
		h.ServeHTTP(capture, r)
		for key, values := range capture.header {
			w.Header()[key] = values
		}
		if capture.status == http.StatusNotFound || capture.status == http.StatusMethodNotAllowed {
			Error(w, http.StatusText(capture.status), capture.status)
			return
		}
		if capture.status == 0 {
			capture.status = http.StatusOK
		}
		w.WriteHeader(capture.status)
		_, _ = w.Write(capture.body.Bytes())
	})
}

type routeResponse struct {
	header http.Header
	status int
	body   bytes.Buffer
}

func (r *routeResponse) Header() http.Header { return r.header }
func (r *routeResponse) WriteHeader(status int) {
	if r.status == 0 {
		r.status = status
	}
}
func (r *routeResponse) Write(p []byte) (int, error) {
	if r.status == 0 {
		r.status = http.StatusOK
	}
	return r.body.Write(p)
}
