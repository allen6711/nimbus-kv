// Package server exposes Nimbus over HTTP and (in production) gRPC.
//
// The HTTP API is intentionally minimal — it's what the CLI and the
// benchmark harness use. Real clients should prefer gRPC because it gives
// us streaming for batch ops and proper status codes for retryable vs
// non-retryable failures.
package server

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"time"

	"github.com/elanhuang/nimbus-kv/internal/cluster"
	"github.com/elanhuang/nimbus-kv/internal/storage"
)

type Server struct {
	engine     *storage.Engine
	membership *cluster.Membership
	httpSrv    *http.Server
}

func New(engine *storage.Engine, membership *cluster.Membership) *Server {
	return &Server{engine: engine, membership: membership}
}

func (s *Server) Start(addr string) error {
	mux := http.NewServeMux()
	mux.HandleFunc("/kv/", s.handleKV)
	mux.HandleFunc("/healthz", s.handleHealth)
	mux.HandleFunc("/cluster/nodes", s.handleNodes)

	s.httpSrv = &http.Server{
		Addr:         addr,
		Handler:      mux,
		ReadTimeout:  10 * time.Second,
		WriteTimeout: 10 * time.Second,
	}
	return s.httpSrv.ListenAndServe()
}

func (s *Server) Stop(ctx context.Context) error {
	if s.httpSrv != nil {
		return s.httpSrv.Shutdown(ctx)
	}
	return nil
}

// handleKV routes by HTTP method. Path is /kv/<key>.
//
// Coordinator behavior: every node can accept a request. If the key's owner
// is a different node, we'd proxy in production; for v1 we return a
// redirect with the owner's address so the client retries directly.
func (s *Server) handleKV(w http.ResponseWriter, r *http.Request) {
	key := r.URL.Path[len("/kv/"):]
	if key == "" {
		http.Error(w, "missing key", http.StatusBadRequest)
		return
	}
	owner := s.membership.Ring().Owner([]byte(key))
	if owner != "" && owner != s.membership.Self() {
		// Tell the client where to go. A real coordinator would proxy.
		w.Header().Set("X-Nimbus-Owner", owner)
		http.Error(w, "not owner", http.StatusMisdirectedRequest)
		return
	}

	switch r.Method {
	case http.MethodGet:
		v, ok, err := s.engine.Get([]byte(key))
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		if !ok {
			http.NotFound(w, r)
			return
		}
		w.Write(v)

	case http.MethodPut, http.MethodPost:
		body, err := io.ReadAll(io.LimitReader(r.Body, 1<<20))
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		if err := s.engine.Put([]byte(key), body); err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		w.WriteHeader(http.StatusNoContent)

	case http.MethodDelete:
		if err := s.engine.Delete([]byte(key)); err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		w.WriteHeader(http.StatusNoContent)

	default:
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
	}
}

func (s *Server) handleHealth(w http.ResponseWriter, _ *http.Request) {
	w.WriteHeader(http.StatusOK)
	w.Write([]byte("ok"))
}

func (s *Server) handleNodes(w http.ResponseWriter, _ *http.Request) {
	nodes := s.membership.Snapshot()
	if err := json.NewEncoder(w).Encode(nodes); err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
	}
}

// ErrNotOwner is returned by helpers when the local node doesn't own a key.
var ErrNotOwner = errors.New("not owner of key")
