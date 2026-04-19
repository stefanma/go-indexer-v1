package api

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"net/http"
	"strconv"
	"strings"

	"go-indexer-v1/internal/fetcher"
	"go-indexer-v1/internal/store"
)

type Server struct {
	store   store.IndexStore
	indexer *fetcher.Indexer
}

func NewServer(indexStore store.IndexStore, idx *fetcher.Indexer) *Server {
	return &Server{
		store:   indexStore,
		indexer: idx,
	}
}

func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("/health", s.health)
	mux.HandleFunc("/v1/blocks/", s.getBlock)
	mux.HandleFunc("/v1/tx/", s.getTx)
	mux.HandleFunc("/v1/events", s.queryEvents)
	mux.HandleFunc("/v1/index/range", s.scanRange)
	return mux
}

func (s *Server) health(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, map[string]any{"ok": true})
}

func (s *Server) getBlock(w http.ResponseWriter, r *http.Request) {
	numberText := strings.TrimPrefix(r.URL.Path, "/v1/blocks/")
	number, err := strconv.ParseUint(numberText, 10, 64)
	if err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]any{"error": "invalid block number"})
		return
	}

	block, ok, err := s.store.GetBlock(r.Context(), number)
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]any{"error": err.Error()})
		return
	}
	if !ok {
		writeJSON(w, http.StatusNotFound, map[string]any{"error": "block not found"})
		return
	}
	writeJSON(w, http.StatusOK, block)
}

func (s *Server) getTx(w http.ResponseWriter, r *http.Request) {
	hash := strings.TrimPrefix(r.URL.Path, "/v1/tx/")
	if hash == "" {
		writeJSON(w, http.StatusBadRequest, map[string]any{"error": "missing tx hash"})
		return
	}
	tx, ok, err := s.store.GetTransaction(r.Context(), hash)
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]any{"error": err.Error()})
		return
	}
	if !ok {
		writeJSON(w, http.StatusNotFound, map[string]any{"error": "transaction not found"})
		return
	}
	writeJSON(w, http.StatusOK, tx)
}

func (s *Server) queryEvents(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	address := q.Get("address")
	if address == "" {
		writeJSON(w, http.StatusBadRequest, map[string]any{"error": "address is required"})
		return
	}

	filter := store.EventFilter{
		Address: address,
		Topic0:  q.Get("topic0"),
		From:    parseUint64Default(q.Get("from"), 0),
		To:      parseUint64Default(q.Get("to"), 0),
		Limit:   int(parseUint64Default(q.Get("limit"), 100)),
	}

	events, err := s.store.QueryEvents(r.Context(), filter)
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]any{"error": err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"items": events, "count": len(events)})
}

type scanRequest struct {
	Start uint64 `json:"start"`
	End   uint64 `json:"end"`
}

func (s *Server) scanRange(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		writeJSON(w, http.StatusMethodNotAllowed, map[string]any{"error": "method not allowed"})
		return
	}

	var req scanRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]any{"error": "invalid request body"})
		return
	}
	if req.End < req.Start {
		writeJSON(w, http.StatusBadRequest, map[string]any{"error": "end must be >= start"})
		return
	}

	payload, _ := json.Marshal(req)
	payloadHash := sha256Hex(payload)
	key := r.Header.Get("Idempotency-Key")

	responsePayload, _ := json.Marshal(map[string]any{
		"accepted": true,
		"start":    req.Start,
		"end":      req.End,
	})
	if key != "" {
		hit, cached, err := s.store.CheckAndStoreIdempotency(r.Context(), key, payloadHash, responsePayload)
		if err != nil {
			if errors.Is(err, context.Canceled) {
				writeJSON(w, http.StatusRequestTimeout, map[string]any{"error": err.Error()})
				return
			}
			writeJSON(w, http.StatusConflict, map[string]any{"error": err.Error()})
			return
		}
		if hit {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write(cached)
			return
		}
	}

	if err := s.indexer.ScanRange(r.Context(), req.Start, req.End); err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]any{"error": err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"accepted": true, "start": req.Start, "end": req.End})
}

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v)
}

func parseUint64Default(raw string, fallback uint64) uint64 {
	if raw == "" {
		return fallback
	}
	v, err := strconv.ParseUint(raw, 10, 64)
	if err != nil {
		return fallback
	}
	return v
}

func sha256Hex(data []byte) string {
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:])
}
