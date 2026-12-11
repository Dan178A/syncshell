//! API HTTP del servidor de sincronización.
//!
//! `POST /v1/sync/push` acepta lotes idempotentes; `GET /v1/sync/pull?since=N` devuelve los eventos
//! posteriores al cursor de forma estable. `GET /healthz` sirve para el indicador de red del panel.

package server

import (
	"encoding/json"
	"errors"
	"log"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/Dan178A/syncshell/sync-server/internal/store"
)

const (
	maxPushEvents = 1000
	maxBodyBytes  = 2 * 1024 * 1024
	defaultLimit  = 100
	maxLimit      = 1000
)

type handler struct {
	store  store.Store
	logger *log.Logger
}

// New construye el manejador HTTP con las rutas de sync y salud.
func New(s store.Store, logger *log.Logger) http.Handler {
	if logger == nil {
		logger = log.Default()
	}
	h := &handler{store: s, logger: logger}
	mux := http.NewServeMux()
	mux.HandleFunc("POST /v1/sync/push", h.push)
	mux.HandleFunc("GET /v1/sync/pull", h.pull)
	mux.HandleFunc("GET /healthz", h.health)
	return logRequests(logger, mux)
}

type pushRequest struct {
	ClientID string        `json:"client_id"`
	Events   []store.Event `json:"events"`
}

type pullResponse struct {
	Events  []store.Event `json:"events"`
	Cursor  int64         `json:"cursor"`
	HasMore bool          `json:"has_more"`
}

type errorEnvelope struct {
	Error errorDetail `json:"error"`
}

type errorDetail struct {
	Code    string `json:"code"`
	Message string `json:"message"`
}

func (h *handler) health(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
}

func (h *handler) push(w http.ResponseWriter, r *http.Request) {
	body := http.MaxBytesReader(w, r.Body, maxBodyBytes)
	defer body.Close()
	decoder := json.NewDecoder(body)
	var request pushRequest
	if err := decoder.Decode(&request); err != nil {
		writeError(w, http.StatusBadRequest, "invalid_json", "cuerpo JSON inválido: "+err.Error())
		return
	}
	if len(request.Events) == 0 {
		writeError(w, http.StatusBadRequest, "empty_batch", "el lote no contiene eventos")
		return
	}
	if len(request.Events) > maxPushEvents {
		writeError(w, http.StatusBadRequest, "batch_too_large", "el lote supera 1000 eventos")
		return
	}

	result, err := h.store.Push(request.Events)
	switch {
	case err == nil:
		writeJSON(w, http.StatusOK, result)
	case errors.Is(err, store.ErrConflict):
		var conflict *store.ConflictError
		key := ""
		if errors.As(err, &conflict) {
			key = conflict.Key
		}
		writeError(w, http.StatusConflict, "conflict", "idempotency_key reutilizada con otro contenido: "+key)
	case errors.Is(err, store.ErrInvalid):
		writeError(w, http.StatusBadRequest, "invalid_event", err.Error())
	default:
		h.logger.Printf("error interno en push: %v", err)
		writeError(w, http.StatusInternalServerError, "internal", "error interno del servidor")
	}
}

func (h *handler) pull(w http.ResponseWriter, r *http.Request) {
	query := r.URL.Query()
	since := int64(0)
	if raw := query.Get("since"); raw != "" {
		parsed, err := strconv.ParseInt(raw, 10, 64)
		if err != nil || parsed < 0 {
			writeError(w, http.StatusBadRequest, "invalid_since", "since debe ser un entero no negativo")
			return
		}
		since = parsed
	}
	limit := defaultLimit
	if raw := query.Get("limit"); raw != "" {
		parsed, err := strconv.Atoi(raw)
		if err != nil || parsed <= 0 {
			writeError(w, http.StatusBadRequest, "invalid_limit", "limit debe ser un entero positivo")
			return
		}
		if parsed > maxLimit {
			parsed = maxLimit
		}
		limit = parsed
	}

	events, cursor, hasMore := h.store.Pull(since, limit)
	if events == nil {
		events = []store.Event{}
	}
	writeJSON(w, http.StatusOK, pullResponse{Events: events, Cursor: cursor, HasMore: hasMore})
}

func writeJSON(w http.ResponseWriter, status int, payload any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(status)
	encoder := json.NewEncoder(w)
	_ = encoder.Encode(payload)
}

func writeError(w http.ResponseWriter, status int, code, message string) {
	writeJSON(w, status, errorEnvelope{Error: errorDetail{Code: code, Message: message}})
}

type statusRecorder struct {
	http.ResponseWriter
	status int
}

func (r *statusRecorder) WriteHeader(status int) {
	r.status = status
	r.ResponseWriter.WriteHeader(status)
}

func logRequests(logger *log.Logger, next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		started := time.Now()
		recorder := &statusRecorder{ResponseWriter: w, status: http.StatusOK}
		next.ServeHTTP(recorder, r)
		path := strings.SplitN(r.URL.RequestURI(), "?", 2)[0]
		logger.Printf("%s %s -> %d (%s)", r.Method, path, recorder.status, time.Since(started).Round(time.Millisecond))
	})
}
