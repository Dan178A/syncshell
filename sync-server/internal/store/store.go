//! Almacenamiento del servidor de sincronización.
//!
//! La interfaz `Store` abstrae el almacenamiento. `Memory` sirve para desarrollo y pruebas; `File`
//! añade persistencia opcional en un archivo JSONL. Ambos comparten la misma colección ordenada por
//! cursor, de modo que `pull?since=N` es estable y nunca repite eventos ya vistos.

package store

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync"
)

// Event es un cambio sincronizado. El cursor lo asigna el servidor.
type Event struct {
	IdempotencyKey string          `json:"idempotency_key"`
	Entity         string          `json:"entity"`
	Operation      string          `json:"operation"`
	Payload        json.RawMessage `json:"payload"`
	CreatedAt      int64           `json:"created_at"`
	Cursor         int64           `json:"cursor,omitempty"`
}

// PushResult resume un lote aceptado.
type PushResult struct {
	Accepted   int     `json:"accepted"`
	Duplicates int     `json:"duplicates"`
	Cursor     int64   `json:"cursor"`
	New        []Event `json:"-"`
}

// Store es la abstracción de almacenamiento usada por la API HTTP.
type Store interface {
	Push(events []Event) (PushResult, error)
	Pull(since int64, limit int) ([]Event, int64, bool)
}

// ErrConflict marca una clave reutilizada con contenido distinto.
var ErrConflict = errors.New("conflicto de idempotencia")

// ErrInvalid marca un evento con datos inválidos.
var ErrInvalid = errors.New("evento inválido")

// ConflictError identifica la clave en conflicto.
type ConflictError struct {
	Key string
}

func (e *ConflictError) Error() string {
	return fmt.Sprintf("la clave %s ya existe con otro contenido", e.Key)
}

func (e *ConflictError) Is(target error) bool { return target == ErrConflict }

// ValidationError describe un evento inválido.
type ValidationError struct {
	Message string
}

func (e *ValidationError) Error() string { return e.Message }

func (e *ValidationError) Is(target error) bool { return target == ErrInvalid }

// Memory es un almacén en memoria seguro para uso concurrente.
type Memory struct {
	mu  sync.Mutex
	col *collection
}

// NewMemory crea un almacén vacío.
func NewMemory() *Memory {
	return &Memory{col: newCollection()}
}

func (m *Memory) Push(events []Event) (PushResult, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.col.push(events)
}

func (m *Memory) Pull(since int64, limit int) ([]Event, int64, bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.col.pull(since, limit)
}

type collection struct {
	events []Event
	byKey  map[string]int
	hashes map[string][32]byte
}

func newCollection() *collection {
	return &collection{byKey: map[string]int{}, hashes: map[string][32]byte{}}
}

func validate(event Event) error {
	if strings.TrimSpace(event.IdempotencyKey) == "" {
		return &ValidationError{Message: "idempotency_key no puede estar vacía"}
	}
	if len(event.IdempotencyKey) > 128 {
		return &ValidationError{Message: "idempotency_key supera 128 caracteres"}
	}
	if strings.TrimSpace(event.Entity) == "" {
		return &ValidationError{Message: "entity no puede estar vacía"}
	}
	if event.Operation != "upsert" && event.Operation != "delete" {
		return &ValidationError{Message: "operation debe ser upsert o delete"}
	}
	if len(event.Payload) == 0 || !json.Valid(event.Payload) {
		return &ValidationError{Message: "payload debe ser JSON válido"}
	}
	if event.CreatedAt < 0 {
		return &ValidationError{Message: "created_at no puede ser negativo"}
	}
	return nil
}

func hashPayload(payload []byte) [32]byte {
	return sha256.Sum256(payload)
}

func (c *collection) push(events []Event) (PushResult, error) {
	// Primera pasada: validar todo y detectar conflictos antes de aplicar nada.
	batch := make(map[string][32]byte, len(events))
	for _, event := range events {
		if err := validate(event); err != nil {
			return PushResult{}, err
		}
		hash := hashPayload(event.Payload)
		if previous, ok := batch[event.IdempotencyKey]; ok {
			if previous != hash {
				return PushResult{}, &ConflictError{Key: event.IdempotencyKey}
			}
			continue
		}
		if _, ok := c.byKey[event.IdempotencyKey]; ok && c.hashes[event.IdempotencyKey] != hash {
			return PushResult{}, &ConflictError{Key: event.IdempotencyKey}
		}
		batch[event.IdempotencyKey] = hash
	}

	result := PushResult{}
	for _, event := range events {
		if _, ok := c.byKey[event.IdempotencyKey]; ok {
			result.Duplicates++
			continue
		}
		event.Cursor = int64(len(c.events) + 1)
		c.events = append(c.events, event)
		c.byKey[event.IdempotencyKey] = len(c.events) - 1
		c.hashes[event.IdempotencyKey] = hashPayload(event.Payload)
		result.New = append(result.New, event)
		result.Accepted++
	}
	result.Cursor = int64(len(c.events))
	return result, nil
}

func (c *collection) pull(since int64, limit int) ([]Event, int64, bool) {
	if since < 0 {
		since = 0
	}
	if limit <= 0 {
		limit = 100
	}
	if limit > 1000 {
		limit = 1000
	}
	total := int64(len(c.events))
	if since > total {
		since = total
	}
	start := int(since)
	end := start + limit
	if end > len(c.events) {
		end = len(c.events)
	}
	out := make([]Event, end-start)
	copy(out, c.events[start:end])
	next := since
	if len(out) > 0 {
		next = out[len(out)-1].Cursor
	}
	return out, next, end < len(c.events)
}

func (c *collection) restore(event Event) error {
	if err := validate(event); err != nil {
		return err
	}
	expected := int64(len(c.events) + 1)
	if event.Cursor != expected {
		return fmt.Errorf("cursor no contiguo al restaurar: esperado %d, recibido %d", expected, event.Cursor)
	}
	c.events = append(c.events, event)
	c.byKey[event.IdempotencyKey] = len(c.events) - 1
	c.hashes[event.IdempotencyKey] = hashPayload(event.Payload)
	return nil
}

// Fingerprint devuelve el SHA-256 hexadecimal del payload (diagnóstico y pruebas).
func Fingerprint(payload []byte) string {
	sum := sha256.Sum256(payload)
	return hex.EncodeToString(sum[:])
}
