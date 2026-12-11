package store

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"testing"
)

func event(key, value string) Event {
	payload, _ := json.Marshal(map[string]string{"record_id": key, "value": value})
	return Event{
		IdempotencyKey: key,
		Entity:         "note",
		Operation:      "upsert",
		Payload:        payload,
		CreatedAt:      1,
	}
}

func TestPushIsIdempotent(t *testing.T) {
	memory := NewMemory()
	batch := []Event{event("a", "1"), event("b", "2")}

	first, err := memory.Push(batch)
	if err != nil {
		t.Fatalf("primer push: %v", err)
	}
	if first.Accepted != 2 || first.Duplicates != 0 || first.Cursor != 2 {
		t.Fatalf("resultado inesperado: %+v", first)
	}

	second, err := memory.Push(batch)
	if err != nil {
		t.Fatalf("segundo push: %v", err)
	}
	if second.Accepted != 0 || second.Duplicates != 2 || second.Cursor != 2 {
		t.Fatalf("reenvío no idempotente: %+v", second)
	}

	events, cursor, hasMore := memory.Pull(0, 10)
	if len(events) != 2 || cursor != 2 || hasMore {
		t.Fatalf("pull inesperado: %d eventos, cursor %d, more %v", len(events), cursor, hasMore)
	}
	if events[0].IdempotencyKey != "a" || events[0].Cursor != 1 || events[1].Cursor != 2 {
		t.Fatalf("orden o cursores incorrectos: %+v", events)
	}
}

func TestConflictIsAtomic(t *testing.T) {
	memory := NewMemory()
	if _, err := memory.Push([]Event{event("a", "1")}); err != nil {
		t.Fatal(err)
	}

	_, err := memory.Push([]Event{event("b", "2"), event("a", "distinto")})
	if !errors.Is(err, ErrConflict) {
		t.Fatalf("se esperaba conflicto, se obtuvo %v", err)
	}
	var conflict *ConflictError
	if !errors.As(err, &conflict) || conflict.Key != "a" {
		t.Fatalf("conflicto sin clave: %v", err)
	}

	events, cursor, _ := memory.Pull(0, 10)
	if len(events) != 1 || cursor != 1 {
		t.Fatalf("el lote con conflicto no debe aplicarse parcialmente: %d eventos, cursor %d", len(events), cursor)
	}
}

func TestDuplicateKeyInsideBatch(t *testing.T) {
	memory := NewMemory()
	result, err := memory.Push([]Event{event("same", "1"), event("same", "1")})
	if err != nil {
		t.Fatal(err)
	}
	if result.Accepted != 1 || result.Duplicates != 1 || result.Cursor != 1 {
		t.Fatalf("resultado inesperado: %+v", result)
	}
}

func TestPullByCursorIsStable(t *testing.T) {
	memory := NewMemory()
	for index := 0; index < 5; index++ {
		if _, err := memory.Push([]Event{event(fmt.Sprintf("k%d", index), "v")}); err != nil {
			t.Fatal(err)
		}
	}

	page, cursor, hasMore := memory.Pull(0, 2)
	if len(page) != 2 || page[0].Cursor != 1 || page[1].Cursor != 2 || cursor != 2 || !hasMore {
		t.Fatalf("primera página: %+v cursor %d more %v", page, cursor, hasMore)
	}
	page, cursor, hasMore = memory.Pull(cursor, 2)
	if len(page) != 2 || page[0].Cursor != 3 || page[1].Cursor != 4 || cursor != 4 || !hasMore {
		t.Fatalf("segunda página: %+v cursor %d more %v", page, cursor, hasMore)
	}
	page, cursor, hasMore = memory.Pull(cursor, 2)
	if len(page) != 1 || page[0].Cursor != 5 || cursor != 5 || hasMore {
		t.Fatalf("tercera página: %+v cursor %d more %v", page, cursor, hasMore)
	}
	page, cursor, hasMore = memory.Pull(cursor, 2)
	if page == nil || len(page) != 0 || cursor != 5 || hasMore {
		t.Fatalf("página vacía: %+v cursor %d more %v", page, cursor, hasMore)
	}
	page, cursor, _ = memory.Pull(99, 10)
	if len(page) != 0 || cursor != 5 {
		t.Fatalf("cursor por delante debe estabilizarse: %+v cursor %d", page, cursor)
	}
}

func TestConcurrentPushes(t *testing.T) {
	memory := NewMemory()
	const workers = 64
	var wait sync.WaitGroup
	wait.Add(workers)
	for index := 0; index < workers; index++ {
		go func(index int) {
			defer wait.Done()
			if _, err := memory.Push([]Event{event(fmt.Sprintf("key-%d", index), "v")}); err != nil {
				t.Errorf("push concurrente %d: %v", index, err)
			}
		}(index)
	}
	wait.Wait()

	events, cursor, _ := memory.Pull(0, workers+10)
	if len(events) != workers || cursor != workers {
		t.Fatalf("se esperaban %d eventos, hay %d (cursor %d)", workers, len(events), cursor)
	}
	seen := make(map[string]bool, workers)
	for _, item := range events {
		if seen[item.IdempotencyKey] {
			t.Fatalf("clave duplicada: %s", item.IdempotencyKey)
		}
		seen[item.IdempotencyKey] = true
	}
}

func TestConcurrentSameKeyIsIdempotent(t *testing.T) {
	memory := NewMemory()
	const workers = 32
	var wait sync.WaitGroup
	wait.Add(workers)
	for index := 0; index < workers; index++ {
		go func() {
			defer wait.Done()
			if _, err := memory.Push([]Event{event("shared", "v")}); err != nil {
				t.Errorf("push: %v", err)
			}
		}()
	}
	wait.Wait()

	events, cursor, _ := memory.Pull(0, 10)
	if len(events) != 1 || cursor != 1 {
		t.Fatalf("la misma clave debe aceptarse una sola vez: %d eventos, cursor %d", len(events), cursor)
	}
}

func TestValidation(t *testing.T) {
	memory := NewMemory()
	valid := event("ok", "1")
	cases := map[string]Event{
		"clave vacía":         {Entity: "note", Operation: "upsert", Payload: valid.Payload},
		"clave larga":         {IdempotencyKey: string(make([]byte, 129)), Entity: "note", Operation: "upsert", Payload: valid.Payload},
		"entidad vacía":       {IdempotencyKey: "k", Operation: "upsert", Payload: valid.Payload},
		"operación inválida":  {IdempotencyKey: "k", Entity: "note", Operation: "merge", Payload: valid.Payload},
		"payload inválido":    {IdempotencyKey: "k", Entity: "note", Operation: "upsert", Payload: json.RawMessage(`{`)},
		"created_at negativo": {IdempotencyKey: "k", Entity: "note", Operation: "upsert", Payload: valid.Payload, CreatedAt: -1},
	}
	for name, candidate := range cases {
		if _, err := memory.Push([]Event{candidate}); !errors.Is(err, ErrInvalid) {
			t.Errorf("%s: se esperaba ErrInvalid, se obtuvo %v", name, err)
		}
	}
}

func TestFileStorePersistsAcrossReopen(t *testing.T) {
	path := filepath.Join(t.TempDir(), "outbox.jsonl")
	first, err := NewFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := first.Push([]Event{event("a", "1"), event("b", "2"), event("c", "3")}); err != nil {
		t.Fatal(err)
	}
	if first.Count() != 3 {
		t.Fatalf("Count=%d", first.Count())
	}
	if err := first.Close(); err != nil {
		t.Fatal(err)
	}

	second, err := NewFile(path)
	if err != nil {
		t.Fatal(err)
	}
	defer second.Close()
	if second.Count() != 3 {
		t.Fatalf("tras reabrir hay %d eventos", second.Count())
	}
	events, cursor, _ := second.Pull(0, 10)
	if len(events) != 3 || cursor != 3 || events[2].IdempotencyKey != "c" {
		t.Fatalf("pull tras reabrir: %+v cursor %d", events, cursor)
	}

	duplicate, err := second.Push([]Event{event("a", "1")})
	if err != nil {
		t.Fatal(err)
	}
	if duplicate.Accepted != 0 || duplicate.Duplicates != 1 {
		t.Fatalf("duplicado tras reabrir: %+v", duplicate)
	}
	fresh, err := second.Push([]Event{event("d", "4")})
	if err != nil {
		t.Fatal(err)
	}
	if fresh.Accepted != 1 || fresh.Cursor != 4 {
		t.Fatalf("nuevo evento tras reabrir: %+v", fresh)
	}
}

func TestFileStoreRejectsCorruptLines(t *testing.T) {
	path := filepath.Join(t.TempDir(), "corrupt.jsonl")
	if err := os.WriteFile(path, []byte("no-es-json\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := NewFile(path); err == nil {
		t.Fatal("se esperaba error al cargar una línea corrupta")
	}
}
