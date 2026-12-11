package store

import (
	"bufio"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"sync"
)

// File es un almacén persistente en JSONL: una línea por evento aceptado.
// Es opcional; el servidor funciona igual con `Memory`.
type File struct {
	mu   sync.Mutex
	col  *collection
	file *os.File
}

// NewFile abre (o crea) el archivo y reconstruye el estado desde las líneas existentes.
func NewFile(path string) (*File, error) {
	if dir := filepath.Dir(path); dir != "." && dir != "" {
		if err := os.MkdirAll(dir, 0o755); err != nil {
			return nil, fmt.Errorf("crear directorio de datos: %w", err)
		}
	}
	file, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR|os.O_APPEND, 0o600)
	if err != nil {
		return nil, fmt.Errorf("abrir almacén: %w", err)
	}
	store := &File{col: newCollection(), file: file}
	if err := store.load(); err != nil {
		_ = file.Close()
		return nil, err
	}
	return store, nil
}

func (f *File) load() error {
	if _, err := f.file.Seek(0, 0); err != nil {
		return fmt.Errorf("posicionar almacén: %w", err)
	}
	scanner := bufio.NewScanner(f.file)
	scanner.Buffer(make([]byte, 64*1024), 4*1024*1024)
	line := 0
	for scanner.Scan() {
		line++
		raw := scanner.Bytes()
		if len(raw) == 0 {
			continue
		}
		var event Event
		if err := json.Unmarshal(raw, &event); err != nil {
			return fmt.Errorf("línea %d inválida: %w", line, err)
		}
		if err := f.col.restore(event); err != nil {
			return fmt.Errorf("línea %d inválida: %w", line, err)
		}
	}
	if err := scanner.Err(); err != nil {
		return fmt.Errorf("leer almacén: %w", err)
	}
	return nil
}

func (f *File) Push(events []Event) (PushResult, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	result, err := f.col.push(events)
	if err != nil {
		return PushResult{}, err
	}
	for _, event := range result.New {
		line, err := json.Marshal(event)
		if err != nil {
			return PushResult{}, fmt.Errorf("serializar evento: %w", err)
		}
		line = append(line, '\n')
		if _, err := f.file.Write(line); err != nil {
			return PushResult{}, fmt.Errorf("persistir evento: %w", err)
		}
	}
	if len(result.New) > 0 {
		if err := f.file.Sync(); err != nil {
			return PushResult{}, fmt.Errorf("sincronizar almacén: %w", err)
		}
	}
	return result, nil
}

func (f *File) Pull(since int64, limit int) ([]Event, int64, bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.col.pull(since, limit)
}

// Close cierra el archivo subyacente.
func (f *File) Close() error {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.file.Close()
}

// Count devuelve el número de eventos almacenados (diagnóstico).
func (f *File) Count() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.col.events)
}
