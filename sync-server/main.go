// Servidor ligero de sincronización de SyncShell.
//
//	SYNCSHELL_ADDR       dirección de escucha (por defecto :8187)
//	SYNCSHELL_STORE_FILE archivo JSONL opcional para persistencia
package main

import (
	"context"
	"errors"
	"log"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/Dan178A/syncshell/sync-server/internal/server"
	"github.com/Dan178A/syncshell/sync-server/internal/store"
)

func main() {
	logger := log.New(os.Stderr, "sync-server ", log.LstdFlags|log.LUTC)

	var storage store.Store = store.NewMemory()
	if path := os.Getenv("SYNCSHELL_STORE_FILE"); path != "" {
		fileStore, err := store.NewFile(path)
		if err != nil {
			logger.Fatalf("no se pudo abrir el almacén %s: %v", path, err)
		}
		defer fileStore.Close()
		storage = fileStore
		logger.Printf("persistencia activa en %s", path)
	}

	addr := os.Getenv("SYNCSHELL_ADDR")
	if addr == "" {
		addr = ":8187"
	}
	httpServer := &http.Server{
		Addr:              addr,
		Handler:           server.New(storage, logger),
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       15 * time.Second,
		WriteTimeout:      15 * time.Second,
		IdleTimeout:       60 * time.Second,
	}

	shutdown := make(chan os.Signal, 1)
	signal.Notify(shutdown, os.Interrupt, syscall.SIGTERM)
	go func() {
		received := <-shutdown
		logger.Printf("recibida señal %s; cerrando", received)
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		if err := httpServer.Shutdown(ctx); err != nil {
			logger.Printf("cierre forzado: %v", err)
		}
	}()

	logger.Printf("escuchando en %s", addr)
	if err := httpServer.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
		logger.Fatalf("servidor detenido: %v", err)
	}
}
