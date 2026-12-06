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

	"Checkpoint1/internal/api"
	"Checkpoint1/internal/manager"
	"Checkpoint1/internal/storage"
)

func main() {
	if err := run(); err != nil {
		log.Print(err)
		os.Exit(1)
	}
}

func run() error {
	m := manager.NewTaskManager(storage.NewMemoryStorage())
	server := api.NewServer("127.0.0.1:8080", m)
	signals, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	serverErrors := make(chan error, 1)
	go func() { serverErrors <- server.ListenAndServe() }()
	log.Print("Log parser API: http://127.0.0.1:8080 (Ctrl+C to stop)")
	var serveErr error
	serverReturned := false
	select {
	case <-signals.Done():
		stop()
		log.Print("Stopping HTTP server and finishing accepted tasks...")
	case serveErr = <-serverErrors:
		serverReturned = true
	}

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	shutdownErr := server.Shutdown(ctx)
	if !serverReturned {
		serveErr = <-serverErrors
	}
	if errors.Is(serveErr, http.ErrServerClosed) {
		serveErr = nil
	}
	if shutdownErr != nil {
		return errors.Join(serveErr, shutdownErr)
	}
	if serveErr != nil {
		return serveErr
	}
	log.Print("Shutdown completed")
	return nil
}
