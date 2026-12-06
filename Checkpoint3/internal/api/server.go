package api

import (
	"context"
	"errors"
	"net"
	"net/http"
	"time"

	"Checkpoint1/internal/manager"
)

type Server struct {
	http    *http.Server
	manager *manager.TaskManager
}

func NewServer(address string, m *manager.TaskManager) *Server {
	return &Server{
		manager: m,
		http: &http.Server{
			Addr:              address,
			Handler:           NewHandler(m),
			ReadHeaderTimeout: 5 * time.Second,
			ReadTimeout:       10 * time.Second,
			WriteTimeout:      10 * time.Second,
			IdleTimeout:       60 * time.Second,
		},
	}
}

func (s *Server) ListenAndServe() error {
	return s.http.ListenAndServe()
}

func (s *Server) Serve(listener net.Listener) error {
	return s.http.Serve(listener)
}

func (s *Server) Shutdown(ctx context.Context) error {

	s.manager.StopAccepting()
	httpErr := s.http.Shutdown(ctx)
	poolErr := s.manager.ShutdownContext(ctx)
	if httpErr != nil {

		_ = s.http.Close()
	}
	return errors.Join(httpErr, poolErr)
}
