package api

import (
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"

	"Checkpoint1/internal/domain/task"
	"Checkpoint1/internal/manager"
	"Checkpoint1/internal/storage"
)

func startServer(t *testing.T, m *manager.TaskManager) (*Server, string, <-chan error) {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	server := NewServer(listener.Addr().String(), m)
	result := make(chan error, 1)
	go func() { result <- server.Serve(listener) }()
	t.Cleanup(func() { _ = server.http.Close() })
	return server, "http://" + listener.Addr().String(), result
}

func waitServe(t *testing.T, result <-chan error) {
	t.Helper()
	select {
	case err := <-result:
		if !errors.Is(err, http.ErrServerClosed) {
			t.Fatalf("unexpected server error: %v", err)
		}
	case <-time.After(testTimeout):
		t.Fatal("HTTP server did not terminate")
	}
}

func TestServerGracefulShutdownDrainsAcceptedTasks(t *testing.T) {
	m, store, unblock := newBlockedManager(t, 10)
	server, address, serving := startServer(t, m)
	client := &http.Client{Timeout: testTimeout}
	resp, err := client.Post(address+"/tasks", "application/json", strings.NewReader(`{"raw_log":"[INFO] finish before exit"}`))
	if err != nil {
		t.Fatal(err)
	}
	_, _ = io.Copy(io.Discard, resp.Body)
	resp.Body.Close()
	if resp.StatusCode != http.StatusAccepted {
		t.Fatalf("POST returned %d", resp.StatusCode)
	}
	waitStarted(t, store)
	done := make(chan error, 1)
	ctx, cancel := context.WithTimeout(context.Background(), testTimeout)
	defer cancel()
	go func() { done <- server.Shutdown(ctx) }()
	waitServe(t, serving)
	w := request(NewHandler(m), http.MethodPost, "/tasks", `{"raw_log":"[INFO] late"}`)
	if w.Code != http.StatusServiceUnavailable {
		t.Fatalf("accepted after server shutdown began: %d", w.Code)
	}
	select {
	case err := <-done:
		t.Fatalf("shutdown did not wait for accepted work: %v", err)
	default:
	}
	unblock()
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(testTimeout):
		t.Fatal("shutdown did not complete")
	}
	saved, err := m.GetTask(1)
	if err != nil || saved.Status != task.Completed || saved.Result.Message != "finish before exit" {
		t.Fatalf("lost accepted task: %+v, %v", saved, err)
	}
	if err := server.Shutdown(context.Background()); err != nil {
		t.Fatalf("repeated shutdown: %v", err)
	}
}

func TestServerShutdownDeadlineCancelsWorkers(t *testing.T) {
	m, store, unblock := newBlockedManager(t, 10)
	server, _, serving := startServer(t, m)
	saved, err := m.CreateAndSubmit(context.Background(), "[INFO] interrupted")
	if err != nil {
		t.Fatal(err)
	}
	waitStarted(t, store)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	if err := server.Shutdown(ctx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("expected shutdown timeout, got %v", err)
	}
	waitServe(t, serving)
	unblock()
	m.Shutdown()
	failed, err := m.GetTask(saved.ID)
	if err != nil || failed.Status != task.Failed || failed.Error != context.Canceled.Error() {
		t.Fatalf("canceled task marked successful: %+v, %v", failed, err)
	}
}

func TestServerShutdownDeadlineClosesActiveConnections(t *testing.T) {
	m := manager.NewTaskManager(storage.NewMemoryStorage())
	t.Cleanup(m.Shutdown)
	server := NewServer("", m)
	active := make(chan struct{})
	var once sync.Once
	server.http.ConnState = func(_ net.Conn, state http.ConnState) {
		if state == http.StateActive {
			once.Do(func() { close(active) })
		}
	}
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	serving := make(chan error, 1)
	go func() { serving <- server.Serve(listener) }()
	t.Cleanup(func() { _ = server.http.Close() })
	conn, err := net.DialTimeout("tcp", listener.Addr().String(), testTimeout)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	if err := conn.SetDeadline(time.Now().Add(testTimeout)); err != nil {
		t.Fatal(err)
	}
	_, err = io.WriteString(conn, "POST /tasks HTTP/1.1\r\nHost: localhost\r\nContent-Type: application/json\r\nContent-Length: 100\r\n\r\n{")
	if err != nil {
		t.Fatal(err)
	}
	select {
	case <-active:
	case <-time.After(testTimeout):
		t.Fatal("request did not become active")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	if err := server.Shutdown(ctx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("expected active request deadline, got %v", err)
	}
	waitServe(t, serving)
	buffer := make([]byte, 1)
	_, err = conn.Read(buffer)
	if err == nil {
		t.Fatal("active connection remained open")
	}
	var networkError net.Error
	if errors.As(err, &networkError) && networkError.Timeout() {
		t.Fatal("connection was not closed before the read deadline")
	}
}
