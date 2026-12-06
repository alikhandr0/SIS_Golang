package api

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"Checkpoint1/internal/domain/task"
	"Checkpoint1/internal/manager"
	"Checkpoint1/internal/storage"
)

const testTimeout = 5 * time.Second

type blockingStorage struct {
	*storage.MemoryStorage
	started chan int
	release chan struct{}
}

func (s *blockingStorage) Transition(id int, from, to string, result task.Result, failure string) error {
	if err := s.MemoryStorage.Transition(id, from, to, result, failure); err != nil {
		return err
	}
	if to == task.Processing {
		s.started <- id
		<-s.release
	}
	return nil
}

func newBlockedManager(t *testing.T, capacity int) (*manager.TaskManager, *blockingStorage, func()) {
	t.Helper()
	store := &blockingStorage{MemoryStorage: storage.NewMemoryStorage(), started: make(chan int, 200), release: make(chan struct{})}
	m, err := manager.NewTaskManagerWithConfig(store, 2, capacity)
	if err != nil {
		t.Fatal(err)
	}
	var once sync.Once
	unblock := func() { once.Do(func() { close(store.release) }) }
	t.Cleanup(func() { unblock(); m.Shutdown() })
	return m, store, unblock
}

func waitStarted(t *testing.T, store *blockingStorage) {
	t.Helper()
	select {
	case <-store.started:
	case <-time.After(testTimeout):
		t.Fatal("worker did not start")
	}
}

func request(handler http.Handler, method, path, body string) *httptest.ResponseRecorder {
	r := httptest.NewRequest(method, path, strings.NewReader(body))
	r.Header.Set("Content-Type", "application/json")
	w := httptest.NewRecorder()
	handler.ServeHTTP(w, r)
	return w
}

func acceptedID(t *testing.T, w *httptest.ResponseRecorder) int {
	t.Helper()
	if w.Code != http.StatusAccepted {
		t.Fatalf("expected 202, got %d: %s", w.Code, w.Body.String())
	}
	if w.Header().Get("Content-Type") != "application/json" {
		t.Fatal("missing JSON content type")
	}
	var response struct {
		ID     int    `json:"id"`
		Status string `json:"status"`
	}
	if err := json.Unmarshal(w.Body.Bytes(), &response); err != nil {
		t.Fatal(err)
	}
	if response.ID <= 0 {
		t.Fatalf("invalid ID: %d", response.ID)
	}
	if response.Status != task.Queued && response.Status != task.Processing && response.Status != task.Completed {
		t.Fatalf("invalid accepted state: %s", response.Status)
	}
	if w.Header().Get("Location") != "/tasks/"+strconv.Itoa(response.ID) {
		t.Fatal("incorrect Location header")
	}
	return response.ID
}

func TestHTTPCreateAndRetrieve(t *testing.T) {
	m := manager.NewTaskManager(storage.NewMemoryStorage())
	t.Cleanup(m.Shutdown)
	h := NewHandler(m)
	id := acceptedID(t, request(h, http.MethodPost, "/tasks", `{"raw_log":"[ERROR] database lost"}`))
	m.Shutdown()
	w := request(h, http.MethodGet, "/tasks/"+strconv.Itoa(id), "")
	if w.Code != http.StatusOK {
		t.Fatalf("GET returned %d: %s", w.Code, w.Body.String())
	}
	var saved task.Task
	if err := json.Unmarshal(w.Body.Bytes(), &saved); err != nil {
		t.Fatal(err)
	}
	if saved.ID != id || saved.Status != task.Completed || saved.RawLog != "[ERROR] database lost" || saved.Result != (task.Result{Level: "ERROR", Message: "database lost"}) || saved.Error != "" || saved.CreatedAt.IsZero() {
		t.Fatalf("wrong response: %+v", saved)
	}
}

func TestHTTPInvalidRequests(t *testing.T) {
	m := manager.NewTaskManager(storage.NewMemoryStorage())
	t.Cleanup(m.Shutdown)
	h := NewHandler(m)
	tests := []struct {
		name        string
		body        string
		contentType string
		status      int
	}{
		{"malformed JSON", `{`, "application/json", 400},
		{"empty body", "", "application/json", 400},
		{"missing log", `{}`, "application/json", 400},
		{"empty log", `{"raw_log":"  "}`, "application/json", 400},
		{"invalid log", `{"raw_log":"INFO missing brackets"}`, "application/json", 400},
		{"empty level", `{"raw_log":"[] message"}`, "application/json", 400},
		{"empty message", `{"raw_log":"[INFO]"}`, "application/json", 400},
		{"wrong field type", `{"raw_log":123}`, "application/json", 400},
		{"unknown field", `{"raw_log":"[INFO] log","extra":true}`, "application/json", 400},
		{"multiple objects", `{"raw_log":"[INFO] log"} {}`, "application/json", 400},
		{"null", `null`, "application/json", 400},
		{"array", `[]`, "application/json", 400},
		{"missing content type", `{"raw_log":"[INFO] log"}`, "", 415},
		{"wrong content type", `{"raw_log":"[INFO] log"}`, "text/plain", 415},
		{"oversized body", `{"raw_log":"[INFO] ` + strings.Repeat("x", MaxBodyBytes) + `"}`, "application/json", 413},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			r := httptest.NewRequest(http.MethodPost, "/tasks", strings.NewReader(tc.body))
			r.Header.Set("Content-Type", tc.contentType)
			w := httptest.NewRecorder()
			h.ServeHTTP(w, r)
			if w.Code != tc.status {
				t.Fatalf("expected %d, got %d: %s", tc.status, w.Code, w.Body.String())
			}
			var body map[string]string
			if err := json.Unmarshal(w.Body.Bytes(), &body); err != nil || body["error"] == "" {
				t.Fatalf("missing JSON error: %s", w.Body.String())
			}
		})
	}
	if _, err := m.GetTask(1); !errors.Is(err, storage.ErrTaskNotFound) {
		t.Fatal("invalid request created a task")
	}
}

func TestHTTPPathsAndMethods(t *testing.T) {
	m := manager.NewTaskManager(storage.NewMemoryStorage())
	t.Cleanup(m.Shutdown)
	h := NewHandler(m)
	for _, tc := range []struct {
		method, path string
		status       int
	}{
		{http.MethodGet, "/tasks/999", 404},
		{http.MethodGet, "/tasks/abc", 400},
		{http.MethodGet, "/tasks/0", 400},
		{http.MethodGet, "/tasks/-1", 400},
		{http.MethodGet, "/unknown", 404},
		{http.MethodGet, "/tasks", 405},
		{http.MethodPut, "/tasks", 405},
		{http.MethodPost, "/tasks/1", 405},
	} {
		w := request(h, tc.method, tc.path, "")
		if w.Code != tc.status {
			t.Errorf("%s %s: expected %d, got %d", tc.method, tc.path, tc.status, w.Code)
		}
	}
}

func TestHTTPAsynchronousProcessingAndFullQueue(t *testing.T) {
	m, store, unblock := newBlockedManager(t, 1)
	h := NewHandler(m)
	post := func(raw string) int {
		t.Helper()
		done := make(chan *httptest.ResponseRecorder, 1)
		go func() { done <- request(h, http.MethodPost, "/tasks", `{"raw_log":"`+raw+`"}`) }()
		select {
		case w := <-done:
			return acceptedID(t, w)
		case <-time.After(testTimeout):
			t.Fatal("POST waited for processing")
			return 0
		}
	}
	first := post("[INFO] first")
	waitStarted(t, store)
	second := post("[INFO] second")
	waitStarted(t, store)
	third := post("[INFO] queued")
	queued, err := m.GetTask(third)
	if err != nil || queued.Status != task.Queued {
		t.Fatalf("expected queued task, got %+v, %v", queued, err)
	}
	w := request(h, http.MethodPost, "/tasks", `{"raw_log":"[INFO] rejected"}`)
	if w.Code != http.StatusServiceUnavailable || w.Header().Get("Retry-After") != "1" {
		t.Fatalf("wrong full queue response: %d %s", w.Code, w.Body.String())
	}
	if _, err := m.GetTask(third + 1); !errors.Is(err, storage.ErrTaskNotFound) {
		t.Fatal("queue rejection left an orphan task")
	}
	unblock()
	m.Shutdown()
	for _, id := range []int{first, second, third} {
		saved, err := m.GetTask(id)
		if err != nil || saved.Status != task.Completed {
			t.Fatalf("accepted task lost: %+v, %v", saved, err)
		}
	}
}

func TestHTTPAcceptedTaskOutlivesRequest(t *testing.T) {
	m, store, unblock := newBlockedManager(t, 10)
	h := NewHandler(m)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	r := httptest.NewRequest(http.MethodPost, "/tasks", strings.NewReader(`{"raw_log":"[INFO] background"}`)).WithContext(ctx)
	r.Header.Set("Content-Type", "application/json")
	w := httptest.NewRecorder()
	h.ServeHTTP(w, r)
	id := acceptedID(t, w)
	waitStarted(t, store)
	cancel()
	unblock()
	m.Shutdown()
	saved, err := m.GetTask(id)
	if err != nil || saved.Status != task.Completed || saved.Result.Message != "background" {
		t.Fatalf("request canceled accepted work: %+v, %v", saved, err)
	}
}

func TestHTTPCanceledAdmissionAndShutdown(t *testing.T) {
	m := manager.NewTaskManager(storage.NewMemoryStorage())
	t.Cleanup(m.Shutdown)
	h := NewHandler(m)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	r := httptest.NewRequest(http.MethodPost, "/tasks", strings.NewReader(`{"raw_log":"[INFO] canceled"}`)).WithContext(ctx)
	r.Header.Set("Content-Type", "application/json")
	w := httptest.NewRecorder()
	h.ServeHTTP(w, r)
	if w.Code != http.StatusRequestTimeout {
		t.Fatalf("canceled request: %d %s", w.Code, w.Body.String())
	}
	expired, stop := context.WithDeadline(context.Background(), time.Now().Add(-time.Second))
	defer stop()
	r = httptest.NewRequest(http.MethodPost, "/tasks", strings.NewReader(`{"raw_log":"[INFO] expired"}`)).WithContext(expired)
	r.Header.Set("Content-Type", "application/json")
	w = httptest.NewRecorder()
	h.ServeHTTP(w, r)
	if w.Code != http.StatusGatewayTimeout {
		t.Fatalf("expired request: %d %s", w.Code, w.Body.String())
	}
	m.StopAccepting()
	w = request(h, http.MethodPost, "/tasks", `{"raw_log":"[INFO] late"}`)
	if w.Code != http.StatusServiceUnavailable {
		t.Fatalf("accepted after shutdown: %d", w.Code)
	}
	if _, err := m.GetTask(1); !errors.Is(err, storage.ErrTaskNotFound) {
		t.Fatal("rejected admission created a task")
	}
}

func TestHTTPConcurrentRequests(t *testing.T) {
	const count = 32
	m, err := manager.NewTaskManagerWithConfig(storage.NewMemoryStorage(), 2, count)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(m.Shutdown)
	server := httptest.NewServer(NewHandler(m))
	t.Cleanup(server.Close)
	client := server.Client()
	client.Timeout = testTimeout
	type outcome struct {
		ID  int
		Raw string
	}
	results := make(chan outcome, count)
	var requests sync.WaitGroup
	for i := 0; i < count; i++ {
		requests.Add(1)
		go func(i int) {
			defer requests.Done()
			raw := fmt.Sprintf("[INFO] request %d", i)
			body, err := json.Marshal(map[string]string{"raw_log": raw})
			if err != nil {
				t.Error(err)
				return
			}
			resp, err := client.Post(server.URL+"/tasks", "application/json", bytes.NewReader(body))
			if err != nil {
				t.Error(err)
				return
			}
			defer resp.Body.Close()
			if resp.StatusCode != http.StatusAccepted {
				t.Errorf("POST returned %d", resp.StatusCode)
				return
			}
			var accepted struct {
				ID int `json:"id"`
			}
			if err := json.NewDecoder(resp.Body).Decode(&accepted); err != nil {
				t.Error(err)
				return
			}
			get, err := client.Get(server.URL + "/tasks/" + strconv.Itoa(accepted.ID))
			if err != nil {
				t.Error(err)
				return
			}
			defer get.Body.Close()
			if get.StatusCode != http.StatusOK {
				t.Errorf("GET returned %d", get.StatusCode)
				return
			}
			var saved task.Task
			if err := json.NewDecoder(get.Body).Decode(&saved); err != nil {
				t.Error(err)
				return
			}
			if saved.ID != accepted.ID || saved.RawLog != raw {
				t.Errorf("wrong task: %+v", saved)
				return
			}
			results <- outcome{ID: accepted.ID, Raw: raw}
		}(i)
	}
	requests.Wait()
	close(results)
	m.Shutdown()
	seen := make(map[int]bool)
	for result := range results {
		if seen[result.ID] {
			t.Errorf("duplicate ID %d", result.ID)
		}
		seen[result.ID] = true
		saved, err := m.GetTask(result.ID)
		if err != nil || saved.Status != task.Completed || saved.Result.Message != strings.TrimPrefix(result.Raw, "[INFO] ") {
			t.Errorf("wrong final task: %+v, %v", saved, err)
		}
	}
	if len(seen) != count {
		t.Errorf("completed %d requests, expected %d", len(seen), count)
	}
}
