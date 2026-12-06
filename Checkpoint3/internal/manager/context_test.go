package manager

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"Checkpoint1/internal/domain/task"
	"Checkpoint1/internal/parser"
	"Checkpoint1/internal/storage"
)

func TestCanceledAdmissionDoesNotCreateTask(t *testing.T) {
	m := NewTaskManager(storage.NewMemoryStorage())
	t.Cleanup(m.Shutdown)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := m.CreateAndSubmit(ctx, "[INFO] canceled"); !errors.Is(err, context.Canceled) {
		t.Fatalf("expected cancellation, got %v", err)
	}
	if _, err := m.GetTask(1); !errors.Is(err, storage.ErrTaskNotFound) {
		t.Fatalf("canceled admission created a task: %v", err)
	}
	ctx, cancel = context.WithDeadline(context.Background(), time.Now().Add(-time.Second))
	defer cancel()
	if _, err := m.CreateAndSubmit(ctx, "[INFO] expired"); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("expected expired deadline, got %v", err)
	}
}

func TestAcceptedTaskOutlivesRequestContext(t *testing.T) {
	started := make(chan struct{})
	release := make(chan struct{})
	var once sync.Once
	unblock := func() { once.Do(func() { close(release) }) }
	m := newContextTaskManager(storage.NewMemoryStorage(), 2, 10, time.Second, func(ctx context.Context, raw string) (task.Result, error) {
		close(started)
		select {
		case <-release:
			return parser.ParseLogContext(ctx, raw)
		case <-ctx.Done():
			return task.Result{}, ctx.Err()
		}
	})
	t.Cleanup(m.Shutdown)
	t.Cleanup(unblock)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	saved, err := m.CreateAndSubmit(ctx, "[INFO] background task")
	if err != nil {
		t.Fatal(err)
	}
	waitSignal(t, started)
	cancel()
	getTask(t, m, saved.ID, task.Processing)
	unblock()
	stopManager(t, m)
	completed := getTask(t, m, saved.ID, task.Completed)
	if completed.Result.Message != "background task" {
		t.Fatalf("accepted task was canceled with its request: %+v", completed)
	}
}

func TestProcessingDeadlineStoresFailureAndWorkersContinue(t *testing.T) {
	m := newContextTaskManager(storage.NewMemoryStorage(), 2, 10, 20*time.Millisecond, func(ctx context.Context, raw string) (task.Result, error) {
		if raw == "[INFO] slow" {
			<-ctx.Done()

			return task.Result{Level: "INFO", Message: "wrong result"}, nil
		}
		return parser.ParseLogContext(ctx, raw)
	})
	t.Cleanup(m.Shutdown)
	slow := createTask(t, m, "[INFO] slow")
	fast := createTask(t, m, "[INFO] fast")
	submitTask(t, m, slow)
	submitTask(t, m, fast)
	stopManager(t, m)
	failed := getTask(t, m, slow, task.Failed)
	if failed.Error != context.DeadlineExceeded.Error() || failed.Result != (task.Result{}) {
		t.Fatalf("wrong timeout outcome: %+v", failed)
	}
	completed := getTask(t, m, fast, task.Completed)
	if completed.Result.Message != "fast" {
		t.Fatalf("wrong result after timeout: %+v", completed)
	}
}

func TestShutdownDeadlineCancelsRunningAndQueuedTasks(t *testing.T) {
	started := make(chan struct{}, 2)
	m := newContextTaskManager(storage.NewMemoryStorage(), 2, 10, time.Minute, func(ctx context.Context, raw string) (task.Result, error) {
		started <- struct{}{}
		<-ctx.Done()
		return task.Result{}, ctx.Err()
	})
	t.Cleanup(m.Shutdown)
	ids := []int{
		createTask(t, m, "[INFO] first"),
		createTask(t, m, "[INFO] second"),
		createTask(t, m, "[INFO] queued"),
	}
	for _, id := range ids {
		submitTask(t, m, id)
	}
	for i := 0; i < 2; i++ {
		select {
		case <-started:
		case <-time.After(testTimeout):
			t.Fatal("workers did not start")
		}
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	if err := m.ShutdownContext(ctx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("expected shutdown deadline, got %v", err)
	}
	waitSignal(t, m.done)
	for _, id := range ids {
		failed := getTask(t, m, id, task.Failed)
		if failed.Error != context.Canceled.Error() {
			t.Fatalf("task %d did not record cancellation: %+v", id, failed)
		}
	}
	if _, err := m.CreateAndSubmit(context.Background(), "[INFO] late"); !errors.Is(err, ErrStopped) {
		t.Fatalf("accepted work after shutdown: %v", err)
	}
	if err := m.ShutdownContext(context.Background()); err != nil {
		t.Fatalf("repeated shutdown: %v", err)
	}
}

func TestTaskTimeoutConfiguration(t *testing.T) {
	for _, timeout := range []time.Duration{0, -time.Second} {
		if _, err := NewTaskManagerWithTimeout(storage.NewMemoryStorage(), 2, 10, timeout); !errors.Is(err, ErrInvalidConfig) {
			t.Fatalf("accepted timeout %v: %v", timeout, err)
		}
	}
}
