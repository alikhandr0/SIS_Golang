package manager

import (
	"Checkpoint1/internal/domain/task"
	"Checkpoint1/internal/parser"
	"Checkpoint1/internal/storage"
	"errors"
	"sync"
	"time"
)

const (
	DefaultWorkers       = 2
	DefaultQueueCapacity = 10
)

var (
	ErrInvalidState  = storage.ErrInvalidState
	ErrQueueFull     = errors.New("task queue is full")
	ErrStopped       = errors.New("task manager has stopped")
	ErrInvalidConfig = errors.New("at least 2 workers and a positive queue capacity are required")
)

type Storage interface {
	Save(t *task.Task) error
	GetByID(id int) (*task.Task, error)
	Transition(id int, from, to string, result task.Result, failure string) error
}

type TaskManager struct {
	store   Storage
	queue   chan int
	process func(string) (task.Result, error)
	mu      sync.Mutex // Serializes admission with closing the queue.
	stopped bool
	workers sync.WaitGroup
	direct  sync.WaitGroup // Tracks synchronous Checkpoint 1 calls too.
}

// NewTaskManager starts the default fixed worker pool immediately.
func NewTaskManager(store Storage) *TaskManager {
	return newTaskManager(store, DefaultWorkers, DefaultQueueCapacity, parser.ParseLog)
}

func NewTaskManagerWithConfig(store Storage, workers, capacity int) (*TaskManager, error) {
	if workers < 2 || capacity < 1 {
		return nil, ErrInvalidConfig
	}
	return newTaskManager(store, workers, capacity, parser.ParseLog), nil
}

// Tests inject a processor to coordinate actual overlapping work with channels.
func newTaskManager(store Storage, workers, capacity int, process func(string) (task.Result, error)) *TaskManager {
	m := &TaskManager{store: store, queue: make(chan int, capacity), process: process}
	m.workers.Add(workers)
	for i := 0; i < workers; i++ {
		go m.worker()
	}
	return m
}

func (m *TaskManager) CreateTask(rawLog string) (int, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.stopped {
		return 0, ErrStopped
	}
	t := &task.Task{RawLog: rawLog, Status: task.Pending, CreatedAt: time.Now()}
	if err := m.store.Save(t); err != nil {
		return 0, err
	}
	return t.ID, nil
}

// SubmitTask returns without waiting for parsing. A full queue is rejected
// immediately and the task returns to Pending for a later retry.
func (m *TaskManager) SubmitTask(id int) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.stopped {
		return ErrStopped
	}
	if err := m.store.Transition(id, task.Pending, task.Queued, task.Result{}, ""); err != nil {
		return err
	}
	select {
	case m.queue <- id:
		return nil
	default:
		if err := m.store.Transition(id, task.Queued, task.Pending, task.Result{}, ""); err != nil {
			return err
		}
		return ErrQueueFull
	}
}

func (m *TaskManager) GetTask(id int) (*task.Task, error) { return m.store.GetByID(id) }

// ProcessTask preserves the synchronous Checkpoint 1 API. Use SubmitTask for
// asynchronous processing within the worker pool's concurrency limit.
func (m *TaskManager) ProcessTask(id int) error {
	m.mu.Lock()
	if m.stopped {
		m.mu.Unlock()
		return ErrStopped
	}
	if err := m.store.Transition(id, task.Pending, task.Processing, task.Result{}, ""); err != nil {
		m.mu.Unlock()
		return err
	}
	m.direct.Add(1) // Add happens before shutdown can begin waiting.
	m.mu.Unlock()
	defer m.direct.Done()
	return m.finishTask(id)
}

func (m *TaskManager) worker() {
	defer m.workers.Done()
	for id := range m.queue {
		if err := m.store.Transition(id, task.Queued, task.Processing, task.Result{}, ""); err != nil {
			continue // Only the worker owning a queued task may process it.
		}
		// Parser errors are saved as Failed; the worker then takes another task.
		_ = m.finishTask(id)
	}
}

func (m *TaskManager) finishTask(id int) error {
	t, err := m.store.GetByID(id)
	if err != nil {
		return err
	}
	// No manager or storage lock is held during domain processing.
	result, processingErr := m.process(t.RawLog)
	status, failure := task.Completed, ""
	if processingErr != nil {
		status, failure = task.Failed, processingErr.Error()
		result = task.Result{}
	}
	if err := m.store.Transition(id, task.Processing, status, result, failure); err != nil {
		return err
	}
	return processingErr
}

// Shutdown stops admission, drains accepted work, and waits for workers and
// synchronous calls. Concurrent/repeated calls are safe. Only it closes queue.
func (m *TaskManager) Shutdown() {
	m.mu.Lock()
	if !m.stopped {
		m.stopped = true
		close(m.queue)
	}
	m.mu.Unlock()
	m.workers.Wait()
	m.direct.Wait()
}
