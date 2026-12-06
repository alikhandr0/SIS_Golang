package manager

import (
	"context"
	"errors"
	"sync"
	"time"

	"Checkpoint1/internal/domain/task"
	"Checkpoint1/internal/parser"
	"Checkpoint1/internal/storage"
)

const (
	DefaultWorkers       = 2
	DefaultQueueCapacity = 10
	DefaultTaskTimeout   = 5 * time.Second
)

var (
	ErrInvalidState  = storage.ErrInvalidState
	ErrQueueFull     = errors.New("task queue is full")
	ErrStopped       = errors.New("task manager has stopped")
	ErrInvalidConfig = errors.New("at least 2 workers, a positive queue capacity and task timeout are required")
)

type Storage interface {
	Save(t *task.Task) error
	GetByID(id int) (*task.Task, error)
	Transition(id int, from, to string, result task.Result, failure string) error
}

type TaskManager struct {
	store       Storage
	queue       chan int
	process     func(context.Context, string) (task.Result, error)
	taskTimeout time.Duration
	ctx         context.Context
	cancel      context.CancelFunc
	mu          sync.Mutex
	stopped     bool
	workers     sync.WaitGroup
	direct      sync.WaitGroup
	done        chan struct{}
}

func NewTaskManager(store Storage) *TaskManager {
	return newContextTaskManager(store, DefaultWorkers, DefaultQueueCapacity, DefaultTaskTimeout, parser.ParseLogContext)
}

func NewTaskManagerWithConfig(store Storage, workers, capacity int) (*TaskManager, error) {
	return NewTaskManagerWithTimeout(store, workers, capacity, DefaultTaskTimeout)
}

func NewTaskManagerWithTimeout(store Storage, workers, capacity int, timeout time.Duration) (*TaskManager, error) {
	if workers < 2 || capacity < 1 || timeout <= 0 {
		return nil, ErrInvalidConfig
	}
	return newContextTaskManager(store, workers, capacity, timeout, parser.ParseLogContext), nil
}

func newTaskManager(store Storage, workers, capacity int, process func(string) (task.Result, error)) *TaskManager {
	return newContextTaskManager(store, workers, capacity, DefaultTaskTimeout, func(ctx context.Context, raw string) (task.Result, error) {
		if err := ctx.Err(); err != nil {
			return task.Result{}, err
		}
		return process(raw)
	})
}

func newContextTaskManager(store Storage, workers, capacity int, timeout time.Duration, process func(context.Context, string) (task.Result, error)) *TaskManager {
	ctx, cancel := context.WithCancel(context.Background())
	m := &TaskManager{
		store: store, queue: make(chan int, capacity), process: process,
		taskTimeout: timeout, ctx: ctx, cancel: cancel, done: make(chan struct{}),
	}
	m.workers.Add(workers)
	for i := 0; i < workers; i++ {
		go m.worker()
	}

	go func() {
		m.workers.Wait()
		m.direct.Wait()
		m.cancel()
		close(m.done)
	}()
	return m
}

func (m *TaskManager) createTask(rawLog string) (int, error) {
	t := &task.Task{RawLog: rawLog, Status: task.Pending, CreatedAt: time.Now()}
	if err := m.store.Save(t); err != nil {
		return 0, err
	}
	return t.ID, nil
}

func (m *TaskManager) CreateTask(rawLog string) (int, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.stopped {
		return 0, ErrStopped
	}
	return m.createTask(rawLog)
}

func (m *TaskManager) CreateAndSubmit(ctx context.Context, rawLog string) (*task.Task, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if m.stopped {
		return nil, ErrStopped
	}

	if len(m.queue) == cap(m.queue) {
		return nil, ErrQueueFull
	}
	id, err := m.createTask(rawLog)
	if err != nil {
		return nil, err
	}
	if err := m.store.Transition(id, task.Pending, task.Queued, task.Result{}, ""); err != nil {
		return nil, err
	}
	m.queue <- id
	return m.store.GetByID(id)
}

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

func (m *TaskManager) GetTask(id int) (*task.Task, error) {
	return m.store.GetByID(id)
}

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
	m.direct.Add(1)
	m.mu.Unlock()
	defer m.direct.Done()
	return m.finishTask(id)
}

func (m *TaskManager) worker() {
	defer m.workers.Done()
	for id := range m.queue {
		if err := m.store.Transition(id, task.Queued, task.Processing, task.Result{}, ""); err != nil {
			continue
		}

		_ = m.finishTask(id)
	}
}

func (m *TaskManager) finishTask(id int) error {
	t, err := m.store.GetByID(id)
	if err != nil {
		return err
	}

	ctx, cancel := context.WithTimeout(m.ctx, m.taskTimeout)
	defer cancel()
	result, processingErr := m.process(ctx, t.RawLog)

	if err := ctx.Err(); err != nil {
		processingErr = err
	}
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

func (m *TaskManager) StopAccepting() {
	m.mu.Lock()
	defer m.mu.Unlock()
	if !m.stopped {
		m.stopped = true
		close(m.queue)
	}
}

func (m *TaskManager) ShutdownContext(ctx context.Context) error {
	m.StopAccepting()
	select {
	case <-m.done:
		return nil
	default:
	}
	select {
	case <-m.done:
		return nil
	case <-ctx.Done():
		m.cancel()
		return ctx.Err()
	}
}

func (m *TaskManager) Shutdown() {
	m.StopAccepting()
	<-m.done
}
