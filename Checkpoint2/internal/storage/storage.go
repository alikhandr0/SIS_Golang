package storage

import (
	"Checkpoint1/internal/domain/task"
	"errors"
	"sync"
)

var (
	ErrTaskNotFound = errors.New("task not found")
	ErrInvalidState = errors.New("task cannot be processed in its current state")
)

type MemoryStorage struct {
	mu     sync.RWMutex // Protects the map, task fields, and ID counter.
	tasks  map[int]task.Task
	lastID int
}

func NewMemoryStorage() *MemoryStorage {
	return &MemoryStorage{tasks: make(map[int]task.Task)}
}

// Save assigns an ID and stores a copy. The caller owns the original object.
func (s *MemoryStorage) Save(t *task.Task) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.lastID++
	t.ID = s.lastID
	s.tasks[t.ID] = *t
	return nil
}

// GetByID returns a copy, so readers cannot mutate the stored task.
func (s *MemoryStorage) GetByID(id int) (*task.Task, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	t, ok := s.tasks[id]
	if !ok {
		return nil, ErrTaskNotFound
	}
	return &t, nil
}

// Transition checks the old state and writes the new state/result atomically.
func (s *MemoryStorage) Transition(id int, from, to string, result task.Result, failure string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	t, ok := s.tasks[id]
	if !ok {
		return ErrTaskNotFound
	}
	if t.Status != from {
		return ErrInvalidState
	}
	t.Status, t.Result, t.Error = to, result, failure
	s.tasks[id] = t
	return nil
}
