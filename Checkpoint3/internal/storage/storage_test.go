package storage

import (
	"errors"
	"sync"
	"testing"

	"Checkpoint1/internal/domain/task"
)

func TestStorageReturnsIndependentCopies(t *testing.T) {
	s := NewMemoryStorage()
	original := &task.Task{Status: task.Pending, RawLog: "[INFO] original"}
	if err := s.Save(original); err != nil {
		t.Fatal(err)
	}
	original.RawLog = "changed"
	copy, err := s.GetByID(original.ID)
	if err != nil {
		t.Fatal(err)
	}
	if copy.RawLog != "[INFO] original" {
		t.Fatal("Save сохранил общий указатель")
	}
	copy.Status = task.Completed
	copy.Result.Message = "changed"
	saved, err := s.GetByID(original.ID)
	if err != nil {
		t.Fatal(err)
	}
	if saved.Status != task.Pending || saved.Result != (task.Result{}) {
		t.Fatal("изменение копии изменило общие данные")
	}
}

func TestTransitionIsAtomic(t *testing.T) {
	s := NewMemoryStorage()
	taskValue := &task.Task{Status: task.Pending}
	if err := s.Save(taskValue); err != nil {
		t.Fatal(err)
	}
	const count = 20
	results := make(chan error, count)
	var callers sync.WaitGroup
	for i := 0; i < count; i++ {
		callers.Add(1)
		go func() {
			defer callers.Done()
			results <- s.Transition(taskValue.ID, task.Pending, task.Queued, task.Result{}, "")
		}()
	}
	callers.Wait()
	close(results)
	successes := 0
	for err := range results {
		if err == nil {
			successes++
		} else if !errors.Is(err, ErrInvalidState) {
			t.Fatal(err)
		}
	}
	if successes != 1 {
		t.Fatalf("переход выполнился %d раз вместо 1", successes)
	}
	if err := s.Transition(999, task.Pending, task.Queued, task.Result{}, ""); !errors.Is(err, ErrTaskNotFound) {
		t.Fatalf("неизвестный ID: %v", err)
	}
}
