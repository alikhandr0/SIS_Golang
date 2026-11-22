package main

import (
	"Checkpoint1/internal/manager"
	"Checkpoint1/internal/storage"
	"fmt"
)

func main() {
	m := manager.NewTaskManager(storage.NewMemoryStorage())
	defer m.Shutdown()
	fmt.Printf("Log parser: %d workers, queue capacity %d\n", manager.DefaultWorkers, manager.DefaultQueueCapacity)
	logs := []string{
		"[ERROR] database connection lost",
		"[INFO] server started successfully",
		"[WARN] disk space is low",
		"INFO missing brackets",
	}
	var ids []int
	for _, rawLog := range logs {
		id, err := m.CreateTask(rawLog)
		if err != nil {
			fmt.Println("Create error:", err)
			return
		}
		if err := m.SubmitTask(id); err != nil {
			fmt.Printf("Submit task %d: %v\n", id, err)
			return
		}
		ids = append(ids, id)
		fmt.Printf("Accepted task %d\n", id)
	}
	// Workers finish every accepted task before this returns.
	m.Shutdown()
	for _, id := range ids {
		t, err := m.GetTask(id)
		if err != nil {
			fmt.Println("Read error:", err)
			continue
		}
		fmt.Printf("Task %d: %s | level=%s | message=%s | error=%s\n", t.ID, t.Status, t.Result.Level, t.Result.Message, t.Error)
	}
}
