package task

import "time"

const (
	Pending    = "PENDING"
	Queued     = "QUEUED"
	Processing = "PROCESSING"
	Completed  = "COMPLETED"
	Failed     = "FAILED"
)

// Task is a value snapshot with no shared pointers or slices.
type Task struct {
	ID        int
	Status    string
	RawLog    string
	CreatedAt time.Time
	Result    Result
	Error     string
}

type Result struct {
	Level   string
	Message string
}
