package task

import "time"

const (
	Pending    = "PENDING"
	Queued     = "QUEUED"
	Processing = "PROCESSING"
	Completed  = "COMPLETED"
	Failed     = "FAILED"
)

type Task struct {
	ID        int       `json:"id"`
	Status    string    `json:"status"`
	RawLog    string    `json:"raw_log"`
	CreatedAt time.Time `json:"created_at"`
	Result    Result    `json:"result"`
	Error     string    `json:"error,omitempty"`
}

type Result struct {
	Level   string `json:"level"`
	Message string `json:"message"`
}
