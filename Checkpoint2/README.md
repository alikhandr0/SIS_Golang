# Log Parser System (Checkpoint 2)

A Go log parser that extends Checkpoint 1 with concurrent task processing using a worker pool.

## Architecture

- **Domain**: Contains task models, results, and lifecycle constants.
- **Storage**: Stores tasks in memory. An `RWMutex` protects IDs, task states, and results. Retrieval returns copies.
- **Parser**: Validates log strings and extracts the level and message.
- **Manager**: Creates tasks, manages the queue, and runs workers.

## Task Lifecycle

`PENDING → QUEUED → PROCESSING → COMPLETED / FAILED`

Successful tasks store their parsing results. Failed tasks store an error message.
Duplicate submissions return `ErrInvalidState`.
The original synchronous `ProcessTask` method is also available.

## Concurrent Processing

- `CreateTask` creates a task; `SubmitTask` queues its ID without waiting for processing.
- **2 workers** consume tasks from a buffered channel with a capacity of **10**.
- A full queue returns `ErrQueueFull`; the task remains `PENDING` for a later retry.
- State checks and updates are atomic. Parsing runs without holding locks.
- `Shutdown` rejects new work, closes the queue, finishes accepted tasks, and waits for workers using a `WaitGroup`. Repeated shutdown calls are safe.

## How to run

From the repository root:

```bash
cd Checkpoint2
go run main.go
```

Run checks and tests:

```bash
gofmt -l .
go vet ./...
go test ./...
go test -race ./...
```

On Windows, race detection requires `CGO_ENABLED=1` and a C compiler.
