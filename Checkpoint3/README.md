# Log Parser System (Checkpoint 3)

A Go log parser with an HTTP API, a worker pool, context timeouts, and graceful shutdown. It continues the same module and processing logic from Checkpoints 1 and 2.

## Architecture

- **Domain**: Task data, results, and states.
- **Storage**: In-memory tasks protected by an `RWMutex`; retrieval returns copies.
- **Parser**: Validates logs and extracts their level and message.
- **Manager**: Runs 2 workers and a buffered queue for 10 waiting tasks.
- **API**: HTTP handlers and server shutdown using `net/http`.

## How to run

From the repository root:

```powershell
cd Checkpoint3
go run .
```

The server listens on `http://127.0.0.1:8080`. Keep this terminal open and use a second terminal for requests.

Build an executable:

```powershell
go build -o logparser.exe .
.\logparser.exe
```

## HTTP API

Create and submit a task:

```powershell
$task = Invoke-RestMethod -Method Post -Uri "http://127.0.0.1:8080/tasks" -ContentType "application/json" -Body '{"raw_log":"[INFO] server started"}'
$task
```

Returns `202 Accepted` with the ID and current state:

```json
{"id":1,"status":"QUEUED"}
```

A fast task may already be `PROCESSING` or `COMPLETED` when the response is created.

Retrieve its state and result:

```powershell
Invoke-RestMethod -Uri "http://127.0.0.1:8080/tasks/$($task.id)" | ConvertTo-Json
```

The response contains `id`, `status`, `raw_log`, `created_at`, `result`, and an `error` when processing fails. A completed result looks like:

```json
{"level":"INFO","message":"server started"}
```

| Status | Meaning |
|---|---|
| 400 | Invalid JSON, log format, or task ID |
| 404 | Task does not exist |
| 405 | Unsupported HTTP method |
| 408 / 504 | Request canceled / admission deadline expired |
| 413 / 415 | Body exceeds 64 KiB / Content-Type is not application/json |
| 503 | Queue is full or shutdown has begun |

Logs must contain a nonempty level in brackets and a nonempty message. Unknown JSON fields and multiple JSON objects are rejected.

## Processing and contexts

`PENDING → QUEUED → PROCESSING → COMPLETED / FAILED`

Handlers validate input and submit IDs to the existing queue; workers extract results asynchronously. A full queue rejects the HTTP request without creating an orphan task. Duplicate submissions through the manager return `ErrInvalidState`.

Each task has a 5-second processing timeout starting when a worker begins processing. The parser checks its context, and canceled or expired processing records `FAILED` with an error. Accepted tasks use the manager's context, so finishing or canceling an HTTP request does not cancel background work.

The original `CreateTask`, `SubmitTask`, and synchronous `ProcessTask` methods remain available. `NewTaskManagerWithTimeout` configures worker count, queue capacity, and processing timeout.

## Shutdown

Press `Ctrl+C` in the server terminal. New admissions stop, the HTTP server shuts down, and workers drain accepted tasks. A `WaitGroup` tracks termination.

Shutdown has a 10-second deadline. If it expires, active HTTP connections are closed, task contexts are canceled, and the error is reported. Completion of all accepted tasks is not guaranteed after the deadline.

## Tests

```powershell
gofmt -l .
go vet ./...
go test ./...
go test -race ./...
```

Tests cover previous behavior, HTTP requests and errors, concurrent requests, queue capacity, request lifetime, processing deadlines, cancellation, and normal or timed-out shutdown. Channels coordinate tests without arbitrary sleeps.

On Windows, race detection needs CGO and a C compiler. If the portable compiler from Checkpoint 2 remains in the repository's `work/toolchain` folder, run from `Checkpoint3`:

```powershell
$compiler = Get-ChildItem ..\work\toolchain -Filter clang.exe -Recurse | Select-Object -First 1
$env:CGO_ENABLED = "1"
$env:CC = $compiler.FullName
$env:PATH = $compiler.DirectoryName + ";" + $env:PATH
go test -race ./...
```

The module is still named `Checkpoint1`, so that name in imports and test output is expected.