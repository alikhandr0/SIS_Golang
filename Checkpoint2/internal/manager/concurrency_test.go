package manager

import (
	"errors"
	"fmt"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"Checkpoint1/internal/domain/task"
	"Checkpoint1/internal/parser"
	"Checkpoint1/internal/storage"
)

// Таймауты только прерывают зависший тест; порядок работы задают каналы.
const testTimeout = 5 * time.Second

func waitSignal(t *testing.T, done <-chan struct{}) {
	t.Helper()
	select {
	case <-done:
	case <-time.After(testTimeout):
		t.Fatal("операция не завершилась")
	}
}

func createTask(t *testing.T, m *TaskManager, log string) int {
	t.Helper()
	id, err := m.CreateTask(log)
	if err != nil {
		t.Fatal(err)
	}
	return id
}

func submitTask(t *testing.T, m *TaskManager, id int) {
	t.Helper()
	done := make(chan error, 1)
	go func() { done <- m.SubmitTask(id) }()
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(testTimeout):
		t.Fatal("SubmitTask ждёт завершения обработки")
	}
}

func getTask(t *testing.T, m *TaskManager, id int, status string) *task.Task {
	t.Helper()
	saved, err := m.GetTask(id)
	if err != nil {
		t.Fatal(err)
	}
	if saved.Status != status {
		t.Fatalf("задача %d: ожидали %s, получили %s", id, status, saved.Status)
	}
	return saved
}

func stopManager(t *testing.T, m *TaskManager) {
	t.Helper()
	done := make(chan struct{})
	go func() { m.Shutdown(); close(done) }()
	waitSignal(t, done)
}

func waitStopped(t *testing.T, m *TaskManager) {
	t.Helper()
	deadline := time.NewTimer(testTimeout)
	defer deadline.Stop()
	for {
		m.mu.Lock()
		stopped := m.stopped
		m.mu.Unlock()
		if stopped {
			return
		}
		select {
		case <-deadline.C:
			t.Fatal("менеджер не прекратил приём задач")
		default:
			runtime.Gosched()
		}
	}
}

// Два воркера сообщают о старте и ждут разрешения закончить обработку.
func blockingManager(t *testing.T, capacity int) (*TaskManager, <-chan string, func()) {
	t.Helper()
	started := make(chan string, 200)
	release := make(chan struct{})
	var once sync.Once
	unblock := func() { once.Do(func() { close(release) }) }
	m := newTaskManager(storage.NewMemoryStorage(), 2, capacity, func(raw string) (task.Result, error) {
		started <- raw
		<-release
		return parser.ParseLog(raw)
	})
	t.Cleanup(func() { unblock(); stopManager(t, m) })
	return m, started, unblock
}

func waitStarted(t *testing.T, started <-chan string) string {
	t.Helper()
	select {
	case raw := <-started:
		return raw
	case <-time.After(testTimeout):
		t.Fatal("воркер не начал обработку")
		return ""
	}
}

func TestWorkerPoolOverlapAndFullQueue(t *testing.T) {
	m, started, unblock := blockingManager(t, 1)
	first := createTask(t, m, "[INFO] first")
	second := createTask(t, m, "[ERROR] second")
	third := createTask(t, m, "[WARN] third")
	fourth := createTask(t, m, "[INFO] fourth")
	getTask(t, m, first, task.Pending)

	submitTask(t, m, first)
	waitStarted(t, started)
	submitTask(t, m, second)
	waitStarted(t, started) // Оба парсера работают, ни один ещё не завершился.
	getTask(t, m, first, task.Processing)
	getTask(t, m, second, task.Processing)
	if err := m.SubmitTask(first); !errors.Is(err, ErrInvalidState) {
		t.Fatalf("повторная отправка Processing: %v", err)
	}

	submitTask(t, m, third)
	getTask(t, m, third, task.Queued)
	if err := m.SubmitTask(third); !errors.Is(err, ErrInvalidState) {
		t.Fatalf("повторная отправка Queued: %v", err)
	}
	if err := m.ProcessTask(third); !errors.Is(err, ErrInvalidState) {
		t.Fatalf("синхронный запуск Queued: %v", err)
	}
	if err := m.SubmitTask(fourth); !errors.Is(err, ErrQueueFull) {
		t.Fatalf("ожидали заполненную очередь, получили %v", err)
	}
	getTask(t, m, fourth, task.Pending)
	select {
	case <-started:
		t.Fatal("пул запустил больше двух обработчиков")
	default:
	}
	unblock()
	// Третий запуск подтверждает повторное использование воркера.
	if raw := waitStarted(t, started); raw != "[WARN] third" {
		t.Fatalf("неожиданная задача: %q", raw)
	}
	submitTask(t, m, fourth) // После освобождения очереди повторная попытка допустима.
	stopManager(t, m)
	for _, id := range []int{first, second, third, fourth} {
		getTask(t, m, id, task.Completed)
	}
}

func TestResultsAndProcessingFailures(t *testing.T) {
	m, err := NewTaskManagerWithConfig(storage.NewMemoryStorage(), 2, 20)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { stopManager(t, m) })
	logs := []string{"[INFO] one", "[ERROR] two", "", "bad log", " [WARN] three "}
	ids := make([]int, len(logs))
	for i, log := range logs {
		ids[i] = createTask(t, m, log)
		submitTask(t, m, ids[i])
	}
	stopManager(t, m)
	for i, id := range ids {
		result, parseErr := parser.ParseLog(logs[i])
		status, failure := task.Completed, ""
		if parseErr != nil {
			status, failure = task.Failed, parseErr.Error()
		}
		saved := getTask(t, m, id, status)
		if saved.Result != result || saved.Error != failure || saved.RawLog != logs[i] {
			t.Errorf("задача %d: неверный результат %+v", id, saved)
		}
		if saved.CreatedAt.IsZero() {
			t.Errorf("задача %d: нет времени создания", id)
		}
	}
}

func TestDuplicateSubmissionsAreAtomic(t *testing.T) {
	m, started, unblock := blockingManager(t, 10)
	id := createTask(t, m, "[INFO] once")
	const callers = 32
	start := make(chan struct{})
	results := make(chan error, callers)
	for i := 0; i < callers; i++ {
		go func() { <-start; results <- m.SubmitTask(id) }()
	}
	close(start)
	accepted := 0
	for i := 0; i < callers; i++ {
		select {
		case err := <-results:
			if err == nil {
				accepted++
			} else if !errors.Is(err, ErrInvalidState) {
				t.Fatalf("неожиданная ошибка: %v", err)
			}
		case <-time.After(testTimeout):
			t.Fatal("конкурентная отправка зависла")
		}
	}
	if accepted != 1 {
		t.Fatalf("задачу приняли %d раз", accepted)
	}
	waitStarted(t, started)
	unblock()
	stopManager(t, m)
	getTask(t, m, id, task.Completed)
	select {
	case <-started:
		t.Fatal("задачу обработали повторно")
	default:
	}
}

func TestConcurrentCreationRetrievalAndProcessing(t *testing.T) {
	const count = 100
	m, started, unblock := blockingManager(t, count)
	seed := createTask(t, m, "[INFO] seed")
	submitTask(t, m, seed)
	waitStarted(t, started)
	read := make(chan struct{})
	stopReading := make(chan struct{})
	readerDone := make(chan struct{})
	go func() {
		defer close(readerDone)
		first := true
		for {
			saved, err := m.GetTask(seed)
			if err != nil || saved.ID != seed || saved.RawLog != "[INFO] seed" {
				t.Errorf("некорректное чтение: %+v, %v", saved, err)
				return
			}
			// Меняем копию, а не общие данные.
			saved.Status, saved.Result.Message = "changed", "changed"
			if first {
				close(read)
				first = false
			}
			select {
			case <-stopReading:
				return
			default:
			}
		}
	}()
	t.Cleanup(func() { close(stopReading); waitSignal(t, readerDone) })
	waitSignal(t, read)
	ids := make(chan int, count)
	var creators sync.WaitGroup
	for i := 0; i < count; i++ {
		creators.Add(1)
		go func(i int) {
			defer creators.Done()
			id, err := m.CreateTask(fmt.Sprintf("[INFO] message %d", i))
			if err != nil {
				t.Error(err)
				return
			}
			if err := m.SubmitTask(id); err != nil {
				t.Error(err)
				return
			}
			ids <- id
		}(i)
	}
	creators.Wait()
	close(ids)
	unblock()
	stopManager(t, m)
	seen := map[int]bool{seed: true}
	for id := range ids {
		if seen[id] {
			t.Errorf("повторный ID %d", id)
		}
		seen[id] = true
		saved := getTask(t, m, id, task.Completed)
		expected, _ := parser.ParseLog(saved.RawLog)
		if saved.Result != expected {
			t.Errorf("задача %d получила чужой результат", id)
		}
	}
	if len(seen) != count+1 {
		t.Errorf("сохранено %d задач вместо %d", len(seen), count+1)
	}
	getTask(t, m, seed, task.Completed)
}

func TestShutdownDrainsQueueAndRejectsNewWork(t *testing.T) {
	m, started, unblock := blockingManager(t, 5)
	first := createTask(t, m, "[INFO] first")
	second := createTask(t, m, "[INFO] second")
	queued := createTask(t, m, "[INFO] queued")
	pending := createTask(t, m, "[INFO] pending")
	submitTask(t, m, first)
	waitStarted(t, started)
	submitTask(t, m, second)
	waitStarted(t, started)
	submitTask(t, m, queued)
	done := make(chan struct{})
	go func() { m.Shutdown(); close(done) }()
	waitStopped(t, m)
	if err := m.SubmitTask(pending); !errors.Is(err, ErrStopped) {
		t.Errorf("отправка после остановки: %v", err)
	}
	if _, err := m.CreateTask("[INFO] late"); !errors.Is(err, ErrStopped) {
		t.Errorf("создание после остановки: %v", err)
	}
	if err := m.ProcessTask(pending); !errors.Is(err, ErrStopped) {
		t.Errorf("ProcessTask после остановки: %v", err)
	}
	select {
	case <-done:
		t.Fatal("Shutdown завершился до завершения принятых задач")
	default:
	}
	unblock()
	waitSignal(t, done)
	stopManager(t, m)
	for _, id := range []int{first, second, queued} {
		getTask(t, m, id, task.Completed)
	}
	getTask(t, m, pending, task.Pending)
}

func TestConcurrentSubmitAndShutdown(t *testing.T) {
	const count = 100
	m, err := NewTaskManagerWithConfig(storage.NewMemoryStorage(), 2, count)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { stopManager(t, m) })
	ids := make([]int, count)
	for i := range ids {
		ids[i] = createTask(t, m, fmt.Sprintf("[INFO] task %d", i))
	}
	// Одна принятая задача гарантирует проверку сохранения результатов.
	submitTask(t, m, ids[0])
	accepted := make([]bool, count)
	accepted[0] = true
	start := make(chan struct{})
	var callers sync.WaitGroup
	for i := 1; i < count; i++ {
		callers.Add(1)
		go func(i int) {
			defer callers.Done()
			<-start
			err := m.SubmitTask(ids[i])
			if err == nil {
				accepted[i] = true
			} else if !errors.Is(err, ErrStopped) {
				t.Errorf("SubmitTask: %v", err)
			}
		}(i)
	}
	for i := 0; i < 4; i++ {
		callers.Add(1)
		go func() { defer callers.Done(); <-start; m.Shutdown() }()
	}
	close(start)
	done := make(chan struct{})
	go func() { callers.Wait(); close(done) }()
	waitSignal(t, done)
	for i, id := range ids {
		status := task.Pending
		if accepted[i] {
			status = task.Completed
		}
		saved := getTask(t, m, id, status)
		if accepted[i] && saved.Result.Message != fmt.Sprintf("task %d", i) {
			t.Errorf("потерян результат задачи %d", id)
		}
	}
}

func TestInvalidOperationsAndConfiguration(t *testing.T) {
	for _, config := range [][2]int{{0, 10}, {1, 10}, {2, 0}, {2, -1}} {
		if _, err := NewTaskManagerWithConfig(storage.NewMemoryStorage(), config[0], config[1]); !errors.Is(err, ErrInvalidConfig) {
			t.Errorf("конфигурация %v: %v", config, err)
		}
	}
	m := NewTaskManager(storage.NewMemoryStorage())
	t.Cleanup(func() { stopManager(t, m) })
	if err := m.SubmitTask(999); !errors.Is(err, storage.ErrTaskNotFound) {
		t.Errorf("неизвестная задача: %v", err)
	}
	if _, err := m.GetTask(999); !errors.Is(err, storage.ErrTaskNotFound) {
		t.Errorf("чтение неизвестной задачи: %v", err)
	}
	id := createTask(t, m, "[INFO] completed")
	if err := m.ProcessTask(id); err != nil {
		t.Fatal(err)
	}
	if err := m.SubmitTask(id); !errors.Is(err, ErrInvalidState) {
		t.Errorf("повторная отправка Completed: %v", err)
	}
	bad := createTask(t, m, "invalid")
	if err := m.ProcessTask(bad); !errors.Is(err, parser.ErrInvalidFormat) {
		t.Errorf("ошибка парсинга: %v", err)
	}
	getTask(t, m, bad, task.Failed)
	if err := m.SubmitTask(bad); !errors.Is(err, ErrInvalidState) {
		t.Errorf("повторная отправка Failed: %v", err)
	}
}

func TestShutdownWaitsForSynchronousProcessing(t *testing.T) {
	m, started, unblock := blockingManager(t, 1)
	id := createTask(t, m, "[INFO] direct")
	result := make(chan error, 1)
	go func() { result <- m.ProcessTask(id) }()
	waitStarted(t, started)
	done := make(chan struct{})
	go func() { m.Shutdown(); close(done) }()
	waitStopped(t, m)
	select {
	case <-done:
		t.Fatal("Shutdown не дождался синхронной задачи")
	default:
	}
	unblock()
	waitSignal(t, done)
	select {
	case err := <-result:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(testTimeout):
		t.Fatal("ProcessTask не завершился")
	}
	getTask(t, m, id, task.Completed)
}

func TestWorkersKeepProcessingAfterFailure(t *testing.T) {
	var calls atomic.Int32
	m := newTaskManager(storage.NewMemoryStorage(), 2, 10, func(raw string) (task.Result, error) {
		calls.Add(1)
		return parser.ParseLog(raw)
	})
	t.Cleanup(func() { stopManager(t, m) })
	for i := 0; i < 10; i++ {
		id := createTask(t, m, "invalid")
		submitTask(t, m, id)
	}
	stopManager(t, m)
	if calls.Load() != 10 {
		t.Errorf("воркеры обработали %d задач вместо 10", calls.Load())
	}
}
