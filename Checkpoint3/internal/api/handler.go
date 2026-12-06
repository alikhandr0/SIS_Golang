package api

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"mime"
	"net/http"
	"strconv"

	"Checkpoint1/internal/manager"
	"Checkpoint1/internal/parser"
	"Checkpoint1/internal/storage"
)

const MaxBodyBytes = 64 * 1024

type Handler struct {
	manager *manager.TaskManager
}

func NewHandler(m *manager.TaskManager) http.Handler {
	h := &Handler{manager: m}
	mux := http.NewServeMux()
	mux.HandleFunc("POST /tasks", h.createTask)
	mux.HandleFunc("GET /tasks/{id}", h.getTask)
	return mux
}

func writeJSON(w http.ResponseWriter, status int, value any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(value)
}

func writeError(w http.ResponseWriter, status int, message string) {
	writeJSON(w, status, map[string]string{"error": message})
}

func (h *Handler) createTask(w http.ResponseWriter, r *http.Request) {
	mediaType, _, err := mime.ParseMediaType(r.Header.Get("Content-Type"))
	if err != nil || mediaType != "application/json" {
		writeError(w, http.StatusUnsupportedMediaType, "Content-Type must be application/json")
		return
	}
	r.Body = http.MaxBytesReader(w, r.Body, MaxBodyBytes)
	defer r.Body.Close()
	var input struct {
		RawLog string `json:"raw_log"`
	}
	decoder := json.NewDecoder(r.Body)
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&input); err != nil {
		var tooLarge *http.MaxBytesError
		if errors.As(err, &tooLarge) {
			writeError(w, http.StatusRequestEntityTooLarge, "request body exceeds 64 KiB")
		} else {
			writeError(w, http.StatusBadRequest, "invalid JSON request")
		}
		return
	}

	if err := decoder.Decode(&struct{}{}); err != io.EOF {
		var tooLarge *http.MaxBytesError
		if errors.As(err, &tooLarge) {
			writeError(w, http.StatusRequestEntityTooLarge, "request body exceeds 64 KiB")
		} else {
			writeError(w, http.StatusBadRequest, "request must contain one JSON object")
		}
		return
	}
	if err := parser.ValidateLog(input.RawLog); err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	saved, err := h.manager.CreateAndSubmit(r.Context(), input.RawLog)
	if err != nil {
		switch {
		case errors.Is(err, manager.ErrQueueFull), errors.Is(err, manager.ErrStopped):
			w.Header().Set("Retry-After", "1")
			writeError(w, http.StatusServiceUnavailable, err.Error())
		case errors.Is(err, context.Canceled):
			writeError(w, http.StatusRequestTimeout, err.Error())
		case errors.Is(err, context.DeadlineExceeded):
			writeError(w, http.StatusGatewayTimeout, err.Error())
		default:
			writeError(w, http.StatusInternalServerError, "could not create task")
		}
		return
	}
	w.Header().Set("Location", "/tasks/"+strconv.Itoa(saved.ID))
	writeJSON(w, http.StatusAccepted, struct {
		ID     int    `json:"id"`
		Status string `json:"status"`
	}{ID: saved.ID, Status: saved.Status})
}

func (h *Handler) getTask(w http.ResponseWriter, r *http.Request) {
	id, err := strconv.Atoi(r.PathValue("id"))
	if err != nil || id < 1 {
		writeError(w, http.StatusBadRequest, "task ID must be a positive integer")
		return
	}
	saved, err := h.manager.GetTask(id)
	if err != nil {
		if errors.Is(err, storage.ErrTaskNotFound) {
			writeError(w, http.StatusNotFound, err.Error())
		} else {
			writeError(w, http.StatusInternalServerError, "could not retrieve task")
		}
		return
	}
	writeJSON(w, http.StatusOK, saved)
}
