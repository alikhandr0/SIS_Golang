package parser

import (
	"context"
	"errors"
	"strings"

	"Checkpoint1/internal/domain/task"
)

var ErrEmptyLog = errors.New("log is empty")
var ErrInvalidFormat = errors.New("invalid log format")

func ValidateLog(rawLog string) error {
	rawLog = strings.TrimSpace(rawLog)
	if rawLog == "" {
		return ErrEmptyLog
	}
	end := strings.Index(rawLog, "]")
	if !strings.HasPrefix(rawLog, "[") || end == -1 {
		return ErrInvalidFormat
	}
	if strings.TrimSpace(rawLog[1:end]) == "" || strings.TrimSpace(rawLog[end+1:]) == "" {
		return ErrInvalidFormat
	}
	return nil
}

func ParseLog(rawLog string) (task.Result, error) {
	return ParseLogContext(context.Background(), rawLog)
}

func ParseLogContext(ctx context.Context, rawLog string) (task.Result, error) {
	if err := ctx.Err(); err != nil {
		return task.Result{}, err
	}
	if err := ValidateLog(rawLog); err != nil {
		return task.Result{}, err
	}
	if err := ctx.Err(); err != nil {
		return task.Result{}, err
	}
	rawLog = strings.TrimSpace(rawLog)
	end := strings.Index(rawLog, "]")
	result := task.Result{
		Level:   rawLog[1:end],
		Message: strings.TrimSpace(rawLog[end+1:]),
	}
	if err := ctx.Err(); err != nil {
		return task.Result{}, err
	}
	return result, nil
}
