package parser

import (
	"context"
	"errors"
	"testing"
	"time"

	"Checkpoint1/internal/domain/task"
)

func TestParseLogContextCancellation(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	result, err := ParseLogContext(ctx, "[INFO] canceled")
	if !errors.Is(err, context.Canceled) || result != (task.Result{}) {
		t.Fatalf("wrong cancellation result: %+v, %v", result, err)
	}
	ctx, cancel = context.WithDeadline(context.Background(), time.Now().Add(-time.Second))
	defer cancel()
	result, err = ParseLogContext(ctx, "[INFO] expired")
	if !errors.Is(err, context.DeadlineExceeded) || result != (task.Result{}) {
		t.Fatalf("wrong deadline result: %+v, %v", result, err)
	}
}

func TestValidateLogRejectsMissingParts(t *testing.T) {
	for _, input := range []string{"[] message", "[ ] message", "[INFO]", "[INFO]   "} {
		if err := ValidateLog(input); !errors.Is(err, ErrInvalidFormat) {
			t.Errorf("accepted %q: %v", input, err)
		}
	}
}
