package queue

import (
	"errors"
	"testing"
)

func TestNormalizeQueue(t *testing.T) {
	tests := []struct {
		input string
		want  string
	}{
		{QueueInteractiveResume, QueueInteractiveResume},
		{QueueStandardRun, QueueStandardRun},
		{QueueEvalBatch, QueueEvalBatch},
		{"", QueueStandardRun},
		{"unknown", QueueStandardRun},
	}

	for _, tc := range tests {
		if got := normalizeQueue(tc.input); got != tc.want {
			t.Errorf("normalizeQueue(%q) = %q, want %q", tc.input, got, tc.want)
		}
	}
}

func TestIsRedisSaturatedError(t *testing.T) {
	if isRedisSaturatedError(nil) {
		t.Error("expected false for nil error")
	}
	if !isRedisSaturatedError(errors.New("OOM command not allowed when used memory > 'maxmemory'")) {
		t.Error("expected true for OOM error")
	}
	if isRedisSaturatedError(errors.New("connection refused")) {
		t.Error("expected false for generic connection error")
	}
}
