package queue

import (
	"errors"
	"testing"
)

func TestCorrectingQueueName(t *testing.T) {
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
		if got := correctingQueueName(tc.input); got != tc.want {
			t.Errorf("correctingQueueName(%q) = %q, want %q", tc.input, got, tc.want)
		}
	}
}

func TestIsRedisFullError(t *testing.T) {
	if isRedisFullError(nil) {
		t.Error("expected false for nil error")
	}
	if !isRedisFullError(errors.New("OOM command not allowed when used memory > 'maxmemory'")) {
		t.Error("expected true for OOM error")
	}
	if isRedisFullError(errors.New("connection refused")) {
		t.Error("expected false for generic connection error")
	}
}
