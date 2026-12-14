package store

import (
	"context"
	"testing"
)

func TestMemoryTaskStepsClient(t *testing.T) {
	memStore := NewMemoryTaskStepsClient()
	ctx := context.Background()

	item1, err := memStore.AppendNewStep(ctx, TaskStep{
		TaskID:  "task-123",
		Type:    StepThought,
		StepOutput: "Initial step analysis",
	})
	if err != nil {
		t.Fatalf("failed to append item 1: %v", err)
	}

	if item1.StepIndx != 1 {
		t.Errorf("expected step 1, got %d", item1.StepIndx)
	}

	item2, err := memStore.AppendNewStep(ctx, TaskStep{
		TaskID:  "task-123",
		Type:    StepAction,
		StepOutput: "Executed bash command",
	})
	if err != nil {
		t.Fatalf("failed to append item 2: %v", err)
	}

	if item2.StepIndx != 2 {
		t.Errorf("expected step 2, got %d", item2.StepIndx)
	}

	history, err := memStore.GetTaskStepsHistory(ctx, "task-123")
	if err != nil {
		t.Fatalf("failed to get history: %v", err)
	}

	if len(history) != 2 {
		t.Fatalf("expected 2 items, got %d", len(history))
	}
}

func TestMemoryTaskStepsClientResumeFromSnapshot(t *testing.T) {
	memStore := NewMemoryTaskStepsClient()
	ctx := context.Background()

	_, _ = memStore.AppendNewStep(ctx, TaskStep{TaskID: "t1", Type: StepThought, StepOutput: "old step 1"})
	_, _ = memStore.AppendNewStep(ctx, TaskStep{TaskID: "t1", Type: StepAction, StepOutput: "old step 2"})
	_, _ = memStore.AppendNewStep(ctx, TaskStep{TaskID: "t1", Type: StepSystem, StepOutput: "snapshot", IsResumePoint: true})
	_, _ = memStore.AppendNewStep(ctx, TaskStep{TaskID: "t1", Type: StepThought, StepOutput: "new step 4"})

	resumeHistory, err := memStore.GetResumeHistory(ctx, "t1")
	if err != nil {
		t.Fatalf("failed to get resume history: %v", err)
	}
	if len(resumeHistory) != 2 {
		t.Fatalf("expected 2 items from snapshot forward, got %d", len(resumeHistory))
	}
	if !resumeHistory[0].IsResumePoint || resumeHistory[1].StepOutput != "new step 4" {
		t.Fatalf("unexpected resume history: %+v", resumeHistory)
	}
}

func TestMemoryToolCallsClientUniqueKey(t *testing.T) {
	tracker := NewMemoryToolCallsClient()
	ctx := context.Background()

	key := BuildToolCallKey("task-1", 3, "bash:ls")
	existing, acquired, err := tracker.AddOrGetOldToolCall(ctx, key, "task-1", 3, "bash")
	if err != nil || !acquired || existing != nil {
		t.Fatalf("expected first AddOrGetOldToolCall to acquire, got existing=%v acquired=%v err=%v", existing, acquired, err)
	}

	if err := tracker.StoreMetadataToolCallEnds(ctx, key, "completed", "file1\nfile2", ""); err != nil {
		t.Fatalf("StoreMetadataToolCallEnds failed: %v", err)
	}

	existing2, acquired2, err := tracker.AddOrGetOldToolCall(ctx, key, "task-1", 3, "bash")
	if err != nil || acquired2 || existing2 == nil {
		t.Fatalf("expected second AddOrGetOldToolCall to return completed record, got existing=%v acquired=%v err=%v", existing2, acquired2, err)
	}
	if existing2.Status != "completed" || existing2.Output != "file1\nfile2" {
		t.Fatalf("unexpected cached tool call: %+v", existing2)
	}
}
