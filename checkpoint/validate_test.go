package checkpoint_test

import (
	"errors"
	"math"
	"testing"

	graph "github.com/afterlune/luneGraph"
	"github.com/afterlune/luneGraph/checkpoint"
)

func TestValidationHelpers(t *testing.T) {
	if !checkpoint.ValidName("run-1") || checkpoint.ValidName("") || checkpoint.ValidName(" run-1") || checkpoint.ValidName("run-1 ") {
		t.Fatal("ValidName returned unexpected result")
	}
	validCP := graph.Checkpoint[int]{
		FormatVersion: graph.CheckpointFormatVersion,
		RunID:         "run-1",
		DefinitionID:  "def-1",
		Revision:      1,
	}
	if err := checkpoint.ValidateCheckpointHeader(validCP); err != nil {
		t.Fatalf("ValidateCheckpointHeader(valid) = %v", err)
	}
	badCP := validCP
	badCP.Revision = 0
	if err := checkpoint.ValidateCheckpointHeader(badCP); !errors.Is(err, graph.ErrInvalidCheckpoint) {
		t.Fatalf("ValidateCheckpointHeader(bad) = %v", err)
	}

	next := validCP
	next.Revision = 2
	if err := checkpoint.ValidateChange(1, next.Change()); err != nil {
		t.Fatalf("ValidateChange(valid) = %v", err)
	}
	if err := checkpoint.ValidateChange(math.MaxUint64, next.Change()); !errors.Is(err, graph.ErrExecutionLimit) {
		t.Fatalf("ValidateChange(max) = %v", err)
	}
	if err := checkpoint.ValidateChange(2, next.Change()); !errors.Is(err, graph.ErrConflict) {
		t.Fatalf("ValidateChange(conflict) = %v", err)
	}

	before := validCP.Header()
	after := next.Header()
	if err := checkpoint.ValidateAdvance(before, after); err != nil {
		t.Fatalf("ValidateAdvance(valid) = %v", err)
	}
	done := before
	done.Completed = true
	if err := checkpoint.ValidateAdvance(done, after); !errors.Is(err, graph.ErrRunCompleted) {
		t.Fatalf("ValidateAdvance(completed) = %v", err)
	}
	badStep := after
	badStep.Steps = 0
	before.Steps = 1
	if err := checkpoint.ValidateAdvance(before, badStep); !errors.Is(err, graph.ErrInvalidCheckpoint) {
		t.Fatalf("ValidateAdvance(steps) = %v", err)
	}
}
