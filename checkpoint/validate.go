package checkpoint

import (
	graph "github.com/afterlune/luneGraph"
	"github.com/afterlune/luneGraph/internal/model"
)

// ValidateCheckpointHeader checks the identity, format version, and revision
// fields shared by all Store writes.
func ValidateCheckpointHeader[S any](value graph.Checkpoint[S]) error {
	return model.ValidateCheckpointHeader(value)
}

// ValidateChange checks a delta submission without scanning unchanged records.
func ValidateChange[S any](expected uint64, c graph.Change[S]) error {
	return model.ValidateChange(expected, c)
}

// ValidateAdvance checks that c is a valid single-revision advance from before.
// When c.ExpectedDefinitionID is set, it authorizes an atomic DefinitionID
// rebinding from that prior DefinitionID.
func ValidateAdvance[S any](before graph.Header, c graph.Change[S]) error {
	return model.ValidateAdvance(before, c)
}

// ValidName reports whether name is non-empty and has no surrounding whitespace.
func ValidName(name string) bool {
	return model.ValidName(name)
}
