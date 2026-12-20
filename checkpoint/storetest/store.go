// Package storetest checks the shared contract of checkpoint stores.
package storetest

import (
	"context"
	"errors"
	"math"
	"reflect"
	"testing"

	graph "github.com/afterlune/luneGraph"
	"github.com/afterlune/luneGraph/checkpoint"
)

type State struct {
	Values map[string]int
}

func CloneState(value State) (State, error) {
	copy := State{Values: make(map[string]int, len(value.Values))}
	for key, item := range value.Values {
		copy.Values[key] = item
	}
	return copy, nil
}

// Run applies the same valid-input and conflict guarantees to each Store.
// open must return a fresh store for every subtest and register its cleanup.
func Run(t *testing.T, open func(*testing.T) graph.Store[State]) {
	t.Helper()
	loadHeader(t, open)
	ordering(t, open)
	t.Run("copies", func(t *testing.T) {
		store := open(t)
		ctx := context.Background()
		initial := fixture()
		if err := store.Create(ctx, initial); err != nil {
			t.Fatal(err)
		}
		initial.Invocations[0].State.Values["n"] = 99
		initial.Groups[0].Branches[0].InvocationID = "changed"

		loaded, err := store.Load(ctx, "run")
		if err != nil {
			t.Fatal(err)
		}
		assertFixture(t, loaded, 1)
		loaded.Invocations[0].State.Values["n"] = 88
		loaded.Groups[0].Branches[0].InvocationID = "changed"

		again, err := store.Load(ctx, "run")
		if err != nil {
			t.Fatal(err)
		}
		assertFixture(t, again, 1)
		again.Revision = 2
		again.Invocations[0].State.Values["n"] = 2
		if err := store.Commit(ctx, 1, (again).Change()); err != nil {
			t.Fatal(err)
		}
		again.Invocations[0].State.Values["n"] = 99
		stored, err := store.Load(ctx, "run")
		if err != nil || stored.Revision != 2 || stored.Invocations[0].State.Values["n"] != 2 {
			t.Fatalf("CAS copy = %+v, %v", stored, err)
		}
	})

	t.Run("conflicts", func(t *testing.T) {
		store := open(t)
		ctx := context.Background()
		initial := fixture()
		if _, err := store.Load(ctx, "run"); !errors.Is(err, checkpoint.ErrNotFound) {
			t.Fatalf("missing run = %v", err)
		}
		if err := store.Create(ctx, initial); err != nil {
			t.Fatal(err)
		}
		duplicate := fixture()
		duplicate.Steps = 99
		if err := store.Create(ctx, duplicate); !errors.Is(err, graph.ErrConflict) {
			t.Fatalf("duplicate run = %v", err)
		}
		next := fixture()
		next.Revision = 2
		next.Steps = 1
		if err := store.Commit(ctx, 2, (next).Change()); !errors.Is(err, graph.ErrConflict) {
			t.Fatalf("stale revision = %v", err)
		}
		next.DefinitionID = "other-machine"
		if err := store.Commit(ctx, 1, (next).Change()); !errors.Is(err, graph.ErrConflict) {
			t.Fatalf("wrong machine = %v", err)
		}
		badRebind := next.Change()
		badRebind.ExpectedDefinitionID = "wrong-expected"
		if err := store.Commit(ctx, 1, badRebind); !errors.Is(err, graph.ErrConflict) {
			t.Fatalf("wrong expected definition ID = %v", err)
		}
		invalidRebind := next.Change()
		invalidRebind.ExpectedDefinitionID = " bad "
		if err := store.Commit(ctx, 1, invalidRebind); !errors.Is(err, graph.ErrInvalidCheckpoint) {
			t.Fatalf("invalid expected definition ID = %v", err)
		}
		stored, err := store.Load(ctx, "run")
		if err != nil || stored.Revision != 1 || stored.Steps != 0 {
			t.Fatalf("conflict changed checkpoint = %+v, %v", stored, err)
		}
	})

	t.Run("migration rebind", func(t *testing.T) {
		store := open(t)
		ctx := context.Background()
		initial := fixture()
		if err := store.Create(ctx, initial); err != nil {
			t.Fatal(err)
		}
		next := fixture()
		next.Revision = 2
		next.DefinitionID = "machine-v2"
		c := next.Change()
		c.ExpectedDefinitionID = initial.DefinitionID
		if err := store.Commit(ctx, 1, c); err != nil {
			t.Fatalf("migration rebind commit = %v", err)
		}
		stored, err := store.Load(ctx, "run")
		if err != nil || stored.Revision != 2 || stored.DefinitionID != "machine-v2" {
			t.Fatalf("after rebind = %+v, %v", stored, err)
		}
		header, err := store.LoadHeader(ctx, "run")
		if err != nil || header.Revision != 2 || header.DefinitionID != "machine-v2" {
			t.Fatalf("after rebind header = %+v, %v", header, err)
		}
	})

	t.Run("invalid input", func(t *testing.T) {
		store := open(t)
		ctx := context.Background()
		for _, change := range []func(*graph.Checkpoint[State]){
			func(value *graph.Checkpoint[State]) { value.RunID = "" },
			func(value *graph.Checkpoint[State]) { value.DefinitionID = " other " },
			func(value *graph.Checkpoint[State]) { value.FormatVersion++ },
			func(value *graph.Checkpoint[State]) { value.Revision = 0 },
			func(value *graph.Checkpoint[State]) { value.Revision = 2 },
		} {
			value := fixture()
			change(&value)
			if err := store.Create(ctx, value); !errors.Is(err, graph.ErrInvalidCheckpoint) {
				t.Fatalf("invalid create = %v", err)
			}
		}
		if _, err := store.Load(ctx, "run"); !errors.Is(err, checkpoint.ErrNotFound) {
			t.Fatalf("invalid create wrote run: %v", err)
		}
		if err := store.Create(ctx, fixture()); err != nil {
			t.Fatal(err)
		}
		next := fixture()
		next.Revision = 2
		next.FormatVersion++
		if err := store.Commit(ctx, 1, (next).Change()); !errors.Is(err, graph.ErrInvalidCheckpoint) {
			t.Fatalf("invalid CAS header = %v", err)
		}
		next.FormatVersion = graph.CheckpointFormatVersion
		next.Revision = 3
		if err := store.Commit(ctx, 1, (next).Change()); !errors.Is(err, graph.ErrConflict) {
			t.Fatalf("skipped revision = %v", err)
		}
		next.Revision = math.MaxUint64
		if err := store.Commit(ctx, math.MaxUint64, (next).Change()); !errors.Is(err, graph.ErrExecutionLimit) {
			t.Fatalf("exhausted revision = %v", err)
		}
		stored, err := store.Load(ctx, "run")
		if err != nil || stored.Revision != 1 {
			t.Fatalf("invalid CAS changed checkpoint = %+v, %v", stored, err)
		}
	})
	t.Run("delete", func(t *testing.T) {
		store := open(t)
		ctx := context.Background()
		if err := store.Delete(ctx, "nonexistent"); !errors.Is(err, checkpoint.ErrNotFound) {
			t.Fatalf("delete nonexistent error = %v, want %v", err, checkpoint.ErrNotFound)
		}
		initial := fixture()
		if err := store.Create(ctx, initial); err != nil {
			t.Fatal(err)
		}
		if err := store.Delete(ctx, "run"); err != nil {
			t.Fatalf("delete run error: %v", err)
		}
		if _, err := store.Load(ctx, "run"); !errors.Is(err, checkpoint.ErrNotFound) {
			t.Fatalf("load after delete = %v, want %v", err, checkpoint.ErrNotFound)
		}
		if err := store.Delete(ctx, "run"); !errors.Is(err, checkpoint.ErrNotFound) {
			t.Fatalf("delete already deleted = %v, want %v", err, checkpoint.ErrNotFound)
		}
	})
}

func loadHeader(t *testing.T, open func(*testing.T) graph.Store[State]) {
	t.Helper()
	t.Run("load header", func(t *testing.T) {
		store := open(t)
		ctx := context.Background()
		if _, err := store.LoadHeader(ctx, "missing"); !errors.Is(err, checkpoint.ErrNotFound) {
			t.Fatalf("missing header = %v", err)
		}
		position := fixture()
		if err := store.Create(ctx, position); err != nil {
			t.Fatal(err)
		}
		header, err := store.LoadHeader(ctx, position.RunID)
		if err != nil || !reflect.DeepEqual(header, position.Header()) {
			t.Fatalf("header = %+v, %v; want %+v", header, err, position.Header())
		}
		position.Revision = 2
		position.Steps = 1
		if err := store.Commit(ctx, 1, position.Change()); err != nil {
			t.Fatal(err)
		}
		header, err = store.LoadHeader(ctx, position.RunID)
		if err != nil || header.Revision != 2 || header.Steps != 1 {
			t.Fatalf("committed header = %+v, %v", header, err)
		}

		terminal := graph.Checkpoint[State]{
			FormatVersion: graph.CheckpointFormatVersion,
			RunID:         "terminal",
			DefinitionID:  "machine-v1",
			Revision:      1,
			Completed:     true,
			Failure:       &graph.Failure{Message: "original"},
		}
		if err := store.Create(ctx, terminal); err != nil {
			t.Fatal(err)
		}
		header, err = store.LoadHeader(ctx, terminal.RunID)
		if err != nil || header.Failure == nil || header.Failure.Message != "original" {
			t.Fatalf("terminal header = %+v, %v", header, err)
		}
		header.Failure.Message = "mutated"
		header, err = store.LoadHeader(ctx, terminal.RunID)
		if err != nil || header.Failure == nil || header.Failure.Message != "original" {
			t.Fatalf("header failure mutation escaped into Store: %+v, %v", header, err)
		}

		cancelled, cancel := context.WithCancel(ctx)
		cancel()
		if _, err := store.LoadHeader(cancelled, position.RunID); !errors.Is(err, context.Canceled) {
			t.Fatalf("cancelled header load = %v", err)
		}
	})
}

func ordering(t *testing.T, open func(*testing.T) graph.Store[State]) {
	t.Helper()
	t.Run("canonical load order", func(t *testing.T) {
		store := open(t)
		ctx := context.Background()
		initial := fixture()
		initial.Invocations = []graph.Invocation[State]{
			{ID: "i2", State: State{Values: map[string]int{"n": 2}}},
			{ID: "i10", State: State{Values: map[string]int{"n": 10}}},
			{ID: "i1", State: State{Values: map[string]int{"n": 1}}},
		}
		initial.Groups = []graph.ActivationGroup{
			{ID: "g2", Branches: []graph.ActivationBranch{{InvocationID: "i1"}}},
			{ID: "g10", Branches: []graph.ActivationBranch{{InvocationID: "i2"}}},
			{ID: "g1", Branches: []graph.ActivationBranch{{InvocationID: "i2"}, {InvocationID: "i10"}}},
		}
		if err := store.Create(ctx, initial); err != nil {
			t.Fatal(err)
		}
		assertLoadOrder(t, store, []string{"i1", "i10", "i2"}, []string{"g1", "g10", "g2"})

		next, err := store.Load(ctx, "run")
		if err != nil {
			t.Fatal(err)
		}
		next.Revision = 2
		next.Invocations = append(next.Invocations, graph.Invocation[State]{
			ID: "i0", State: State{Values: map[string]int{"n": 0}},
		})
		next.Groups = append(next.Groups, graph.ActivationGroup{ID: "g0", Branches: []graph.ActivationBranch{{InvocationID: "i10"}, {InvocationID: "i2"}}})
		if err := store.Commit(ctx, 1, next.Change()); err != nil {
			t.Fatal(err)
		}
		assertLoadOrder(t, store, []string{"i0", "i1", "i10", "i2"}, []string{"g0", "g1", "g10", "g2"})
	})
}

func assertLoadOrder(t *testing.T, store graph.Store[State], invocations, groups []string) {
	t.Helper()
	loaded, err := store.Load(context.Background(), "run")
	if err != nil {
		t.Fatal(err)
	}
	if len(loaded.Invocations) != len(invocations) || len(loaded.Groups) != len(groups) {
		t.Fatalf("loaded record counts = %d invocations, %d groups", len(loaded.Invocations), len(loaded.Groups))
	}
	for i, id := range invocations {
		if loaded.Invocations[i].ID != id {
			t.Fatalf("invocation order = %+v, want IDs %v", loaded.Invocations, invocations)
		}
	}
	for i, id := range groups {
		if loaded.Groups[i].ID != id {
			t.Fatalf("group order = %+v, want IDs %v", loaded.Groups, groups)
		}
	}
	for _, group := range loaded.Groups {
		if group.ID == "g1" && (len(group.Branches) != 2 || group.Branches[0].InvocationID != "i2" || group.Branches[1].InvocationID != "i10") {
			t.Fatalf("group child target order changed: %+v", group)
		}
	}
}

func fixture() graph.Checkpoint[State] {
	// Store copy tests populate every reference-bearing field; this is not a
	// resumable runner checkpoint.
	return graph.Checkpoint[State]{
		FormatVersion: graph.CheckpointFormatVersion,
		RunID:         "run",
		DefinitionID:  "machine-v1",
		Revision:      1,

		Invocations:      []graph.Invocation[State]{{ID: "i1", CallID: "c2", State: State{Values: map[string]int{"n": 1}}}},
		Groups:           []graph.ActivationGroup{{ID: "g1", CallID: "c3", Branches: []graph.ActivationBranch{{InvocationID: "i1"}}}},
		HadLocalFailures: true,
	}
}

func assertFixture(t *testing.T, value graph.Checkpoint[State], revision uint64) {
	t.Helper()
	if value.Revision != revision || value.Invocations[0].CallID != "c2" || value.Groups[0].CallID != "c3" || value.Invocations[0].State.Values["n"] != 1 || value.Groups[0].Branches[0].InvocationID != "i1" || !value.HadLocalFailures {
		t.Fatalf("stored checkpoint was mutated: %+v", value)
	}
}
