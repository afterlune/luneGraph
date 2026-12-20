package main

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"

	graph "github.com/afterlune/luneGraph"
	"github.com/afterlune/luneGraph/checkpoint"
)

type storedFile struct {
	Runs map[string]storedRun `json:"runs"`
}

type storedRun struct {
	Header      graph.Header                     `json:"header"`
	HasFinal    bool                             `json:"has_final,omitempty"`
	Final       []byte                           `json:"final,omitempty"`
	Invocations map[string]storedInvocation      `json:"invocations,omitempty"`
	Groups      map[string]graph.ActivationGroup `json:"groups,omitempty"`
}

type storedInvocation struct {
	ID           string                 `json:"id"`
	CallID       string                 `json:"call_id"`
	Node         string                 `json:"node"`
	Status       graph.InvocationStatus `json:"status"`
	GroupID      string                 `json:"group_id,omitempty"`
	ChildGroupID string                 `json:"child_group_id,omitempty"`
	BranchIndex  int                    `json:"branch_index,omitempty"`
	Continuation string                 `json:"continuation,omitempty"`
	Attempt      int                    `json:"attempt,omitempty"`
	WakeAt       time.Time              `json:"wake_at,omitempty"`
	State        []byte                 `json:"state,omitempty"`
}

// fileStore is a minimal stdlib file-backed graph.Store using only public APIs.
type fileStore[S any] struct {
	mu    sync.Mutex
	path  string
	codec checkpoint.StateCodec[S]
	data  storedFile
}

func openFileStore[S any](ctx context.Context, path string, codec checkpoint.StateCodec[S]) (*fileStore[S], error) {
	if err := checkCtx(ctx); err != nil {
		return nil, err
	}
	if codec == nil || strings.TrimSpace(path) == "" {
		return nil, errors.New("checkpoint path and codec are required")
	}
	abs, err := filepath.Abs(path)
	if err != nil {
		return nil, err
	}
	if info, err := os.Stat(filepath.Dir(abs)); err != nil || !info.IsDir() {
		return nil, errors.New("checkpoint parent directory must exist")
	}
	s := &fileStore[S]{path: abs, codec: codec, data: storedFile{Runs: make(map[string]storedRun)}}
	raw, err := os.ReadFile(abs)
	if errors.Is(err, os.ErrNotExist) {
		return s, s.persist(s.data)
	}
	if err != nil {
		return nil, err
	}
	if err := json.Unmarshal(raw, &s.data); err != nil {
		return nil, fmt.Errorf("open store: %w", checkpoint.ErrCorrupt)
	}
	if s.data.Runs == nil {
		s.data.Runs = make(map[string]storedRun)
	}
	return s, nil
}

func (s *fileStore[S]) Close() error { return nil }

func checkCtx(ctx context.Context) error {
	if ctx == nil {
		return errors.New("context must not be nil")
	}
	return ctx.Err()
}

func (s *fileStore[S]) encodeChange(c graph.Change[S]) (hasFinal bool, final []byte, invs []storedInvocation, groups []graph.ActivationGroup, err error) {
	if c.Final != nil {
		hasFinal = true
		if final, err = s.codec.Append(nil, *c.Final); err != nil {
			return false, nil, nil, nil, err
		}
		final = slices.Clone(final)
	}
	for _, v := range c.UpsertInvocations {
		encoded, encErr := s.codec.Append(nil, v.State)
		if encErr != nil {
			return false, nil, nil, nil, encErr
		}
		invs = append(invs, storedInvocation{
			ID: v.ID, CallID: v.CallID, Node: v.Node, Status: v.Status,
			GroupID: v.GroupID, ChildGroupID: v.ChildGroupID, BranchIndex: v.BranchIndex,
			Continuation: v.Continuation, Attempt: v.Attempt, WakeAt: v.WakeAt, State: slices.Clone(encoded),
		})
	}
	for _, g := range c.UpsertGroups {
		g.Branches = slices.Clone(g.Branches)
		groups = append(groups, g)
	}
	return hasFinal, final, invs, groups, nil
}

func (s *fileStore[S]) persist(next storedFile) error {
	data, err := json.Marshal(next)
	if err != nil {
		return err
	}
	f, err := os.CreateTemp(filepath.Dir(s.path), ".durable-*.tmp")
	if err != nil {
		return err
	}
	tmp := f.Name()
	ok := false
	defer func() {
		if !ok {
			_ = f.Close()
			_ = os.Remove(tmp)
		}
	}()
	if _, err := f.Write(data); err != nil {
		return err
	}
	if err := f.Sync(); err != nil {
		return err
	}
	if err := f.Close(); err != nil {
		return err
	}
	if err := os.Rename(tmp, s.path); err != nil {
		return err
	}
	ok = true
	s.data = next
	return nil
}

func (s *fileStore[S]) Create(ctx context.Context, cp graph.Checkpoint[S]) error {
	if err := checkCtx(ctx); err != nil {
		return err
	}
	if err := checkpoint.ValidateCheckpointHeader(cp); err != nil {
		return err
	}
	if cp.Revision != 1 {
		return graph.ErrInvalidCheckpoint
	}
	change := cp.Change()
	if err := checkpoint.ValidateChange(0, change); err != nil {
		return err
	}
	hasFinal, final, invs, groups, err := s.encodeChange(change)
	if err != nil {
		return err
	}
	run := storedRun{Header: change.Header.Clone(), HasFinal: hasFinal, Final: final}
	if len(invs) > 0 {
		run.Invocations = make(map[string]storedInvocation, len(invs))
		for _, v := range invs {
			run.Invocations[v.ID] = v
		}
	}
	if len(groups) > 0 {
		run.Groups = make(map[string]graph.ActivationGroup, len(groups))
		for _, g := range groups {
			run.Groups[g.ID] = g
		}
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, exists := s.data.Runs[cp.RunID]; exists {
		return graph.ErrConflict
	}
	next := storedFile{Runs: maps.Clone(s.data.Runs)}
	next.Runs[cp.RunID] = run
	return s.persist(next)
}

func (s *fileStore[S]) Commit(ctx context.Context, expected uint64, c graph.Change[S]) error {
	if err := checkCtx(ctx); err != nil {
		return err
	}
	if err := checkpoint.ValidateChange(expected, c); err != nil {
		return err
	}
	hasFinal, final, invs, groups, err := s.encodeChange(c)
	if err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	prev, ok := s.data.Runs[c.Header.RunID]
	if !ok || prev.Header.DefinitionID != c.Header.DefinitionID || prev.Header.Revision != expected {
		return graph.ErrConflict
	}
	if err := checkpoint.ValidateAdvance(prev.Header, c.Header); err != nil {
		return err
	}
	run := storedRun{Header: c.Header.Clone(), HasFinal: hasFinal, Final: final}
	if !c.Header.Completed {
		run.Invocations = maps.Clone(prev.Invocations)
		if run.Invocations == nil && len(invs) > 0 {
			run.Invocations = make(map[string]storedInvocation, len(invs))
		}
		for _, id := range c.DeleteInvocations {
			delete(run.Invocations, id)
		}
		for _, v := range invs {
			run.Invocations[v.ID] = v
		}
		run.Groups = maps.Clone(prev.Groups)
		if run.Groups == nil && len(groups) > 0 {
			run.Groups = make(map[string]graph.ActivationGroup, len(groups))
		}
		for _, id := range c.DeleteGroups {
			delete(run.Groups, id)
		}
		for _, g := range groups {
			run.Groups[g.ID] = g
		}
	}
	next := storedFile{Runs: maps.Clone(s.data.Runs)}
	next.Runs[c.Header.RunID] = run
	return s.persist(next)
}

func (s *fileStore[S]) LoadHeader(ctx context.Context, id string) (graph.Header, error) {
	if err := checkCtx(ctx); err != nil {
		return graph.Header{}, err
	}
	s.mu.Lock()
	run, ok := s.data.Runs[id]
	s.mu.Unlock()
	if !ok {
		return graph.Header{}, fmt.Errorf("run %q: %w", id, checkpoint.ErrNotFound)
	}
	return run.Header.Clone(), nil
}

func (s *fileStore[S]) Load(ctx context.Context, id string) (graph.Checkpoint[S], error) {
	if err := checkCtx(ctx); err != nil {
		return graph.Checkpoint[S]{}, err
	}
	s.mu.Lock()
	run, ok := s.data.Runs[id]
	if !ok {
		s.mu.Unlock()
		return graph.Checkpoint[S]{}, fmt.Errorf("run %q: %w", id, checkpoint.ErrNotFound)
	}
	header := run.Header.Clone()
	hasFinal, finalRaw := run.HasFinal, slices.Clone(run.Final)
	rawInvs := make([]storedInvocation, 0, len(run.Invocations))
	for _, v := range run.Invocations {
		v.State = slices.Clone(v.State)
		rawInvs = append(rawInvs, v)
	}
	groups := make([]graph.ActivationGroup, 0, len(run.Groups))
	for _, g := range run.Groups {
		g.Branches = slices.Clone(g.Branches)
		groups = append(groups, g)
	}
	s.mu.Unlock()

	cp := graph.Checkpoint[S]{
		FormatVersion: header.FormatVersion, RunID: header.RunID, DefinitionID: header.DefinitionID,
		Revision: header.Revision, Steps: header.Steps, NextID: header.NextID,
		ScheduleCursor: header.ScheduleCursor, Completed: header.Completed,
		HadLocalFailures: header.HadLocalFailures, Failure: header.Failure,
	}
	if hasFinal {
		final, err := s.codec.Unmarshal(finalRaw)
		if err != nil {
			return graph.Checkpoint[S]{}, err
		}
		cp.Final = &final
	}
	if len(rawInvs) > 0 {
		slices.SortFunc(rawInvs, func(a, b storedInvocation) int { return cmp.Compare(a.ID, b.ID) })
		cp.Invocations = make([]graph.Invocation[S], len(rawInvs))
		for i, v := range rawInvs {
			state, err := s.codec.Unmarshal(v.State)
			if err != nil {
				return graph.Checkpoint[S]{}, err
			}
			cp.Invocations[i] = graph.Invocation[S]{
				ID: v.ID, CallID: v.CallID, Node: v.Node, Status: v.Status,
				GroupID: v.GroupID, ChildGroupID: v.ChildGroupID, BranchIndex: v.BranchIndex,
				Continuation: v.Continuation, Attempt: v.Attempt, WakeAt: v.WakeAt, State: state,
			}
		}
	}
	if len(groups) > 0 {
		slices.SortFunc(groups, func(a, b graph.ActivationGroup) int { return cmp.Compare(a.ID, b.ID) })
		cp.Groups = groups
	}
	return cp, nil
}

func (s *fileStore[S]) Delete(ctx context.Context, id string) error {
	if err := checkCtx(ctx); err != nil {
		return err
	}
	if !checkpoint.ValidName(id) {
		return errors.New("invalid run ID")
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, ok := s.data.Runs[id]; !ok {
		return checkpoint.ErrNotFound
	}
	next := storedFile{Runs: maps.Clone(s.data.Runs)}
	delete(next.Runs, id)
	return s.persist(next)
}
