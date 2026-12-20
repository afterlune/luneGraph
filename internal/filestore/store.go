// Package filestore provides a zero-dependency local file-backed graph.Store
// intended for tests and CLI examples. Applications running in production
// should implement graph.Store for their own database backend.
//
// Each checkpoint file must be accessed through a single physical link:
// case aliases (on Windows) and symlink aliases are canonicalized, but
// hard-link aliases are unsupported because atomic temp-file replacement breaks
// hard links. Cached file state is released when the last open handle closes.
package filestore

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"reflect"
	"runtime"
	"slices"
	"strings"
	"sync"
	"time"

	graph "github.com/afterlune/luneGraph"
	"github.com/afterlune/luneGraph/checkpoint"
)

const fileFormatVersion uint32 = 1

type persistedFile struct {
	FormatVersion uint32                  `json:"format_version"`
	Runs          map[string]persistedRun `json:"runs"`
}

type persistedRun struct {
	Header      graph.Header                     `json:"header"`
	HasFinal    bool                             `json:"has_final,omitempty"`
	Final       []byte                           `json:"final,omitempty"`
	Invocations map[string]persistedInvocation   `json:"invocations,omitempty"`
	Groups      map[string]graph.ActivationGroup `json:"groups,omitempty"`
}

type persistedInvocation struct {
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

type pathEntry struct {
	key  string
	refs int
	mu   sync.Mutex
	data persistedFile
}

var (
	entriesMu sync.Mutex
	entries   = make(map[string]*pathEntry)
)

func acquirePathEntry(key string) *pathEntry {
	entriesMu.Lock()
	defer entriesMu.Unlock()
	e, ok := entries[key]
	if !ok {
		e = &pathEntry{key: key}
		entries[key] = e
	}
	e.refs++
	return e
}

func releasePathEntry(e *pathEntry) {
	if e == nil {
		return
	}
	entriesMu.Lock()
	e.refs--
	last := e.refs == 0
	if last {
		delete(entries, e.key)
	}
	entriesMu.Unlock()
	if last {
		e.mu.Lock()
		e.data = persistedFile{}
		e.mu.Unlock()
	}
}

// Store is a concurrent-safe, local file-backed implementation of graph.Store.
type Store[S any] struct {
	path   string
	codec  checkpoint.StateCodec[S]
	entry  *pathEntry
	mu     sync.Mutex
	wg     sync.WaitGroup
	closed bool
}

func canonicalStorePath(path string) (string, string, error) {
	abs, err := filepath.Abs(path)
	if err != nil {
		return "", "", fmt.Errorf("store path: %w", err)
	}
	parentDir := filepath.Dir(abs)
	parent, err := os.Stat(parentDir)
	if err != nil {
		return "", "", fmt.Errorf("store parent: %w", err)
	}
	if !parent.IsDir() {
		return "", "", errors.New("store parent is not a directory")
	}
	realParent, err := filepath.EvalSymlinks(parentDir)
	if err != nil {
		return "", "", fmt.Errorf("store parent: %w", err)
	}
	canonical := filepath.Join(realParent, filepath.Base(abs))
	info, lstatErr := os.Lstat(canonical)
	if lstatErr == nil {
		if resolved, symErr := filepath.EvalSymlinks(canonical); symErr == nil {
			canonical = resolved
		} else if info.Mode()&os.ModeSymlink != 0 {
			target, readErr := os.Readlink(canonical)
			if readErr != nil {
				return "", "", fmt.Errorf("store path: %w", readErr)
			}
			if !filepath.IsAbs(target) {
				target = filepath.Join(realParent, target)
			}
			targetParent, tpErr := filepath.EvalSymlinks(filepath.Dir(target))
			if tpErr != nil {
				return "", "", fmt.Errorf("store path: %w", tpErr)
			}
			canonical = filepath.Join(targetParent, filepath.Base(target))
		} else {
			return "", "", fmt.Errorf("store path: %w", symErr)
		}
	} else if !errors.Is(lstatErr, os.ErrNotExist) {
		return "", "", fmt.Errorf("store path: %w", lstatErr)
	}
	canonical = filepath.Clean(canonical)
	entryKey := canonical
	if runtime.GOOS == "windows" {
		entryKey = strings.ToLower(entryKey)
	}
	return canonical, entryKey, nil
}

// Open opens or creates a local checkpoint file. Its parent directory must
// already exist. Close the returned Store when it is no longer needed so the
// last handle releases cached file state. Windows case aliases and symlink
// aliases share one lock and cache; hard-link aliases are unsupported because
// atomic temp-file replacement breaks hard links.
func Open[S any](ctx context.Context, path string, codec checkpoint.StateCodec[S]) (*Store[S], error) {
	if err := checkContext(ctx); err != nil {
		return nil, err
	}
	if codec == nil || isNilCodec(codec) {
		return nil, errors.New("checkpoint codec is required")
	}
	if strings.TrimSpace(path) == "" || path == ":memory:" || strings.HasPrefix(path, "file:") {
		return nil, errors.New("store path must name a local file")
	}
	abs, entryKey, err := canonicalStorePath(path)
	if err != nil {
		return nil, err
	}
	entry := acquirePathEntry(entryKey)
	ok := false
	defer func() {
		if !ok {
			releasePathEntry(entry)
		}
	}()
	entry.mu.Lock()
	defer entry.mu.Unlock()
	raw, err := os.ReadFile(abs)
	if err != nil {
		if !errors.Is(err, os.ErrNotExist) {
			return nil, fmt.Errorf("read store: %w", err)
		}
		empty := persistedFile{
			FormatVersion: fileFormatVersion,
			Runs:          make(map[string]persistedRun),
		}
		encoded, marshalErr := json.Marshal(empty)
		if marshalErr != nil {
			return nil, marshalErr
		}
		if writeErr := writeFileAtomic(abs, encoded); writeErr != nil {
			return nil, fmt.Errorf("create store: %w", writeErr)
		}
		entry.data = empty
	} else {
		var loaded persistedFile
		if err := json.Unmarshal(raw, &loaded); err != nil || loaded.FormatVersion != fileFormatVersion {
			return nil, fmt.Errorf("open store: %w", checkpoint.ErrCorrupt)
		}
		if loaded.Runs == nil {
			loaded.Runs = make(map[string]persistedRun)
		}
		entry.data = loaded
	}
	ok = true
	return &Store[S]{path: abs, codec: codec, entry: entry}, nil
}

// Close marks the store handle closed, waits for all in-flight operations on
// this handle to complete, and releases the cached file entry when the last
// open handle for that path closes.
func (s *Store[S]) Close() error {
	if s == nil {
		return nil
	}
	s.mu.Lock()
	wasClosed := s.closed
	s.closed = true
	entry := s.entry
	s.entry = nil
	s.mu.Unlock()
	s.wg.Wait()
	if !wasClosed {
		releasePathEntry(entry)
	}
	return nil
}

func (s *Store[S]) beginOp(ctx context.Context) (*pathEntry, error) {
	if err := checkContext(ctx); err != nil {
		return nil, err
	}
	if s == nil {
		return nil, errors.New("store is nil")
	}
	s.mu.Lock()
	if s.closed || s.entry == nil {
		s.mu.Unlock()
		return nil, errors.New("store is closed")
	}
	entry := s.entry
	s.wg.Add(1)
	s.mu.Unlock()
	return entry, nil
}

func (s *Store[S]) endOp() {
	s.wg.Done()
}

func (s *Store[S]) isClosed() bool {
	s.mu.Lock()
	closed := s.closed
	s.mu.Unlock()
	return closed
}

func checkContext(ctx context.Context) error {
	if ctx == nil {
		return errors.New("context must not be nil")
	}
	return ctx.Err()
}

func isNilCodec[S any](codec checkpoint.StateCodec[S]) bool {
	v := reflect.ValueOf(codec)
	switch v.Kind() {
	case reflect.Chan, reflect.Func, reflect.Interface, reflect.Map, reflect.Pointer, reflect.Slice:
		return v.IsNil()
	default:
		return false
	}
}

func (s *Store[S]) encodeState(value S) ([]byte, error) {
	data, err := s.codec.Append(nil, value)
	if err != nil {
		return nil, err
	}
	return slices.Clone(data), nil
}

func (s *Store[S]) encodeChange(c graph.Change[S]) (hasFinal bool, final []byte, invs []persistedInvocation, groups []graph.ActivationGroup, err error) {
	if c.Final != nil {
		hasFinal = true
		final, err = s.encodeState(*c.Final)
		if err != nil {
			return false, nil, nil, nil, fmt.Errorf("encode final: %w", err)
		}
	}
	if len(c.UpsertInvocations) > 0 {
		invs = make([]persistedInvocation, len(c.UpsertInvocations))
		for i, v := range c.UpsertInvocations {
			encoded, encErr := s.encodeState(v.State)
			if encErr != nil {
				return false, nil, nil, nil, fmt.Errorf("encode invocation %q: %w", v.ID, encErr)
			}
			invs[i] = persistedInvocation{
				ID:           v.ID,
				CallID:       v.CallID,
				Node:         v.Node,
				Status:       v.Status,
				GroupID:      v.GroupID,
				ChildGroupID: v.ChildGroupID,
				BranchIndex:  v.BranchIndex,
				Continuation: v.Continuation,
				Attempt:      v.Attempt,
				WakeAt:       v.WakeAt,
				State:        encoded,
			}
		}
	}
	if len(c.UpsertGroups) > 0 {
		groups = make([]graph.ActivationGroup, len(c.UpsertGroups))
		for i, g := range c.UpsertGroups {
			g.Branches = slices.Clone(g.Branches)
			groups[i] = g
		}
	}
	return hasFinal, final, invs, groups, nil
}

func (s *Store[S]) persist(entry *pathEntry, next persistedFile) error {
	encoded, err := json.Marshal(next)
	if err != nil {
		return err
	}
	if err := writeFileAtomic(s.path, encoded); err != nil {
		return err
	}
	entry.data = next
	return nil
}

func writeFileAtomic(path string, data []byte) error {
	f, err := os.CreateTemp(filepath.Dir(path), ".lunegraph-*.tmp")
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
	if err := os.Rename(tmp, path); err != nil {
		return err
	}
	ok = true
	return nil
}

func (s *Store[S]) Create(ctx context.Context, value graph.Checkpoint[S]) error {
	entry, err := s.beginOp(ctx)
	if err != nil {
		return err
	}
	defer s.endOp()
	if err := checkpoint.ValidateCheckpointHeader(value); err != nil {
		return err
	}
	if value.Revision != 1 {
		return graph.ErrInvalidCheckpoint
	}
	change := value.Change()
	if err := checkpoint.ValidateChange(0, change); err != nil {
		return err
	}
	hasFinal, final, invs, groups, err := s.encodeChange(change)
	if err != nil {
		return err
	}
	run := persistedRun{
		Header:   change.Header.Clone(),
		HasFinal: hasFinal,
		Final:    final,
	}
	if len(invs) > 0 {
		run.Invocations = make(map[string]persistedInvocation, len(invs))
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
	entry.mu.Lock()
	defer entry.mu.Unlock()
	if s.isClosed() {
		return errors.New("store is closed")
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if _, exists := entry.data.Runs[value.RunID]; exists {
		return graph.ErrConflict
	}
	next := persistedFile{
		FormatVersion: fileFormatVersion,
		Runs:          maps.Clone(entry.data.Runs),
	}
	next.Runs[value.RunID] = run
	return s.persist(entry, next)
}

func (s *Store[S]) Commit(ctx context.Context, expected uint64, c graph.Change[S]) error {
	entry, err := s.beginOp(ctx)
	if err != nil {
		return err
	}
	defer s.endOp()
	if err := checkpoint.ValidateChange(expected, c); err != nil {
		return err
	}
	hasFinal, final, invs, groups, err := s.encodeChange(c)
	if err != nil {
		return err
	}
	entry.mu.Lock()
	defer entry.mu.Unlock()
	if s.isClosed() {
		return errors.New("store is closed")
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	prev, ok := entry.data.Runs[c.Header.RunID]
	if !ok || prev.Header.Revision != expected {
		return graph.ErrConflict
	}
	if err := checkpoint.ValidateAdvance(prev.Header, c); err != nil {
		return err
	}
	run := persistedRun{
		Header:   c.Header.Clone(),
		HasFinal: hasFinal,
		Final:    final,
	}
	if !c.Header.Completed {
		run.Invocations = maps.Clone(prev.Invocations)
		if run.Invocations == nil && len(invs) > 0 {
			run.Invocations = make(map[string]persistedInvocation, len(invs))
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
	next := persistedFile{
		FormatVersion: fileFormatVersion,
		Runs:          maps.Clone(entry.data.Runs),
	}
	next.Runs[c.Header.RunID] = run
	return s.persist(entry, next)
}

func (s *Store[S]) LoadHeader(ctx context.Context, id string) (graph.Header, error) {
	entry, err := s.beginOp(ctx)
	if err != nil {
		return graph.Header{}, err
	}
	defer s.endOp()
	entry.mu.Lock()
	if s.isClosed() {
		entry.mu.Unlock()
		return graph.Header{}, errors.New("store is closed")
	}
	run, ok := entry.data.Runs[id]
	entry.mu.Unlock()
	if !ok {
		return graph.Header{}, fmt.Errorf("run %q: %w", id, checkpoint.ErrNotFound)
	}
	return run.Header.Clone(), nil
}

func (s *Store[S]) Load(ctx context.Context, id string) (graph.Checkpoint[S], error) {
	entry, err := s.beginOp(ctx)
	if err != nil {
		return graph.Checkpoint[S]{}, err
	}
	defer s.endOp()
	entry.mu.Lock()
	if s.isClosed() {
		entry.mu.Unlock()
		return graph.Checkpoint[S]{}, errors.New("store is closed")
	}
	run, ok := entry.data.Runs[id]
	if !ok {
		entry.mu.Unlock()
		return graph.Checkpoint[S]{}, fmt.Errorf("run %q: %w", id, checkpoint.ErrNotFound)
	}
	header := run.Header.Clone()
	hasFinal := run.HasFinal
	finalRaw := slices.Clone(run.Final)
	rawInvs := make([]persistedInvocation, 0, len(run.Invocations))
	for _, v := range run.Invocations {
		v.State = slices.Clone(v.State)
		rawInvs = append(rawInvs, v)
	}
	groups := make([]graph.ActivationGroup, 0, len(run.Groups))
	for _, g := range run.Groups {
		g.Branches = slices.Clone(g.Branches)
		groups = append(groups, g)
	}
	entry.mu.Unlock()

	cp := graph.Checkpoint[S]{
		FormatVersion:    header.FormatVersion,
		RunID:            header.RunID,
		DefinitionID:     header.DefinitionID,
		Revision:         header.Revision,
		Steps:            header.Steps,
		NextID:           header.NextID,
		ScheduleCursor:   header.ScheduleCursor,
		Completed:        header.Completed,
		HadLocalFailures: header.HadLocalFailures,
		Failure:          header.Failure,
		Groups:           groups,
	}
	if hasFinal {
		final, err := s.codec.Unmarshal(finalRaw)
		if err != nil {
			return graph.Checkpoint[S]{}, fmt.Errorf("decode final: %w", err)
		}
		cp.Final = &final
	}
	if len(rawInvs) > 0 {
		slices.SortFunc(rawInvs, func(a, b persistedInvocation) int {
			return cmp.Compare(a.ID, b.ID)
		})
		cp.Invocations = make([]graph.Invocation[S], len(rawInvs))
		for i, v := range rawInvs {
			state, err := s.codec.Unmarshal(v.State)
			if err != nil {
				return graph.Checkpoint[S]{}, fmt.Errorf("decode invocation %q: %w", v.ID, err)
			}
			cp.Invocations[i] = graph.Invocation[S]{
				ID:           v.ID,
				CallID:       v.CallID,
				Node:         v.Node,
				Status:       v.Status,
				GroupID:      v.GroupID,
				ChildGroupID: v.ChildGroupID,
				BranchIndex:  v.BranchIndex,
				Continuation: v.Continuation,
				Attempt:      v.Attempt,
				WakeAt:       v.WakeAt,
				State:        state,
			}
		}
	}
	if len(cp.Groups) > 0 {
		slices.SortFunc(cp.Groups, func(a, b graph.ActivationGroup) int {
			return cmp.Compare(a.ID, b.ID)
		})
	} else {
		cp.Groups = nil
	}
	return cp, nil
}

func (s *Store[S]) Delete(ctx context.Context, id string) error {
	entry, err := s.beginOp(ctx)
	if err != nil {
		return err
	}
	defer s.endOp()
	if !checkpoint.ValidName(id) {
		return errors.New("invalid run ID")
	}
	entry.mu.Lock()
	defer entry.mu.Unlock()
	if s.isClosed() {
		return errors.New("store is closed")
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if _, ok := entry.data.Runs[id]; !ok {
		return checkpoint.ErrNotFound
	}
	next := persistedFile{
		FormatVersion: fileFormatVersion,
		Runs:          maps.Clone(entry.data.Runs),
	}
	delete(next.Runs, id)
	return s.persist(entry, next)
}

var _ graph.Store[int] = (*Store[int])(nil)
