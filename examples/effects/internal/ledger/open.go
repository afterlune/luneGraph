// Package ledger demonstrates application-owned transactional effect receipts.
// It is an example, not a graph persistence implementation.
package ledger

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
)

type receiptRecord struct {
	Namespace string `json:"namespace"`
	Delta     int64  `json:"delta"`
	Value     int64  `json:"value"`
}

type ledgerData struct {
	Counters map[string]int64         `json:"counters"`
	Receipts map[string]receiptRecord `json:"receipts"`
}

type pathEntry struct {
	mu   sync.Mutex
	data ledgerData
}

var (
	entriesMu sync.Mutex
	entries   = make(map[string]*pathEntry)
)

func getPathEntry(absPath string) *pathEntry {
	entriesMu.Lock()
	defer entriesMu.Unlock()
	e, ok := entries[absPath]
	if !ok {
		e = &pathEntry{}
		entries[absPath] = e
	}
	return e
}

type Ledger struct {
	path        string
	entry       *pathEntry
	beforeWrite func() error
}

// Open opens a local effect ledger file. Its parent directory must exist.
func Open(ctx context.Context, path string) (*Ledger, error) {
	if ctx == nil {
		return nil, errors.New("context must not be nil")
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if strings.TrimSpace(path) == "" || path == ":memory:" || strings.HasPrefix(path, "file:") {
		return nil, errors.New("ledger requires a local file path")
	}
	abs, err := filepath.Abs(path)
	if err != nil {
		return nil, err
	}
	parent, err := os.Stat(filepath.Dir(abs))
	if err != nil {
		return nil, err
	}
	if !parent.IsDir() {
		return nil, errors.New("ledger parent is not a directory")
	}
	entry := getPathEntry(abs)
	entry.mu.Lock()
	defer entry.mu.Unlock()
	raw, err := os.ReadFile(abs)
	if err != nil {
		if !errors.Is(err, os.ErrNotExist) {
			return nil, err
		}
		empty := ledgerData{
			Counters: make(map[string]int64),
			Receipts: make(map[string]receiptRecord),
		}
		encoded, marshalErr := json.Marshal(empty)
		if marshalErr != nil {
			return nil, marshalErr
		}
		if writeErr := writeFileAtomic(abs, encoded); writeErr != nil {
			return nil, writeErr
		}
		entry.data = empty
	} else {
		var loaded ledgerData
		if err := json.Unmarshal(raw, &loaded); err != nil {
			return nil, fmt.Errorf("open ledger: %w", err)
		}
		if loaded.Counters == nil {
			loaded.Counters = make(map[string]int64)
		}
		if loaded.Receipts == nil {
			loaded.Receipts = make(map[string]receiptRecord)
		}
		entry.data = loaded
	}
	return &Ledger{path: abs, entry: entry}, nil
}

func (l *Ledger) Close() error { return nil }

func writeFileAtomic(path string, data []byte) error {
	f, err := os.CreateTemp(filepath.Dir(path), ".lunegraph-ledger-*.tmp")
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
