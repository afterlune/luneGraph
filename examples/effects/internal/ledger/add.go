package ledger

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"math"
)

var ErrRequestMismatch = errors.New("receipt key reused with a different increment")

type Key struct{ Namespace, RunID, CallID string }

func receiptKey(key Key) string {
	data, _ := json.Marshal([3]string{key.Namespace, key.RunID, key.CallID})
	return string(data)
}

// Add atomically increments a namespace's counter and saves the original result.
// Replay returns that result even if other requests have advanced the counter.
// The namespace versions this application's operation and request semantics.
func (l *Ledger) Add(ctx context.Context, key Key, delta int64) (int64, error) {
	if ctx == nil {
		return 0, errors.New("context must not be nil")
	}
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	if key.Namespace == "" || key.RunID == "" || key.CallID == "" {
		return 0, errors.New("namespace, run ID and call ID are required")
	}
	id := receiptKey(key)
	l.entry.mu.Lock()
	defer l.entry.mu.Unlock()
	if existing, ok := l.entry.data.Receipts[id]; ok {
		if existing.Delta != delta {
			return 0, fmt.Errorf("%w: %s/%s/%s", ErrRequestMismatch, key.Namespace, key.RunID, key.CallID)
		}
		return existing.Value, nil
	}
	value := l.entry.data.Counters[key.Namespace]
	if (delta > 0 && value > math.MaxInt64-delta) || (delta < 0 && value < math.MinInt64-delta) {
		return 0, errors.New("counter overflow")
	}
	value += delta
	next := ledgerData{
		Counters: maps.Clone(l.entry.data.Counters),
		Receipts: maps.Clone(l.entry.data.Receipts),
	}
	next.Counters[key.Namespace] = value
	next.Receipts[id] = receiptRecord{
		Namespace: key.Namespace,
		Delta:     delta,
		Value:     value,
	}
	if l.beforeWrite != nil {
		if err := l.beforeWrite(); err != nil {
			return 0, err
		}
	}
	encoded, err := json.Marshal(next)
	if err != nil {
		return 0, err
	}
	if err := writeFileAtomic(l.path, encoded); err != nil {
		return 0, err
	}
	l.entry.data = next
	return value, nil
}

// Inspect returns the current counter value and receipt count for namespace.
func (l *Ledger) Inspect(ctx context.Context, namespace string) (value, receipts int64, err error) {
	if ctx == nil {
		return 0, 0, errors.New("context must not be nil")
	}
	if err := ctx.Err(); err != nil {
		return 0, 0, err
	}
	l.entry.mu.Lock()
	defer l.entry.mu.Unlock()
	value = l.entry.data.Counters[namespace]
	for _, r := range l.entry.data.Receipts {
		if r.Namespace == namespace {
			receipts++
		}
	}
	return value, receipts, nil
}
