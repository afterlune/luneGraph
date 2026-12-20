package main

import (
	"bytes"
	"context"
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"

	graph "github.com/afterlune/luneGraph"
	"github.com/afterlune/luneGraph/checkpoint"
	"github.com/afterlune/luneGraph/checkpoint/storetest"
)

func TestExampleFileStoreContract(t *testing.T) {
	storetest.Run(t, func(t *testing.T) graph.Store[storetest.State] {
		s, err := openFileStore(context.Background(), filepath.Join(t.TempDir(), "runs.store"), checkpoint.JSON[storetest.State]{})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = s.Close() })
		return s
	})

	ctx := context.Background()
	if _, err := openFileStore[int](nil, "a.store", checkpoint.JSON[int]{}); err == nil {
		t.Fatal("accepted nil context")
	}
	if _, err := openFileStore[int](ctx, "", checkpoint.JSON[int]{}); err == nil {
		t.Fatal("accepted empty path")
	}
	if _, err := openFileStore[int](ctx, filepath.Join(t.TempDir(), "a.store"), nil); err == nil {
		t.Fatal("accepted nil codec")
	}
	if _, err := openFileStore[int](ctx, t.TempDir(), checkpoint.JSON[int]{}); err == nil {
		t.Fatal("accepted directory path")
	}
	corruptPath := filepath.Join(t.TempDir(), "corrupt.store")
	if err := os.WriteFile(corruptPath, []byte("{bad"), 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := openFileStore[int](ctx, corruptPath, checkpoint.JSON[int]{}); !errors.Is(err, checkpoint.ErrCorrupt) {
		t.Fatalf("corrupt open = %v", err)
	}

	path := filepath.Join(t.TempDir(), "reopen.store")
	s, err := openFileStore(ctx, path, checkpoint.JSON[int]{})
	if err != nil {
		t.Fatal(err)
	}
	cp := graph.Checkpoint[int]{
		FormatVersion: graph.CheckpointFormatVersion,
		RunID:         "r1",
		DefinitionID:  "d1",
		Revision:      1,
		Invocations:   []graph.Invocation[int]{{ID: "i1", CallID: "c1", Node: "start", Status: graph.InvocationReady, State: 9}},
	}
	if err := s.Create(ctx, cp); err != nil {
		t.Fatal(err)
	}
	bad := cp
	bad.Revision = 2
	if err := s.Create(ctx, bad); !errors.Is(err, graph.ErrInvalidCheckpoint) {
		t.Fatalf("create rev 2 = %v", err)
	}
	if err := s.Delete(ctx, ""); err == nil {
		t.Fatal("delete accepted empty id")
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	reopened, err := openFileStore(ctx, path, checkpoint.JSON[int]{})
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	got, err := reopened.Load(ctx, "r1")
	if err != nil || len(got.Invocations) != 1 || got.Invocations[0].State != 9 {
		t.Fatalf("reopened load = %+v, %v", got, err)
	}
}

func TestMainEntryPoint(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "main.db")
	output := callDurableMain(t, []string{"start", "-db", dbPath, "-run", "main-run"})
	if !strings.Contains(output, "status=waiting run=main-run") {
		t.Fatalf("main start output = %q", output)
	}
	output = callDurableMain(t, []string{"resume", "-db", dbPath, "-run", "main-run", "-value", "8"})
	if !strings.Contains(output, "status=completed run=main-run value=8") {
		t.Fatalf("main resume output = %q", output)
	}
}

func callDurableMain(t *testing.T, args []string) string {
	t.Helper()
	read, write, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	oldArgs, oldStdout := os.Args, os.Stdout
	os.Args = append([]string{"durable"}, args...)
	os.Stdout = write
	defer func() {
		os.Args, os.Stdout = oldArgs, oldStdout
		_ = read.Close()
		_ = write.Close()
	}()
	main()
	if err := write.Close(); err != nil {
		t.Fatal(err)
	}
	output, err := io.ReadAll(read)
	if err != nil {
		t.Fatal(err)
	}
	return string(output)
}

func TestDurableWorkflow(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "test_runs.db")

	// 1. Invalid commands & argument checks
	if err := run(context.Background(), nil, nil, nil); err == nil {
		t.Fatal("expected error with no args")
	}
	if err := run(context.Background(), []string{"invalid"}, nil, nil); err == nil {
		t.Fatal("expected error with invalid command")
	}
	if err := run(context.Background(), []string{"start", "-extra"}, nil, nil); err == nil {
		t.Fatal("expected error with unexpected flags")
	}
	if err := run(context.Background(), []string{"start", "extra_arg"}, nil, nil); err == nil {
		t.Fatal("expected error with unexpected positional args")
	}

	// 2. Start command
	var startOut, startDiag bytes.Buffer
	err := run(context.Background(), []string{"start", "-db", dbPath, "-run", "test-run", "-observe"}, &startOut, &startDiag)
	if err != nil {
		t.Fatalf("start failed: %v", err)
	}
	if !strings.Contains(startOut.String(), "status=waiting run=test-run") {
		t.Fatalf("unexpected start output: %s", startOut.String())
	}
	if startDiag.Len() == 0 {
		t.Fatal("expected observation output on stderr with -observe")
	}

	// 3. Resume command
	var resumeOut, resumeDiag bytes.Buffer
	err = run(context.Background(), []string{"resume", "-db", dbPath, "-run", "test-run", "-value", "42", "-observe"}, &resumeOut, &resumeDiag)
	if err != nil {
		t.Fatalf("resume failed: %v", err)
	}
	if !strings.Contains(resumeOut.String(), "status=completed run=test-run value=42") {
		t.Fatalf("unexpected resume output: %s", resumeOut.String())
	}

	// 4. Resume completed run
	err = run(context.Background(), []string{"resume", "-db", dbPath, "-run", "test-run", "-value", "10"}, &resumeOut, &resumeDiag)
	if !errors.Is(err, graph.ErrRunCompleted) {
		t.Fatalf("expected ErrRunCompleted, got: %v", err)
	}

	// 5. Resume non-existent run
	err = run(context.Background(), []string{"resume", "-db", dbPath, "-run", "non-existent", "-value", "10"}, &resumeOut, &resumeDiag)
	if err == nil {
		t.Fatal("expected error for non-existent run")
	}
}

func TestWaitingInvocation(t *testing.T) {
	// Completed
	_, err := waitingInvocation(graph.Checkpoint[state]{Completed: true})
	if !errors.Is(err, graph.ErrRunCompleted) {
		t.Fatalf("got %v, want ErrRunCompleted", err)
	}

	// No waiting value invocation
	_, err = waitingInvocation(graph.Checkpoint[state]{
		RunID: "run-empty",
		Invocations: []graph.Invocation[state]{
			{Status: graph.InvocationReady},
		},
	})
	if err == nil || !strings.Contains(err.Error(), "has no waiting value invocation") {
		t.Fatalf("unexpected err: %v", err)
	}
}

type failingOutput struct{ err error }

func (w failingOutput) Write([]byte) (int, error) { return 0, w.err }

func TestRunReportsDatabaseAndOutputFailures(t *testing.T) {
	missingDB := filepath.Join(t.TempDir(), "missing", "runs.db")
	if err := run(context.Background(), []string{"start", "-db", missingDB}, &bytes.Buffer{}, &bytes.Buffer{}); err == nil {
		t.Fatal("start accepted a database path with a missing parent")
	}

	writeErr := errors.New("output unavailable")
	err := run(context.Background(), []string{"start", "-db", filepath.Join(t.TempDir(), "runs.db")}, failingOutput{writeErr}, &bytes.Buffer{})
	if !errors.Is(err, writeErr) {
		t.Fatalf("run output error = %v", err)
	}
}
