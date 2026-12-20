// Package definition builds immutable graph machines for the executor.
package definition

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/afterlune/luneGraph/internal/diagram"
	"github.com/afterlune/luneGraph/internal/executor"
	"github.com/afterlune/luneGraph/internal/model"
)

// Graph is a self-referential mutable builder; each mounted subgraph is a *Graph[S].
// Compile validates and copies its definition tree into an immutable Runner.
type Graph[S any] struct {
	entry         string
	nodes         map[string]model.NodeSpec[S]
	joins         map[string]model.JoinSpec[S]
	subgraphs     map[string]subgraphMount[S]
	edges         map[string]map[string]struct{}
	continuations map[string]model.Continuation[S]
}

// New creates a graph builder with the given entry vertex name.
func New[S any](entry string) *Graph[S] {
	return &Graph[S]{
		entry:         entry,
		nodes:         make(map[string]model.NodeSpec[S]),
		joins:         make(map[string]model.JoinSpec[S]),
		subgraphs:     make(map[string]subgraphMount[S]),
		edges:         make(map[string]map[string]struct{}),
		continuations: make(map[string]model.Continuation[S]),
	}
}

func (g *Graph[S]) occupied(name string) bool {
	_, node := g.nodes[name]
	_, join := g.joins[name]
	_, subgraph := g.subgraphs[name]
	return node || join || subgraph
}

// AddNode registers a named node.
func (g *Graph[S]) AddNode(spec model.NodeSpec[S]) error {
	if g == nil {
		return errors.New("graph is nil")
	}
	if !model.ValidName(spec.Name) {
		return errors.New("node name must be non-empty and have no surrounding whitespace")
	}
	if spec.Run == nil {
		return fmt.Errorf("node %q has no function", spec.Name)
	}
	if !model.ValidScope(spec.OnError) {
		return fmt.Errorf("node %q has invalid failure scope", spec.Name)
	}
	if spec.Timeout < 0 {
		return fmt.Errorf("node %q timeout must not be negative", spec.Name)
	}
	if err := validateRetryPolicy(spec.Retry); err != nil {
		return fmt.Errorf("node %q retry: %w", spec.Name, err)
	}
	if g.occupied(spec.Name) {
		return fmt.Errorf("duplicate vertex %q", spec.Name)
	}
	if g.nodes == nil {
		g.nodes = make(map[string]model.NodeSpec[S])
	}
	g.nodes[spec.Name] = spec
	return nil
}

// AddJoin registers a join for one fan-out source.
func (g *Graph[S]) AddJoin(spec model.JoinSpec[S]) error {
	if g == nil {
		return errors.New("graph is nil")
	}
	if !model.ValidName(spec.Name) || !model.ValidName(spec.FanOutSource) {
		return errors.New("join name and source must be non-empty and have no surrounding whitespace")
	}
	if spec.Merge == nil {
		return fmt.Errorf("join %q has no merge function", spec.Name)
	}
	if !model.ValidScope(spec.OnError) {
		return fmt.Errorf("join %q has invalid failure scope", spec.Name)
	}
	if spec.Timeout < 0 {
		return fmt.Errorf("join %q timeout must not be negative", spec.Name)
	}
	if spec.Quorum < 0 {
		return fmt.Errorf("join %q quorum must not be negative", spec.Name)
	}
	if err := validateRetryPolicy(spec.Retry); err != nil {
		return fmt.Errorf("join %q retry: %w", spec.Name, err)
	}
	if g.occupied(spec.Name) {
		return fmt.Errorf("duplicate vertex %q", spec.Name)
	}
	if g.joins == nil {
		g.joins = make(map[string]model.JoinSpec[S])
	}
	g.joins[spec.Name] = spec
	return nil
}

// AddSubgraph mounts child at name. The child must use the same state type.
// A mounted graph may have zero or one outgoing edge from its mount vertex;
// that edge is the destination of a Return transition.
func (g *Graph[S]) AddSubgraph(name string, child *Graph[S]) error {
	if g == nil {
		return errors.New("graph is nil")
	}
	if !model.ValidName(name) {
		return errors.New("subgraph name must be non-empty and have no surrounding whitespace")
	}
	if child == nil {
		return fmt.Errorf("subgraph %q is nil", name)
	}
	if g.occupied(name) {
		return fmt.Errorf("duplicate vertex %q", name)
	}
	if g.subgraphs == nil {
		g.subgraphs = make(map[string]subgraphMount[S])
	}
	g.subgraphs[name] = child
	return nil
}

// AddEdge declares a legal transition between registered vertices.
func (g *Graph[S]) AddEdge(from, to string) error {
	if g == nil {
		return errors.New("graph is nil")
	}
	if !g.occupied(from) {
		return fmt.Errorf("unknown source %q", from)
	}
	if !g.occupied(to) {
		return fmt.Errorf("unknown target %q", to)
	}
	if g.edges == nil {
		g.edges = make(map[string]map[string]struct{})
	}
	if g.edges[from] == nil {
		g.edges[from] = make(map[string]struct{})
	}
	if _, exists := g.edges[from][to]; exists {
		return fmt.Errorf("duplicate edge %q -> %q", from, to)
	}
	g.edges[from][to] = struct{}{}
	return nil
}

// ContinuationSpec configures a typed continuation handler and optional Apply timeout.
type ContinuationSpec[S, P any] struct {
	Key    string
	Decode func([]byte) (P, error)
	Apply  func(context.Context, model.CallInfo, S, P) (model.Transition[S], error)
	// Timeout bounds each Apply attempt after admission. Zero disables it.
	Timeout time.Duration
}

func validateRetryPolicy(p model.RetryPolicy) error {
	if p.MaxAttempts < 0 || p.Initial < 0 || p.MaxDelay < 0 || p.Multiplier < 0 {
		return errors.New("retry policy values must not be negative")
	}
	if p.MaxDelay > 0 && p.Initial > p.MaxDelay {
		return errors.New("retry initial delay must not exceed max delay")
	}
	return nil
}

// JSONDecode unmarshals a JSON continuation payload into type P.
// All matching resume inputs are decoded before Limiter admission,
// ContinuationSpec.Timeout, MaxSteps, and MaxInvocations. For untrusted
// external payloads, prefer JSONDecodeWithLimit or a custom bounded decoder.
func JSONDecode[P any](payload []byte) (P, error) {
	var value P
	err := json.Unmarshal(payload, &value)
	return value, err
}

// JSONDecodeWithLimit returns a JSON decoder that rejects payloads larger than
// maxBytes before invoking json.Unmarshal. A non-positive maxBytes leaves size
// unbounded. Hosts accepting untrusted input should also bound batch length and
// JSON nesting/complexity before calling Resume, Recover, or Advance.
func JSONDecodeWithLimit[P any](maxBytes int) func([]byte) (P, error) {
	return func(payload []byte) (P, error) {
		if maxBytes > 0 && len(payload) > maxBytes {
			var zero P
			return zero, fmt.Errorf("json payload size %d exceeds limit %d", len(payload), maxBytes)
		}
		return JSONDecode[P](payload)
	}
}

// RegisterContinuationSpec registers a typed continuation handler using spec.
func RegisterContinuationSpec[S, P any](g *Graph[S], spec ContinuationSpec[S, P]) error {
	if g == nil {
		return errors.New("graph is nil")
	}
	if !model.ValidName(spec.Key) || spec.Decode == nil || spec.Apply == nil {
		return errors.New("continuation needs a valid key, decoder and handler")
	}
	if spec.Timeout < 0 {
		return errors.New("continuation timeout must not be negative")
	}
	if g.continuations == nil {
		g.continuations = make(map[string]model.Continuation[S])
	}
	if _, exists := g.continuations[spec.Key]; exists {
		return fmt.Errorf("duplicate continuation %q", spec.Key)
	}
	g.continuations[spec.Key] = model.Continuation[S]{
		Decode: func(payload []byte) (any, error) {
			value, err := spec.Decode(payload)
			return continuationValue[P]{value: value}, err
		},
		Apply: func(ctx context.Context, call model.CallInfo, state S, value any) (model.Transition[S], error) {
			return spec.Apply(ctx, call, state, value.(continuationValue[P]).value)
		},
		Timeout: spec.Timeout,
	}
	return nil
}

// RegisterContinuation keeps the external payload as bytes and makes each
// handler's decoded value statically typed.
func RegisterContinuation[S, P any](g *Graph[S], key string, decode func([]byte) (P, error), apply func(context.Context, model.CallInfo, S, P) (model.Transition[S], error)) error {
	return RegisterContinuationSpec(g, ContinuationSpec[S, P]{
		Key:    key,
		Decode: decode,
		Apply:  apply,
	})
}

type continuationValue[P any] struct{ value P }

// RegisterJSONContinuation registers a continuation whose payload is JSON-decoded into type P.
func RegisterJSONContinuation[S, P any](g *Graph[S], key string, apply func(context.Context, model.CallInfo, S, P) (model.Transition[S], error)) error {
	return RegisterContinuationSpec(g, ContinuationSpec[S, P]{
		Key:    key,
		Decode: JSONDecode[P],
		Apply:  apply,
	})
}

// Compile validates and copies the builder into a concurrent-safe Runner.
func (g *Graph[S]) Compile(config model.Config[S]) (*executor.Runner[S], error) {
	if g == nil {
		return nil, errors.New("graph is nil")
	}
	if !model.ValidName(config.DefinitionID) {
		return nil, errors.New("definition ID must be non-empty and have no surrounding whitespace")
	}
	if config.Clone == nil {
		return nil, errors.New("Clone is required")
	}
	definition, err := expand(g, config.Clone)
	if err != nil {
		return nil, err
	}
	for i := range definition.Joins {
		join := definition.Joins[i].Spec
		if join.Quorum > 0 && join.CanMerge != nil {
			return nil, fmt.Errorf("join %q cannot configure both quorum and can-merge", join.Name)
		}
	}
	definition.ID = config.DefinitionID
	definition.Clone = config.Clone
	definition.Migrate = config.Migrate
	return executor.New(definition), nil
}

// ExportMermaid renders the builder topology recursively and rejects cyclic mounts.
func (g *Graph[S]) ExportMermaid() (string, error) {
	if g == nil {
		return "", errors.New("graph is nil")
	}
	var sb strings.Builder
	sb.WriteString("flowchart TD\n")
	var names diagram.Names
	if err := g.renderMermaid(&sb, "", "    ", &names, make(map[any]bool)); err != nil {
		return "", err
	}
	return sb.String(), nil
}

func (g *Graph[S]) renderMermaid(sb *strings.Builder, path, indent string, names *diagram.Names, active map[any]bool) error {
	if g == nil {
		return fmt.Errorf("subgraph at %q is nil", path)
	}
	if active[g] {
		return fmt.Errorf("recursive subgraph reference at %q", path)
	}
	active[g] = true
	defer delete(active, g)

	id := func(name string) string { return names.ID(fmt.Sprintf("%s%d:%s", path, len(name), name)) }
	if g.entry != "" {
		fmt.Fprintf(sb, "%s%s([\"%s (entry)\"])\n", indent, id(g.entry), diagram.Label(g.entry))
	}
	for _, name := range sortedKeys(g.nodes) {
		if name != g.entry {
			fmt.Fprintf(sb, "%s%s[\"%s\"]\n", indent, id(name), diagram.Label(name))
		}
	}
	for _, name := range sortedKeys(g.joins) {
		fmt.Fprintf(sb, "%s%s{{\"%s (join)\"}}\n", indent, id(name), diagram.Label(name))
	}
	for _, name := range sortedKeys(g.subgraphs) {
		fmt.Fprintf(sb, "%ssubgraph %s [\"%s\"]\n", indent, id(name), diagram.Label(name))
		if err := g.subgraphs[name].renderMermaid(sb, fmt.Sprintf("%s%d:%s", path, len(name), name), indent+"    ", names, active); err != nil {
			return err
		}
		fmt.Fprintf(sb, "%send\n", indent)
	}
	for _, from := range sortedKeys(g.edges) {
		for _, to := range sortedKeys(g.edges[from]) {
			fmt.Fprintf(sb, "%s%s --> %s\n", indent, id(from), id(to))
		}
	}
	return nil
}

func sortedKeys[V any](items map[string]V) []string {
	keys := make([]string, 0, len(items))
	for key := range items {
		keys = append(keys, key)
	}
	slices.Sort(keys)
	return keys
}
