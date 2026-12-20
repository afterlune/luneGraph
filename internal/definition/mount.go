package definition

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"github.com/afterlune/luneGraph/internal/diagram"
	"github.com/afterlune/luneGraph/internal/model"
)

type subgraphMount[S any] interface {
	resolveEntry(prefix string, active map[any]bool) (string, error)
	flattenInto(prefix, returnTarget string, clone model.Clone[S], active map[any]bool, b *flatBuilder[S]) error
	renderMermaid(sb *strings.Builder, path, indent string, names *diagram.Names, active map[any]bool) error
}

// SubgraphAdapter projects a parent state P into a child subgraph state C and
// writes updated child state C back into P.
type SubgraphAdapter[P, C any] struct {
	Extract func(P) (C, error)
	Inject  func(P, C) (P, error)
}

type adaptedMount[P, C any] struct {
	child   *Graph[C]
	adapter SubgraphAdapter[P, C]
}

// MountSubgraph mounts child (with state type C) into parent (with state type P)
// using adapter to project between state types during compilation.
func MountSubgraph[P, C any](parent *Graph[P], name string, child *Graph[C], adapter SubgraphAdapter[P, C]) error {
	if parent == nil {
		return errors.New("graph is nil")
	}
	if !model.ValidName(name) {
		return errors.New("subgraph name must be non-empty and have no surrounding whitespace")
	}
	if child == nil {
		return fmt.Errorf("subgraph %q is nil", name)
	}
	if adapter.Extract == nil || adapter.Inject == nil {
		return fmt.Errorf("subgraph %q adapter requires Extract and Inject", name)
	}
	if parent.occupied(name) {
		return fmt.Errorf("duplicate vertex %q", name)
	}
	if parent.subgraphs == nil {
		parent.subgraphs = make(map[string]subgraphMount[P])
	}
	parent.subgraphs[name] = adaptedMount[P, C]{child: child, adapter: adapter}
	return nil
}

func (m adaptedMount[P, C]) resolveEntry(prefix string, active map[any]bool) (string, error) {
	return m.child.resolveEntry(prefix, active)
}

func (m adaptedMount[P, C]) renderMermaid(sb *strings.Builder, path, indent string, names *diagram.Names, active map[any]bool) error {
	return m.child.renderMermaid(sb, path, indent, names, active)
}

func (m adaptedMount[P, C]) flattenInto(prefix, returnTarget string, clone model.Clone[P], active map[any]bool, b *flatBuilder[P]) error {
	cb := flatBuilder[C]{
		edgesByFrom:       make(map[string][]string),
		joinBySource:      make(map[string]string),
		vertexNames:       make(map[string]string),
		continuationNames: make(map[string]string),
	}
	if err := m.child.flatten(prefix, returnTarget, true, nil, active, &cb); err != nil {
		return err
	}
	for _, n := range cb.nodes {
		name := n.spec.Name
		if prev, exists := b.vertexNames[name]; exists {
			return fmt.Errorf("flattened vertex name %q collides between %s and node %q", name, prev, name)
		}
		b.vertexNames[name] = fmt.Sprintf("node %q", name)
		b.nodes = append(b.nodes, rawNode[P]{
			spec: model.NodeSpec[P]{
				Name:    n.spec.Name,
				Run:     adaptNodeFunc(n.spec.Run, m.adapter, clone),
				OnError: n.spec.OnError,
				Timeout: n.spec.Timeout,
				Retry:   n.spec.Retry,
			},
			returnTarget: n.returnTarget,
			mounted:      n.mounted,
		})
	}
	for _, j := range cb.joins {
		if prev, exists := b.vertexNames[j.Name]; exists {
			return fmt.Errorf("flattened vertex name %q collides between %s and join %q", j.Name, prev, j.Name)
		}
		b.vertexNames[j.Name] = fmt.Sprintf("join %q", j.Name)
		if prev, exists := b.joinBySource[j.FanOutSource]; exists {
			return fmt.Errorf("fan-out %q has more than one join (%s, %s)", j.FanOutSource, prev, j.Name)
		}
		b.joins = append(b.joins, adaptJoinSpec(j, m.adapter))
		b.joinBySource[j.FanOutSource] = j.Name
	}
	for _, c := range cb.continuations {
		if prev, exists := b.continuationNames[c.Key]; exists {
			return fmt.Errorf("flattened continuation name %q collides with %s", c.Key, prev)
		}
		b.continuationNames[c.Key] = fmt.Sprintf("continuation %q", c.Key)
		b.continuations = append(b.continuations, model.CompiledContinuation[P]{
			Key:  c.Key,
			Cont: adaptContinuation(c.Cont, m.adapter, clone),
		})
	}
	for from, targets := range cb.edgesByFrom {
		b.edgesByFrom[from] = append(b.edgesByFrom[from], targets...)
	}
	return nil
}

func mapAdaptedTransition[P, C any](cTr model.Transition[C], pState P, adapter SubgraphAdapter[P, C], parentClone model.Clone[P]) (model.Transition[P], error) {
	mapBranch := func(cBranch C) (P, error) {
		base := pState
		if parentClone != nil {
			var cloneErr error
			base, cloneErr = parentClone(pState)
			if cloneErr != nil {
				var zero P
				return zero, cloneErr
			}
		}
		return adapter.Inject(base, cBranch)
	}
	mapMain := func(cOut C) (P, error) {
		return adapter.Inject(pState, cOut)
	}
	if model.ReadTransition(cTr).Action == model.ActionFanOut && len(model.ReadTransition(cTr).Branches) > 0 && parentClone != nil {
		mapMain = func(cOut C) (P, error) {
			base, cloneErr := parentClone(pState)
			if cloneErr != nil {
				var zero P
				return zero, cloneErr
			}
			return adapter.Inject(base, cOut)
		}
	}
	return model.MapTransition(cTr, mapMain, mapBranch)
}

func adaptNodeFunc[P, C any](run model.NodeFunc[C], adapter SubgraphAdapter[P, C], parentClone model.Clone[P]) model.NodeFunc[P] {
	return func(ctx context.Context, call model.CallInfo, pState P) (model.Transition[P], error) {
		cState, err := adapter.Extract(pState)
		if err != nil {
			return model.Transition[P]{}, err
		}
		cTr, err := run(ctx, call, cState)
		if err != nil {
			return model.Transition[P]{}, err
		}
		return mapAdaptedTransition(cTr, pState, adapter, parentClone)
	}
}

func adaptJoinSpec[P, C any](spec model.JoinSpec[C], adapter SubgraphAdapter[P, C]) model.JoinSpec[P] {
	out := model.JoinSpec[P]{
		Name:         spec.Name,
		FanOutSource: spec.FanOutSource,
		OnError:      spec.OnError,
		Timeout:      spec.Timeout,
		Retry:        spec.Retry,
		Quorum:       spec.Quorum,
		Merge: func(ctx context.Context, call model.CallInfo, pParent P, pBranches []model.BranchResult[P]) (P, error) {
			cParent, err := adapter.Extract(pParent)
			if err != nil {
				return pParent, err
			}
			cBranches := make([]model.BranchResult[C], len(pBranches))
			for i, b := range pBranches {
				res := model.BranchResult[C]{
					Index:  b.Index,
					Target: b.Target,
					Node:   b.Node,
					Status: b.Status,
					Error:  b.Error,
				}
				if b.OK() {
					cState, extractErr := adapter.Extract(b.State)
					if extractErr != nil {
						return pParent, extractErr
					}
					res.State = cState
				}
				cBranches[i] = res
			}
			cOut, err := spec.Merge(ctx, call, cParent, cBranches)
			if err != nil {
				return pParent, err
			}
			return adapter.Inject(pParent, cOut)
		},
	}
	if spec.CanMerge != nil {
		out.CanMerge = func(pParent P, pBranches []model.BranchResult[P]) bool {
			cParent, err := adapter.Extract(pParent)
			if err != nil {
				panic(err)
			}
			cBranches := make([]model.BranchResult[C], len(pBranches))
			for i, b := range pBranches {
				cState, extractErr := adapter.Extract(b.State)
				if extractErr != nil {
					panic(extractErr)
				}
				cBranches[i] = model.BranchResult[C]{
					Index:  b.Index,
					Target: b.Target,
					Node:   b.Node,
					Status: b.Status,
					State:  cState,
					Error:  b.Error,
				}
			}
			return spec.CanMerge(cParent, cBranches)
		}
	}
	return out
}

func adaptContinuation[P, C any](cont model.Continuation[C], adapter SubgraphAdapter[P, C], parentClone model.Clone[P]) model.Continuation[P] {
	return model.Continuation[P]{
		Decode:  cont.Decode,
		Timeout: cont.Timeout,
		Apply: func(ctx context.Context, call model.CallInfo, pState P, value any) (model.Transition[P], error) {
			cState, err := adapter.Extract(pState)
			if err != nil {
				return model.Transition[P]{}, err
			}
			cTr, err := cont.Apply(ctx, call, cState, value)
			if err != nil {
				return model.Transition[P]{}, err
			}
			return mapAdaptedTransition(cTr, pState, adapter, parentClone)
		},
	}
}
