package model

// Copy returns a structural copy of a checkpoint. State values remain shared.
func Copy[S any](s Checkpoint[S]) Checkpoint[S] {
	var out Checkpoint[S]
	CopyInto(&out, s)
	return out
}

// CopyInto copies s into dst, reusing dst's structural slices when possible.
// State values retain Copy's shallow-copy behavior. dst must not share its
// slice storage with s; execution code uses separate alternating checkpoints
// to maintain this ownership boundary.
func CopyInto[S any](dst *Checkpoint[S], s Checkpoint[S]) {
	previous := *dst
	out := s
	out.Invocations = copyInvocations(previous.Invocations, s.Invocations)
	out.Groups = copyGroups(previous.Groups, s.Groups)
	if s.Failure != nil {
		out.Failure = new(*s.Failure)
	}
	if s.Final != nil {
		out.Final = new(*s.Final)
	}
	*dst = out
}

func copyInvocations[S any](dst, src []Invocation[S]) []Invocation[S] {
	if len(src) == 0 {
		clear(dst)
		return nil
	}
	dst = resizeSlice(dst, len(src))
	copy(dst, src)
	return dst
}

func copyGroups(dst, src []ActivationGroup) []ActivationGroup {
	if len(src) == 0 {
		clear(dst)
		return nil
	}
	old := dst
	dst = resizeSlice(dst, len(src))
	for i, activation := range src {
		var branches []ActivationBranch
		if i < len(old) {
			branches = old[i].Branches
		}
		activation.Branches = copySlice(branches, activation.Branches)
		dst[i] = activation
	}
	return dst
}

func copySlice[T any](dst, src []T) []T {
	if len(src) == 0 {
		clear(dst)
		return nil
	}
	dst = resizeSlice(dst, len(src))
	copy(dst, src)
	return dst
}

func resizeSlice[T any](dst []T, size int) []T {
	if cap(dst) < size {
		return make([]T, size)
	}
	if size < len(dst) {
		clear(dst[size:])
	}
	return dst[:size]
}
