package utils

import "dist/node"

func Exclude(all []node.ID, excluded map[node.ID]bool) []node.ID {
	remain := make([]node.ID, 0, len(all)-len(excluded))
	for _, id := range all {
		if !excluded[id] {
			remain = append(remain, id)
		}
	}
	return remain
}

// SwapRemove removes s[i] in O(1) without preserving order and zeroes the tail slot for GC.
func SwapRemove[T any](s []T, i int) []T {
	last := len(s) - 1
	s[i] = s[last]
	var zero T
	s[last] = zero
	return s[:last]
}
