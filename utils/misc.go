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
