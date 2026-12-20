package moor

import (
	"cmp"
	"slices"
)

// Policy limits how many devices of a user may be connected at once on a
// group of platforms, across the cluster when the server has a Locator.
// A device that connects again always replaces its previous connection,
// with ReasonReplaced, and does not count against a limit.
//
// For example, one phone and one desktop at a time:
//
//	[]moor.Policy{
//		{Platforms: []string{"android", "ios"}, Max: 1},
//		{Platforms: []string{"macos", "windows"}, Max: 1},
//	}
//
// With a Locator, policies count the user's devices on every node. When the
// lookup fails they fail open: only this node's devices count, the
// connection is admitted and Server.Logger records the failure.
type Policy struct {
	// Platforms are counted together. Empty means every platform.
	Platforms []string
	// Max is the most devices connected at once. Zero means no limit.
	Max int
	// Reject refuses the new connection with ReasonDeviceLimit instead of
	// closing the oldest connections.
	Reject bool
}

func (p *Policy) covers(platform string) bool {
	return len(p.Platforms) == 0 || slices.Contains(p.Platforms, platform)
}

// victim is a connection that an admission closes.
type victim struct {
	Route
	reason Reason
}

// admit applies the policies to a newcomer given the user's existing routes.
// It returns the routes to close, or reject when the newcomer is refused,
// in which case nothing is closed.
func admit(policies []Policy, existing []Route, newcomer Route) (victims []victim, reject bool) {
	var others []Route
	for _, r := range existing {
		if r.Session == newcomer.Session {
			continue
		}
		if r.Device == newcomer.Device {
			victims = append(victims, victim{r, ReasonReplaced})
		} else {
			others = append(others, r)
		}
	}
	closing := map[string]bool{}
	for i := range policies {
		p := &policies[i]
		if p.Max <= 0 || !p.covers(newcomer.Platform) {
			continue
		}
		var group []Route
		for _, r := range others {
			if p.covers(r.Platform) && !closing[r.Session] {
				group = append(group, r)
			}
		}
		excess := len(group) + 1 - p.Max
		if excess <= 0 {
			continue
		}
		if p.Reject {
			return nil, true
		}
		slices.SortStableFunc(group, func(a, b Route) int { return cmp.Compare(a.Since.UnixNano(), b.Since.UnixNano()) })
		for _, r := range group[:excess] {
			closing[r.Session] = true
			victims = append(victims, victim{r, ReasonDeviceLimit})
		}
	}
	return victims, false
}
