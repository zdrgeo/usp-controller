package deviceactor

import (
	"context"
	"sort"

	"example.com/usp-controller/internal/device"
	"example.com/usp-controller/internal/pb/usp"
)

// RefreshTwin is explicit command admission, never immediate dispatch. Policy is
// copied at construction and immutable. Accepted scope is an ordinary Get; later
// policy changes may limit projection but do not rewrite accepted command intent.
func (a *Actor) RefreshTwin(ctx context.Context, r device.RefreshTwinRequest) (device.CommandReceipt, error) {
	if a.transport == nil || a.opts.Policy == nil || !a.opts.Policy.ObserveGetResponses {
		return device.CommandReceipt{}, ErrDisabled
	}
	if !validExecutionID(r.RequestID) || r.Deadline.IsZero() {
		return device.CommandReceipt{}, ErrInvalid
	}
	if len(r.Paths) > 1024 {
		return device.CommandReceipt{}, ErrInvalid
	}
	paths := append([]string(nil), r.Paths...)
	if len(paths) == 0 {
		for path := range a.opts.Policy.Paths {
			paths = append(paths, path)
		}
	}
	sort.Strings(paths)
	req := &usp.Request{ReqType: &usp.Request_Get{Get: &usp.Get{ParamPaths: paths, MaxDepth: 1}}}
	if !validGeneratedGet(req) {
		return device.CommandReceipt{}, ErrInvalid
	}
	return a.enqueueCommand(ctx, device.CommandRequest{
		ExpectedPolicyFingerprint: r.ExpectedPolicyFingerprint,
		ID:                        r.RequestID, Deadline: r.Deadline, Request: req,
	}, func() error {
		for _, path := range paths {
			if _, allowed := a.opts.Policy.Paths[path]; !allowed {
				return ErrInvalid
			}
		}
		return nil
	})
}
