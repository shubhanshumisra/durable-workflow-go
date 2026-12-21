package wf

import (
	"errors"
	"fmt"
)

// Saga collects compensations as forward steps succeed and runs them in
// reverse order when the workflow decides to roll back. Compensations are
// ordinary activities (durable, retried, idempotent), so a crash halfway
// through compensating resumes from history like any other step.
type Saga struct {
	ctx   *Context
	steps []sagaStep
}

type sagaStep struct {
	name  string
	input any
	opts  []ActivityOption
}

// NewSaga creates a saga bound to the workflow context.
func NewSaga(ctx *Context) *Saga { return &Saga{ctx: ctx} }

// AddCompensation registers the activity that undoes the step just completed.
func (s *Saga) AddCompensation(name string, input any, opts ...ActivityOption) {
	s.steps = append(s.steps, sagaStep{name: name, input: input, opts: opts})
}

// Compensate runs the registered compensations in reverse order and returns
// cause wrapped with any compensation failures. Each compensation is awaited
// before the next starts so the rollback order is strict.
func (s *Saga) Compensate(cause error) error {
	var errs []error
	for i := len(s.steps) - 1; i >= 0; i-- {
		st := s.steps[i]
		if err := s.ctx.ExecuteActivity(st.name, st.input, st.opts...).Get(nil); err != nil {
			errs = append(errs, fmt.Errorf("compensation %s: %w", st.name, err))
		}
	}
	if len(errs) > 0 {
		return errors.Join(append([]error{fmt.Errorf("saga rolled back: %w", cause)}, errs...)...)
	}
	return fmt.Errorf("saga rolled back: %w", cause)
}
