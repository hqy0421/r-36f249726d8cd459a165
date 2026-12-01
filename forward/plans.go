package forward

import (
	"errors"
	"fmt"
	"sort"
	"sync"
	"time"

	"groupferry/filters"
)

type PublishFault string

const (
	PublishFaultNone         PublishFault = ""
	PublishFaultBeforeSwap   PublishFault = "before-swap"
	PublishFaultAfterStaging PublishFault = "after-staging"
)

// PublishFailure records why the most recent publish attempt for a plan key did
// not take effect. A failed publish never replaces the live plan, so the
// previous generation keeps serving traffic while the reason is retained here.
type PublishFailure struct {
	AttemptedGeneration uint64
	Reason              string
	At                  time.Time
}

// PlanStore publishes immutable plans by one pointer swap under a lock. The new
// plan is fully built before the swap, so readers never observe a generation
// whose recipient slice is missing or partially filled: they see either the
// complete previous generation or the complete new one.
//
// The store is deliberately in-memory only. Nothing is staged to disk, so a
// restart constructs an empty store and can never revive an uncommitted plan.
type PlanStore struct {
	mu       sync.RWMutex
	plans    map[filters.PlanKey]filters.Plan
	failures map[filters.PlanKey]PublishFailure
	Fault    PublishFault
	now      func() time.Time
}

func NewPlanStore() *PlanStore {
	return &PlanStore{
		plans:    make(map[filters.PlanKey]filters.Plan),
		failures: make(map[filters.PlanKey]PublishFailure),
		now:      func() time.Time { return time.Now().UTC() },
	}
}

func (s *PlanStore) recordFailure(key filters.PlanKey, attempted uint64, reason string) {
	s.failures[key] = PublishFailure{AttemptedGeneration: attempted, Reason: reason, At: s.now().UTC()}
}

// Publish atomically replaces the plan for plan.Key. The full plan is prepared
// before any visible state changes:
//   - a generation older than the live one is rejected;
//   - the same generation as the live one is an idempotent no-op success, so a
//     retry of an already published generation cannot roll back or take effect
//     twice;
//   - a failed attempt leaves the live (previous) generation untouched and only
//     records the failure reason.
func (s *PlanStore) Publish(plan filters.Plan) error {
	if plan.Generation == 0 {
		return errors.New("plan generation must be positive")
	}
	plan = filters.ClonePlan(plan)
	s.mu.Lock()
	defer s.mu.Unlock()
	if current, exists := s.plans[plan.Key]; exists {
		if plan.Generation < current.Generation {
			err := fmt.Errorf("plan generation moved backwards: %d below current %d", plan.Generation, current.Generation)
			s.recordFailure(plan.Key, plan.Generation, err.Error())
			return err
		}
		if plan.Generation == current.Generation {
			// Idempotent retry of the live generation: no swap, no side effect.
			return nil
		}
	}
	if s.Fault == PublishFaultBeforeSwap {
		err := errors.New("injected plan failure before swap")
		s.recordFailure(plan.Key, plan.Generation, err.Error())
		return err
	}
	if s.Fault == PublishFaultAfterStaging {
		// The complete plan is staged in a local value only. Failing here must
		// not publish it, so the previous complete generation stays observable.
		err := errors.New("injected plan failure after staging")
		s.recordFailure(plan.Key, plan.Generation, err.Error())
		return err
	}
	// Single atomic pointer swap: the complete plan becomes visible at once.
	s.plans[plan.Key] = plan
	delete(s.failures, plan.Key)
	return nil
}

func (s *PlanStore) Current(key filters.PlanKey) (filters.Plan, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	plan, ok := s.plans[key]
	return filters.ClonePlan(plan), ok
}

// LastFailure returns the reason the most recent publish for key failed. It is
// reset once a later publish for that key succeeds.
func (s *PlanStore) LastFailure(key filters.PlanKey) (PublishFailure, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	failure, ok := s.failures[key]
	return failure, ok
}

func (s *PlanStore) Revoke(key filters.PlanKey, generation uint64) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	current, exists := s.plans[key]
	if !exists || current.Generation > generation {
		return false
	}
	delete(s.plans, key)
	if failure, ok := s.failures[key]; ok && failure.AttemptedGeneration <= generation {
		delete(s.failures, key)
	}
	return true
}

func (s *PlanStore) All() []filters.Plan {
	s.mu.RLock()
	defer s.mu.RUnlock()
	result := make([]filters.Plan, 0, len(s.plans))
	for _, plan := range s.plans {
		result = append(result, filters.ClonePlan(plan))
	}
	sort.Slice(result, func(i, j int) bool {
		if result[i].Key.Interface != result[j].Key.Interface {
			return result[i].Key.Interface < result[j].Key.Interface
		}
		if result[i].Key.Group != result[j].Key.Group {
			return result[i].Key.Group.String() < result[j].Key.Group.String()
		}
		return result[i].Key.Source.String() < result[j].Key.Source.String()
	})
	return result
}
