package sched

import "math"

// dispatch starts queued requests in pool p while it has free slots
// (FR-SCH-04).
func (s *State) dispatch(p *poolState, acts []Action) []Action {
	for p.running < p.cfg.MaxInflight {
		var r *request
		if s.cfg.Policy == FIFO {
			r = s.pickFIFO(p)
		} else {
			r = s.pickDRR(p)
		}
		if r == nil {
			return acts
		}
		q := p.queues[r.t.cfg.ID]
		q.reqs = q.reqs[1:]
		q.since = s.now
		if len(q.reqs) == 0 {
			q.deficit = 0 // no saving up (spec 9.1)
		}
		r.running = true
		r.t.queued--
		r.t.running++
		p.running++
		acts = append(acts, Action{Kind: Dispatch, ID: r.id, At: s.now, QueueWaitMs: s.now - r.arrived})
	}
	return acts
}

// eligible reports whether a tenant may start another request: its queue in
// this pool is not empty and it is under max_concurrent across pools.
func eligible(q *queue) bool {
	return q != nil && len(q.reqs) > 0 && !atLimit(q.t)
}

// atLimit reports whether a tenant runs its max_concurrent requests.
func atLimit(t *tenant) bool {
	return t.cfg.MaxConcurrent > 0 && t.running >= t.cfg.MaxConcurrent
}

// pickFIFO returns the oldest head among eligible tenants (spec 9.5).
func (s *State) pickFIFO(p *poolState) *request {
	var best *request
	for _, tid := range s.order {
		if q := p.queues[tid]; eligible(q) && (best == nil || q.reqs[0].seq < best.seq) {
			best = q.reqs[0]
		}
	}
	return best
}

// pickDRR returns the next request by strict priority between classes and
// weighted DRR inside the highest class that has an eligible tenant
// (FR-SCH-02, 03). A tenant is in the ring of its head request's effective
// class.
func (s *State) pickDRR(p *poolState) *request {
	for class := High; class >= Low; class-- {
		var ring []*queue
		for _, tid := range s.order {
			if q := p.queues[tid]; eligible(q) && s.effectiveClass(q) == class {
				ring = append(ring, q)
			}
		}
		if len(ring) > 0 {
			return s.drr(p, class, ring)
		}
	}
	return nil
}

// drr serves the tenant whose turn it is while it can afford its head
// request, then the next in ID order. When no one in the ring can afford its
// head, every tenant in it gets k rounds of quantum × weight at once, with k
// the fewest rounds after which someone can (spec 9.1). That gives exactly
// the order of topping up one round at a time, in O(tenants).
func (s *State) drr(p *poolState, class Class, ring []*queue) *request {
	quantum := max(s.cfg.QuantumTokens, 1)
	for {
		start := position(ring, p.cursor[class])
		for i := range ring {
			q := ring[(start+i)%len(ring)]
			if h := q.reqs[0]; q.deficit >= h.tokens {
				q.deficit -= h.tokens
				p.cursor[class], p.served[class] = q.t.cfg.ID, true
				return h
			}
		}
		// The tenant that was being served has had its turn: the new round
		// starts after it. An empty round does not move the turn.
		if p.served[class] {
			p.cursor[class] = ring[after(ring, p.cursor[class])].t.cfg.ID
			p.served[class] = false
		}
		k := int64(1)
		if !s.oneRoundTopUp {
			k = math.MaxInt64
			for _, q := range ring {
				per := quantum * int64(max(q.t.cfg.Weight, 1))
				k = min(k, ceilDiv(q.reqs[0].tokens-q.deficit, per))
			}
		}
		for _, q := range ring {
			q.deficit += k * quantum * int64(max(q.t.cfg.Weight, 1))
		}
	}
}

// position is the index of the first tenant in ring whose ID is at least id,
// or 0 if there is none.
func position(ring []*queue, id TenantID) int {
	for i, q := range ring {
		if q.t.cfg.ID >= id {
			return i
		}
	}
	return 0
}

// after is the index of the first tenant in ring whose ID is above id,
// wrapping to 0.
func after(ring []*queue, id TenantID) int {
	for i, q := range ring {
		if q.t.cfg.ID > id {
			return i
		}
	}
	return 0
}

// ceilDiv is ⌈a ÷ b⌉ for b > 0; it is 1 when a ≤ 0, so a top-up is never
// empty.
func ceilDiv(a, b int64) int64 {
	if a <= 0 {
		return 1
	}
	return (a + b - 1) / b
}
