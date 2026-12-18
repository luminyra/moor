package moor

import (
	"context"
	"errors"
	"time"
)

// Wait blocks until the server stops: it returns nil after Shutdown or
// Close once every connection has ended, or a listener's failure as soon as
// it happens.
func (s *Server) Wait() error {
	s.mu.Lock()
	started := s.started
	s.mu.Unlock()
	if !started {
		return errors.New("moor: server has not started")
	}
	select {
	case <-s.done:
	case err := <-s.failed:
		return err
	}
	s.loops.Wait()
	s.conns.Wait()
	if s.inbox != nil {
		return s.inbox.Wait()
	}
	return nil
}

// Shutdown drains the node. It stops accepting connections, asks the
// connected clients to reconnect elsewhere with a Close frame of
// ReasonReconnect, at DrainRate so that the other nodes do not see a
// reconnection storm, and waits for them to leave, removing their routes.
// It then stops receiving from other nodes. When ctx ends first, it closes
// the remaining connections at once and returns ctx.Err().
func (s *Server) Shutdown(ctx context.Context) error {
	if !s.stop() {
		return nil
	}
	total := s.count.Load()
	s.logger.Info("moor: draining", "connections", total)
	if err := s.drain(ctx, total); err != nil {
		s.Close()
		return err
	}
	s.stopJanitor()
	var err error
	if s.inbox != nil {
		err = s.inbox.Shutdown(ctx)
	}
	s.loops.Wait()
	s.cancel()
	return err
}

// Close closes every connection and listener at once, without Close frames.
// Each connection still removes its route as it ends.
func (s *Server) Close() error {
	if !s.stop() {
		return nil
	}
	s.cancel()
	reg := s.reg.Load()
	var conns []*Conn
	for i := range shardCount {
		conns = reg.snapshot(i, conns[:0])
		for _, c := range conns {
			c.abort(ReasonReconnect)
		}
	}
	s.stopJanitor()
	if s.inbox != nil {
		s.inbox.Close()
	}
	return nil
}

// stop stops accepting connections and aborts those still authenticating.
// It reports whether the server was started.
func (s *Server) stop() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.started {
		return false
	}
	if !s.draining {
		s.draining = true
		close(s.done)
		for ln := range s.listeners {
			ln.Close()
		}
		if s.http != nil {
			s.http.Close()
		}
	}
	for t := range s.pending {
		t.close()
	}
	return true
}

func (s *Server) stopJanitor() {
	s.stopOnce.Do(func() { close(s.janitorOn) })
}

// drain asks the connections to reconnect at the drain rate and waits for
// them to end.
func (s *Server) drain(ctx context.Context, total int64) error {
	rate := s.drainRate(ctx, total)
	batch, interval := 1, time.Second/time.Duration(rate)
	if rate >= 100 {
		batch, interval = rate/100, 10*time.Millisecond
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	reg := s.reg.Load()
	sent := 0
	var conns []*Conn
	for i := range shardCount {
		conns = reg.snapshot(i, conns[:0])
		for _, c := range conns {
			if !c.open() {
				continue
			}
			c.Close(ReasonReconnect, s.DrainHint)
			if sent++; sent%batch == 0 {
				select {
				case <-ticker.C:
				case <-ctx.Done():
					return ctx.Err()
				}
			}
		}
	}
	ended := make(chan struct{})
	go func() {
		s.conns.Wait()
		close(ended)
	}()
	select {
	case <-ended:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (s *Server) drainRate(ctx context.Context, total int64) int {
	if s.DrainRate > 0 {
		return s.DrainRate
	}
	if deadline, ok := ctx.Deadline(); ok && total > 0 {
		if window := time.Until(deadline) * 8 / 10; window > 0 {
			return max(int(float64(total)/window.Seconds())+1, 100)
		}
	}
	return 1000
}

// janitor visits the registry shards in turn, spreading one round over a
// fraction of the idle timeout and route TTL. In each shard it closes idle
// and expired connections and refreshes routes, instead of keeping a timer
// per connection.
func (s *Server) janitor() {
	period := s.idleTimeout
	if s.Locator != nil {
		period = min(period, s.routeTTL)
	}
	period = max(period/8, time.Millisecond)
	step := max(period/shardCount, 10*time.Millisecond)
	per := min(int((shardCount*step+period-1)/period), shardCount)
	ticker := time.NewTicker(step)
	defer ticker.Stop()
	next := 0
	for {
		select {
		case <-s.janitorOn:
			return
		case <-ticker.C:
		}
		for range per {
			s.sweep(next, time.Now())
			next = (next + 1) % shardCount
		}
	}
}

// sweep checks the connections of shard i at now.
func (s *Server) sweep(i int, now time.Time) {
	idleBefore := now.Add(-s.idleTimeout).UnixNano()
	leaseBefore := now.Add(-s.routeTTL / 3).UnixNano()
	var idle, expired, stale []*Conn
	sh := &s.reg.Load().shards[i]
	sh.mu.RLock()
	for _, list := range sh.users {
		for _, c := range list {
			switch {
			case c.seen.Load() < idleBefore:
				idle = append(idle, c)
			case expiredAt(c.expires(), now):
				expired = append(expired, c)
			case s.Locator != nil && c.leased.Load() < leaseBefore:
				stale = append(stale, c)
			}
		}
	}
	sh.mu.RUnlock()
	for _, c := range idle {
		c.Close(ReasonIdle, "idle timeout")
	}
	for _, c := range expired {
		c.Close(ReasonExpired, "identity expired")
	}
	if len(stale) == 0 {
		return
	}
	routes := make([]Route, len(stale))
	for i, c := range stale {
		routes[i] = c.route()
	}
	ctx, cancel := context.WithTimeout(s.base, s.writeTimeout)
	defer cancel()
	if err := s.Locator.Register(ctx, s.routeTTL, routes...); err != nil {
		s.logger.Warn("moor: route refresh failed", "routes", len(routes), "err", err)
		return
	}
	var changed []Route
	for i, c := range stale {
		c.leased.Store(now.UnixNano())
		if r := c.route(); r.Background != routes[i].Background {
			changed = append(changed, r) // SetBackground ran meanwhile.
		}
	}
	if len(changed) > 0 {
		if err := s.Locator.Register(ctx, s.routeTTL, changed...); err != nil {
			s.logger.Warn("moor: route refresh failed", "routes", len(changed), "err", err)
		}
	}
}

func expiredAt(expires, now time.Time) bool {
	return !expires.IsZero() && !now.Before(expires)
}
