package main

import (
	"context"
	"encoding/json"
	"errors"
	"maps"
	"math"
	"net/http"
	"strconv"
	"sync"
	"time"

	"github.com/coder/websocket"
	"github.com/coder/websocket/wsjson"
)

const (
	fallbackInterval  = 10 * time.Second
	maxReconnect      = 30 * time.Second
	fallbackFreshness = 35 * time.Second
	pingInterval      = 20 * time.Second
	maxFetchers       = 16
)

type connection string

const (
	connecting   connection = "正在连接 Home Assistant"
	needsAuth    connection = "需要在「接入」授权"
	disconnected connection = "Home Assistant 连接中断"
	restReady    connection = "已连接 · REST 更新"
	wsReady      connection = "已连接 · 实时更新"
)

type session struct {
	notifyStatus   func()
	ctx            context.Context
	cancel         context.CancelFunc
	config         config
	ha             *haClient
	mu             sync.RWMutex
	status         connection
	updated        time.Time
	baselineAt     time.Time
	states         map[string]haState
	trends         map[string][]float64
	sensorRegistry map[string]registryEntry
}

func newSession(ctx context.Context, c config, token string) *session {
	ctx, cancel := context.WithCancel(ctx)
	return &session{ctx: ctx, cancel: cancel, config: c, ha: newHA(c.base, token),
		status: connecting, states: make(map[string]haState), trends: make(map[string][]float64)}
}

func (s *session) close() {
	s.cancel()
	s.ha.http.CloseIdleConnections()
}

func (s *session) setStatus(status connection) {
	s.mu.Lock()
	changed := s.setStatusLocked(status)
	s.mu.Unlock()
	if changed && s.notifyStatus != nil {
		s.notifyStatus()
	}
}

func (s *session) setStatusLocked(status connection) bool {
	if s.status == status || s.status == needsAuth {
		return false
	}
	s.status = status
	if status == needsAuth {
		clear(s.states)
		clear(s.trends)
		clear(s.sensorRegistry)
		s.updated = time.Time{}
		s.baselineAt = time.Time{}
		s.cancel()
	}
	return true
}

func (s *session) readyLocked() bool {
	return s.status == wsReady || (s.status == restReady && time.Since(s.baselineAt) <= fallbackFreshness)
}

func (s *session) recordLocked(state haState) bool {
	if s.status == needsAuth {
		return false
	}
	id := state.ID
	prior := s.states[id]
	if state.Updated.Before(prior.Updated) {
		return false
	}
	if m := s.config.sensors[id]; m.Trend && state.Value != prior.Value {
		if v, ok := metricNumber(state.Value); ok {
			points := s.trends[id]
			if len(points) == maxTrend {
				points = points[1:]
			}
			s.trends[id] = append(points, v)
		}
	}
	s.states[id] = state
	return true
}

func (s *session) update(state haState) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.recordLocked(state) {
		s.updated = time.Now()
	}
}

func metricNumber(raw string) (float64, bool) {
	value, err := strconv.ParseFloat(raw, 64)
	return value, err == nil && !math.IsNaN(value) && !math.IsInf(value, 0)
}

type observation struct {
	state haState
	err   error
}

func (h *haClient) fetch(ctx context.Context, ids []string) []observation {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	results := make([]observation, len(ids))
	jobs := make(chan int, len(ids))
	for i := range ids {
		jobs <- i
	}
	close(jobs)
	var workers sync.WaitGroup
	for range min(len(ids), maxFetchers) {
		workers.Add(1)
		go func() {
			defer workers.Done()
			for i := range jobs {
				if ctx.Err() != nil {
					results[i].err = errOffline
					continue
				}
				state, err := h.state(ctx, ids[i])
				results[i] = observation{state, err}
				if errors.Is(err, errAuth) {
					cancel()
				}
			}
		}()
	}
	workers.Wait()
	return results
}

func authenticationRejected(results []observation) bool {
	for _, observed := range results {
		if errors.Is(observed.err, errAuth) {
			return true
		}
	}
	return false
}

func (s *session) baseline(status connection) error {
	ctx, cancel := context.WithTimeout(s.ctx, 2*requestTimeout)
	defer cancel()
	// The authenticated API probe also covers an empty allowlist.
	if status == restReady {
		if err := s.ha.request(ctx, http.MethodGet, "/api/", nil, nil); err != nil {
			return err
		}
	}
	s.mu.RLock()
	before := maps.Clone(s.states)
	s.mu.RUnlock()
	results := s.ha.fetch(ctx, s.config.ids)
	if authenticationRejected(results) {
		return errAuth
	}
	for _, observed := range results {
		if errors.Is(observed.err, errOffline) {
			return errOffline
		}
	}
	s.mu.Lock()
	if s.status == needsAuth {
		s.mu.Unlock()
		return errAuth
	}
	for i, observed := range results {
		id := s.config.ids[i]
		if observed.err == nil {
			s.recordLocked(observed.state)
		} else if s.states[id] == before[id] {
			// A missing entity must not erase a newer concurrent observation.
			delete(s.states, id)
		}
	}
	s.updated = time.Now()
	s.baselineAt = s.updated
	changed := s.setStatusLocked(status)
	s.mu.Unlock()
	if changed && s.notifyStatus != nil {
		s.notifyStatus()
	}
	return nil
}

func (s *session) syncREST() bool {
	err := s.baseline(restReady)
	if errors.Is(err, errAuth) {
		s.setStatus(needsAuth)
		return false
	}
	if err != nil {
		s.setStatus(disconnected)
	}
	return s.ctx.Err() == nil
}

func (s *session) run() {
	defer s.ha.http.CloseIdleConnections()
	var lastFallback time.Time
	backoff := time.Second
	for s.ctx.Err() == nil {
		conn, err := s.ha.subscribe(s.ctx)
		if err == nil {
			// Read the baseline after subscribing so watch can drain any changes
			// queued while the REST requests were in flight.
			err = s.baseline(wsReady)
			if err == nil {
				backoff = time.Second
				lastFallback = time.Time{}
				err = s.watch(conn)
				if !errors.Is(err, errAuth) {
					s.setStatus(disconnected)
				}
			}
			conn.CloseNow()
		}
		if errors.Is(err, errAuth) {
			s.setStatus(needsAuth)
			return
		}
		if s.ctx.Err() == nil && time.Since(lastFallback) >= fallbackInterval {
			lastFallback = time.Now()
			if !s.syncREST() {
				return
			}
		}
		// Keep REST polling on schedule even when websocket reconnects back off.
		end := time.Now().Add(backoff)
		for s.ctx.Err() == nil && time.Now().Before(end) {
			delay := min(time.Until(end), time.Until(lastFallback.Add(fallbackInterval)))
			if delay <= 0 {
				lastFallback = time.Now()
				if !s.syncREST() {
					return
				}
				continue
			}
			timer := time.NewTimer(delay)
			select {
			case <-timer.C:
			case <-s.ctx.Done():
				timer.Stop()
			}
		}
		backoff = min(backoff*2, maxReconnect)
	}
}

func (s *session) watch(conn *websocket.Conn) error {
	ctx, cancel := context.WithCancel(s.ctx)
	defer cancel()
	if len(s.config.metrics) != 0 {
		ids := make([]string, 0, len(s.config.metrics))
		for _, m := range s.config.metrics {
			ids = append(ids, m.ID)
		}
		requestCtx, stop := context.WithTimeout(ctx, requestTimeout)
		err := wsjson.Write(requestCtx, conn, map[string]any{
			"id": sensorRegistryRequest, "type": "config/entity_registry/get_entries", "entity_ids": ids,
		})
		stop()
		if err != nil {
			return errOffline
		}
	}
	done := make(chan struct{})
	go func() {
		defer close(done)
		ticker := time.NewTicker(pingInterval)
		defer ticker.Stop()
		for {
			select {
			case <-ticker.C:
				pingCtx, stop := context.WithTimeout(ctx, requestTimeout)
				err := conn.Ping(pingCtx)
				stop()
				if err != nil {
					cancel()
					return
				}
			case <-ctx.Done():
				return
			}
		}
	}()
	defer func() {
		cancel()
		<-done
	}()
	for {
		var message wsFrame
		if err := wsjson.Read(ctx, conn, &message); err != nil {
			return errOffline
		}
		if message.Type == "auth_invalid" {
			return errAuth
		}
		if message.ID == sensorRegistryRequest && message.Type == "result" && message.Success {
			var entries map[string]registryEntry
			if err := json.Unmarshal(message.Result, &entries); err == nil {
				s.mu.Lock()
				if s.status != needsAuth {
					for id := range entries {
						if s.config.sensors[id].ID == "" {
							delete(entries, id)
						}
					}
					s.sensorRegistry = entries
				}
				s.mu.Unlock()
			}
			continue
		}
		if message.ID != stateSubscription || message.Type != "event" || message.Event.Type != "state_changed" {
			continue
		}
		id, state := message.Event.Data.ID, message.Event.Data.State
		if s.config.devices[id].ID == "" && s.config.sensors[id].ID == "" {
			continue
		}
		if state != nil && state.ID == id && !state.Updated.IsZero() {
			s.update(*state)
		} else if state == nil && !message.Event.Fired.IsZero() {
			// Remember the removal revision while draining events queued during baseline reads.
			s.update(haState{ID: id, Updated: message.Event.Fired})
		}
	}
}
