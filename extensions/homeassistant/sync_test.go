package main

import (
	"slices"
	"testing"
	"time"
)

func TestSessionStartupSubscribesBeforeOneBaseline(t *testing.T) {
	f := newFixtureHA(t)
	f.mu.Lock()
	baselineSensor := f.states[fixtureSensor]
	freshSensor := baselineSensor
	freshSensor.Value = "14"
	freshSensor.Updated = freshSensor.Updated.Add(time.Second)
	baselineSwitch := f.states[fixtureSwitch]
	removal := fixtureEvent(fixtureSwitch, nil)
	removal.Event.Fired = baselineSwitch.Updated.Add(time.Second)
	freshLight := f.states[fixtureLight]
	freshLight.Value = "on"
	freshLight.Updated = freshLight.Updated.Add(time.Second)
	f.startupEvents = []wsFrame{
		fixtureEvent(fixtureSensor, &freshSensor),
		fixtureEvent(fixtureSensor, &baselineSensor),
		removal,
		fixtureEvent(fixtureSwitch, &baselineSwitch),
		fixtureEvent(fixtureLight, &freshLight),
	}
	f.mu.Unlock()
	a := fixtureApp(t, new(fixtureHost), f.url)
	authorizeFixture(t, a)
	s := a.session.Load()
	waitUntil(t, func() bool {
		s.mu.RLock()
		defer s.mu.RUnlock()
		return s.status == wsReady && s.states[fixtureLight].Updated.Equal(freshLight.Updated)
	})
	s.mu.RLock()
	sensor, removed := s.states[fixtureSensor], s.states[fixtureSwitch]
	trend := slices.Clone(s.trends[fixtureSensor])
	s.mu.RUnlock()
	if sensor.Value != freshSensor.Value || removed.Value != "" || !removed.Updated.Equal(removal.Event.Fired) || !slices.Equal(trend, []float64{12, 14}) {
		t.Fatalf("queued events and baseline were not merged in revision order: sensor=%+v removal=%+v trend=%v", sensor, removed, trend)
	}
	checkStartupRequests(t, f, s.config.ids, []string{"GET /api/", "GET /api/websocket"})
}

func TestSessionStartupFallsBackWhenSubscriptionTimesOut(t *testing.T) {
	f := newFixtureHA(t)
	canceled := make(chan struct{}, 1)
	f.mu.Lock()
	f.stallWS = canceled
	f.mu.Unlock()
	a := fixtureApp(t, new(fixtureHost), f.url)
	s := newSession(t.Context(), a.config, fixtureToken)
	s.ha.subscribeTimeout = 100 * time.Millisecond
	done := make(chan struct{})
	go func() {
		defer close(done)
		s.run()
	}()
	t.Cleanup(func() {
		s.close()
		<-done
	})
	waitUntil(t, func() bool {
		select {
		case <-canceled:
			return true
		default:
			return false
		}
	})
	waitUntil(t, func() bool { return s.render().Status == restReady && readHas(s, "snapshot", "12 kWh") })
	checkStartupRequests(t, f, s.config.ids, []string{"GET /api/websocket", "GET /api/"})
}

func checkStartupRequests(t *testing.T, f *fixtureHA, ids, prefix []string) {
	t.Helper()
	f.mu.Lock()
	requests := slices.Clone(f.requests)
	f.mu.Unlock()
	if len(requests) != len(prefix)+len(ids) || !slices.Equal(requests[:len(prefix)], prefix) {
		t.Fatalf("startup requests = %v, want prefix %v and one GET per entity", requests, prefix)
	}
	entities := requests[len(prefix):]
	want := make([]string, 0, len(ids))
	for _, id := range ids {
		want = append(want, "GET /api/states/"+id)
	}
	slices.Sort(entities)
	slices.Sort(want)
	if !slices.Equal(entities, want) {
		t.Fatalf("startup entity requests = %v, want %v", entities, want)
	}
}
