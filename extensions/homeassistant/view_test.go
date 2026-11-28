package main

import (
	"encoding/json"
	"fmt"
	"math"
	"strings"
	"testing"
	"time"
)

func TestViewAndSnapshotStayWithinProtocolBudget(t *testing.T) {
	c := config{
		devices: make(map[string]entity),
		sensors: make(map[string]metric),
	}
	base, err := parseBaseURL("")
	if err != nil {
		t.Fatal(err)
	}
	c.base = base
	for i := range maxRows {
		c.metrics = append(c.metrics, metric{ID: fmt.Sprintf("sensor.example_%d", i),
			Label: strings.Repeat("<", 80), Unit: strings.Repeat("&", 20), Snapshot: true, Trend: true})
	}
	if err := c.validate(); err != nil {
		t.Fatal(err)
	}
	s := newSession(t.Context(), c, fixtureToken)
	t.Cleanup(s.close)
	s.status = wsReady
	now := time.Now().UTC()
	for _, m := range c.metrics {
		s.states[m.ID] = haState{ID: m.ID, Value: "1e200", Updated: now}
		for i := range maxTrend {
			s.trends[m.ID] = append(s.trends[m.ID], math.MaxFloat64-float64(i)*1e299)
		}
	}
	panel := s.render()
	raw, err := json.Marshal(panel)
	if err != nil || len(raw) > maxView || len(panel.Sections[0].Rows) != maxRows ||
		len(panel.Sections[0].Rows[0].Trend) != maxTrend {
		t.Fatalf("invalid view at limits: %d bytes, error %v", len(raw), err)
	}
	snapshot, rpcErr := s.read("snapshot")
	if rpcErr != nil {
		t.Fatal(rpcErr)
	}
	raw, err = json.Marshal(snapshot)
	if err != nil || len(raw) > maxRead || snapshot.Markdown == "" || !snapshot.DataAt.Equal(now) ||
		strings.Contains(snapshot.Markdown, "连接状态") {
		t.Fatalf("invalid snapshot at limits: %d bytes, error %v", len(raw), err)
	}
}
