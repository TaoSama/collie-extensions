package main

import (
	"encoding/json"
	"fmt"
	"math"
	"strings"
	"testing"
	"time"
)

func TestMetricDisplayPrecision(t *testing.T) {
	for _, tc := range []struct {
		name, state, registry, want string
	}{
		{"float tail", `{"state":"24.700001"}`, `{}`, "24.7 °C"},
		{"configured zero wins", `{"state":"24.7"}`, `{"display_precision":0,"suggested_display_precision":3}`, "25 °C"},
		{"suggested precision", `{"state":"24.7"}`, `{"suggested_display_precision":3}`, "24.700 °C"},
		{"negative midpoint", `{"state":"-24.5"}`, `{"display_precision":0}`, "-25 °C"},
		{"default negative zero", `{"state":"-0.001"}`, `{}`, "0 °C"},
		{"fixed negative zero", `{"state":"-0.04"}`, `{"display_precision":1}`, "0.0 °C"},
		{"negative zero state", `{"state":"-0"}`, `{}`, "0 °C"},
		{"negative zero state with explicit precision", `{"state":"-0"}`, `{"display_precision":2}`, "0.00 °C"},
		{"default integer scientific notation", `{"state":"1e6"}`, `{}`, "1e+06 °C"},
		{"fixed integer below scientific limit", `{"state":"999999999999999"}`, `{"display_precision":2}`, "999999999999999.00 °C"},
		{"large negative value", `{"state":"-1e15"}`, `{"display_precision":2}`, "-1e+15 °C"},
		{"default fraction above scientific limit", `{"state":"1000000000000000.5"}`, `{}`, "1.0000000000000005e+15 °C"},
		{"maximum precision", `{"state":"24.7"}`, `{"display_precision":12}`, "24.700000000000 °C"},
		{"state precision", `{"state":"-24.700001","attributes":{"display_precision":1}}`, `{}`, "-24.7 °C"},
		{"bad metadata", `{"state":"24.700001","attributes":{"display_precision":"invalid"}}`, `{"display_precision":13}`, "24.7 °C"},
		{"unavailable", `{"state":"unavailable"}`, `{"display_precision":1}`, noData},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var state haState
			if err := json.Unmarshal([]byte(tc.state), &state); err != nil {
				t.Fatal(err)
			}
			var registry sensorDisplayOptions
			if err := json.Unmarshal([]byte(tc.registry), &registry); err != nil {
				t.Fatal(err)
			}
			if got := metricValue(metric{Unit: "°C"}, state, registry); got != tc.want {
				t.Fatalf("metric value = %q, want %q", got, tc.want)
			}
		})
	}
}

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
	precision := displayPrecision(1)
	for _, m := range c.metrics {
		s.states[m.ID] = haState{ID: m.ID, Value: "1e200", Updated: now,
			Attributes: sensorDisplayOptions{Display: &precision}}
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

func TestAddTrendsSkipsEncodingWithoutEligibleSeries(t *testing.T) {
	s := &session{
		config: config{metrics: []metric{{ID: fixtureSensor}, {ID: fixturePrivate}}},
		trends: map[string][]float64{fixtureSensor: {1}, fixturePrivate: {1, 2}},
	}
	rows := []row{{Value: "1"}, {Value: noData}}
	v := panel(wsReady)
	v.add(section{Title: "指标", Rows: rows})

	allocations := testing.AllocsPerRun(100, func() { v.addTrends(s, rows) })
	if allocations != 0 {
		t.Fatalf("addTrends allocated without an eligible series: %g allocations", allocations)
	}
	if len(rows[0].Trend) != 0 || len(rows[1].Trend) != 0 {
		t.Fatalf("unexpected trends: %+v", rows)
	}
}

func TestAddTrendsAtViewBudgetBoundary(t *testing.T) {
	s := &session{
		config: config{metrics: []metric{{ID: fixtureSensor}}},
		trends: map[string][]float64{fixtureSensor: {1, 2}},
	}
	for _, tc := range []struct {
		name  string
		extra int
	}{
		{"exact fit", 0},
		{"one byte over", 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rows := []row{{Kind: "metric", Value: "2"}}
			v := panel(wsReady)
			v.add(section{Title: "指标", Rows: rows})
			base, err := json.Marshal(v)
			if err != nil {
				t.Fatal(err)
			}
			rows[0].Label = strings.Repeat("x", maxView-len(base)-len(`,"trend":[1,2]`)+tc.extra)
			v.addTrends(s, rows)

			raw, err := json.Marshal(v)
			if err != nil {
				t.Fatal(err)
			}
			if hasTrend := len(rows[0].Trend) != 0; hasTrend != (tc.extra == 0) ||
				len(raw) > maxView || (hasTrend && len(raw) != maxView) {
				t.Fatalf("encoded view size = %d, trend = %v", len(raw), rows[0].Trend)
			}
		})
	}
}
