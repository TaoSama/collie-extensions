package main

import (
	"encoding/json"
	"fmt"
	"math"
	"strconv"
	"strings"
	"time"
)

type view struct {
	Version   int        `json:"version"`
	Status    connection `json:"status,omitempty"`
	UpdatedAt time.Time  `json:"updated_at,omitzero"`
	Sections  []section  `json:"sections"`
}

type section struct {
	Title string `json:"title"`
	Rows  []row  `json:"rows"`
}

type row struct {
	Kind   string    `json:"kind"`
	Label  string    `json:"label"`
	Value  string    `json:"value,omitempty"`
	Detail string    `json:"detail,omitempty"`
	Trend  []float64 `json:"trend,omitempty"`
	Action *button   `json:"action,omitempty"`
}

type button struct {
	ID       string `json:"id"`
	Label    string `json:"label"`
	Disabled bool   `json:"disabled,omitempty"`
}

type readResult struct {
	Markdown string    `json:"markdown"`
	DataAt   time.Time `json:"data_at,omitzero"`
}

const noData = "暂无数据"

func panel(status connection) view {
	return view{Version: 1, Status: status, Sections: []section{}}
}

func (s *session) render() view {
	s.mu.RLock()
	defer s.mu.RUnlock()
	status, ready := s.connectionLocked()
	out := panel(status)
	out.UpdatedAt = s.updated
	favorites := section{Title: "常用设备"}
	ungrouped := section{Title: "设备"}
	byRoom := make(map[string][]row)
	for i, e := range s.config.entities {
		state := s.states[e.ID].Value
		item := row{Kind: "text", Label: e.Label, Value: displayState(state)}
		if e.Control && canControl(e.ID) && binaryState(state) {
			target := "on"
			if state == "on" {
				target = "off"
			}
			item.Action = &button{ID: deviceAction(i, target), Label: operationLabel(target), Disabled: !ready}
		}
		if e.Favorite {
			favorites.Rows = append(favorites.Rows, item)
		}
		if e.Room != "" {
			byRoom[e.Room] = append(byRoom[e.Room], item)
		} else if !e.Favorite {
			ungrouped.Rows = append(ungrouped.Rows, item)
		}
	}
	out.add(favorites)
	for _, room := range s.config.rooms {
		out.add(section{Title: room.Label, Rows: byRoom[room.ID]})
	}
	out.add(ungrouped)
	scenes := section{Title: "快捷场景"}
	for i, sc := range s.config.scenes {
		enabled := ready
		for _, e := range sc.Effects {
			enabled = enabled && binaryState(s.states[e.Entity].Value)
		}
		scenes.Rows = append(scenes.Rows, row{Kind: "text", Label: sc.Label,
			Action: &button{ID: sceneAction(i), Label: "应用", Disabled: !enabled}})
	}
	out.add(scenes)
	metrics := section{Title: "能耗与传感器"}
	for _, m := range s.config.metrics {
		state := s.states[m.ID]
		item := row{Kind: "metric", Label: m.Label, Value: metricValue(m, state, s.sensorRegistry[m.ID].Options.Sensor)}
		if item.Value != noData {
			item.Detail = "数据时间 · " + state.Updated.Format(time.RFC3339)

		}
		metrics.Rows = append(metrics.Rows, item)
	}
	if len(metrics.Rows) != 0 {
		out.add(metrics)
		out.addTrends(s, metrics.Rows)
	}
	return out
}

// Reserve space for every configured row first, then add whole trend series
// in configuration order as long as the encoded view fits the host budget.
func (v *view) addTrends(s *session, rows []row) {
	var remaining int
	measured := false
	for i, m := range s.config.metrics {
		points := s.trends[m.ID]
		if rows[i].Value == noData || len(points) < 2 {
			continue
		}
		raw, err := json.Marshal(points)
		if err != nil {
			continue
		}
		if !measured {
			base, err := json.Marshal(v)
			if err != nil {
				return
			}
			remaining = maxView - len(base)
			measured = true
		}
		size := len(raw) + len(`,"trend":`)
		if size <= remaining {
			rows[i].Trend = append([]float64(nil), points...)
			remaining -= size
		}
	}
}

func (v *view) add(s section) {
	if len(s.Rows) != 0 {
		v.Sections = append(v.Sections, s)
	}
}

func displayState(state string) string {
	switch state {
	case "on":
		return "开启"
	case "off":
		return "关闭"
	case "open":
		return "打开"
	case "closed":
		return "闭合"
	case "locked":
		return "已锁定"
	case "unlocked":
		return "未锁定"
	case "unavailable":
		return "不可用"
	default:
		return noData
	}
}

func operationLabel(state string) string {
	if state == "on" {
		return "打开"
	}
	return "关闭"
}

const (
	defaultFractionDigits = 2
	fixedPointLimit       = 1e15
)

func metricValue(m metric, state haState, registry sensorDisplayOptions) string {
	value, ok := metricNumber(state.Value)
	if !ok {
		return noData
	}
	digits := -1
	for _, precision := range []*displayPrecision{registry.Display, state.Attributes.Display, registry.Suggested, state.Attributes.Suggested} {
		if precision != nil && *precision >= 0 {
			digits = int(*precision)
			break
		}
	}
	var out string
	switch {
	case digits >= 0:
		out = formatMetricNumber(value, digits)
	case math.Trunc(value) != value:
		out = strings.TrimRight(strings.TrimRight(formatMetricNumber(value, defaultFractionDigits), "0"), ".")
	default:
		out = strconv.FormatFloat(value, 'g', -1, 64)
	}
	if strings.Trim(out, "-0.") == "" {
		out = strings.TrimPrefix(out, "-")
	}
	if m.Unit != "" {
		out += " " + m.Unit
	}
	return out
}

func formatMetricNumber(value float64, digits int) string {
	if math.Abs(value) >= fixedPointLimit {
		return strconv.FormatFloat(value, 'g', -1, 64)
	}
	scale := math.Pow10(digits)
	scaled := value * scale
	// Round decimal midpoints away from zero, like the display formatter.
	if _, fraction := math.Modf(scaled); math.Abs(fraction) == 0.5 {
		value = math.Round(scaled) / scale
	}
	return strconv.FormatFloat(value, 'f', digits, 64)
}

func (s *session) read(purpose string) (readResult, *rpcError) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	status, ready := s.connectionLocked()
	if purpose == "snapshot" && !ready {
		if status == needsAuth {
			return readResult{}, failure("not_signed_in", string(needsAuth))
		}
		return readResult{}, failure("not_ready", string(status))
	}
	var result readResult
	var text strings.Builder
	// Account for JSON string escaping as done by the wire encoder.
	remaining := maxRead - 128
	appendLine := func(line string, updated time.Time) bool {
		raw, err := json.Marshal(line)
		if err != nil || len(raw)-2 > remaining {
			return false
		}
		remaining -= len(raw) - 2
		text.WriteString(line)
		result.DataAt = latest(result.DataAt, updated)
		return true
	}
	if purpose != "snapshot" {
		appendLine(fmt.Sprintf("连接状态：%s\n\n", status), time.Time{})
		for _, e := range s.config.entities {
			if e.Share {
				state := s.states[e.ID]
				line := fmt.Sprintf("- %s：%s\n", escapeMarkdown(e.Label), displayState(state.Value))
				if !appendLine(line, state.Updated) {
					break
				}
			}
		}
	}
	for _, m := range s.config.metrics {
		if (purpose == "snapshot" && !m.Snapshot) || (purpose != "snapshot" && !m.Share) {
			continue
		}
		state := s.states[m.ID]
		value := metricValue(m, state, s.sensorRegistry[m.ID].Options.Sensor)
		if value == noData {
			if purpose != "snapshot" {
				appendLine(fmt.Sprintf("- %s：%s\n", escapeMarkdown(m.Label), noData), time.Time{})
			}
			continue
		}
		line := fmt.Sprintf("- %s：%s（%s）\n", escapeMarkdown(m.Label), escapeMarkdown(value), state.Updated.Format(time.RFC3339))
		if !appendLine(line, state.Updated) {
			break
		}
	}
	result.Markdown = text.String()
	return result, nil
}

var markdownPunctuation = strings.NewReplacer(
	"\\", "\\\\", "<", "\\<", ">", "\\>", "[", "\\[", "]", "\\]", "*", "\\*", "_", "\\_", "`", "\\`",
	"&", "\\&", "!", "\\!", "#", "\\#", "~", "\\~", "|", "\\|",
)

func escapeMarkdown(s string) string { return markdownPunctuation.Replace(s) }

func latest(a, b time.Time) time.Time {
	if b.After(a) {
		return b
	}
	return a
}
