package main

import (
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/url"
	"regexp"
	"strings"
	"unicode"
	"unicode/utf8"
)

const (
	defaultURL      = "http://127.0.0.1:8123"
	viewID          = "overview"
	maxRows         = 80
	maxTrend        = 32
	maxView         = 64 << 10
	maxRead         = 32 << 10
	maxSceneEffects = 8
)

var (
	entityID  = regexp.MustCompile(`^[a-z][a-z0-9_]{0,31}\.[a-z0-9_]{1,80}$`)
	roomID    = regexp.MustCompile(`^[a-z0-9][a-z0-9-]{0,31}$`)
	errConfig = errors.New("配置无效，请检查接入设置")
)

type room struct {
	ID    string `json:"id"`
	Label string `json:"label"`
}

type entity struct {
	ID       string `json:"id"`
	Label    string `json:"label"`
	Room     string `json:"room"`
	Favorite bool   `json:"favorite"`
	Share    bool   `json:"share"`
	Control  bool   `json:"control"`
}

type metric struct {
	ID       string `json:"id"`
	Label    string `json:"label"`
	Unit     string `json:"unit"`
	Share    bool   `json:"share"`
	Snapshot bool   `json:"snapshot"`
	Trend    bool   `json:"trend"`
}

type effect struct {
	Entity string `json:"entity"`
	State  string `json:"state"`
}

type scene struct {
	Label   string   `json:"label"`
	Effects []effect `json:"effects"`
}

type config struct {
	base     *url.URL
	rooms    []room
	entities []entity
	scenes   []scene
	metrics  []metric
	ids      []string
	devices  map[string]entity
	sensors  map[string]metric
}

func parseConfig(raw json.RawMessage) (config, error) {
	var in struct {
		BaseURL  string `json:"base_url"`
		Rooms    string `json:"rooms"`
		Entities string `json:"entities"`
		Scenes   string `json:"scenes"`
		Metrics  string `json:"energy_sensors"`
	}
	c := config{devices: make(map[string]entity), sensors: make(map[string]metric)}
	if len(raw) != 0 && json.Unmarshal(raw, &in) != nil {
		return c, errConfig
	}
	base, err := parseBaseURL(in.BaseURL)
	if err != nil {
		return c, err
	}
	c.base = base
	if !parseList(in.Rooms, &c.rooms) || !parseList(in.Entities, &c.entities) ||
		!parseList(in.Scenes, &c.scenes) || !parseList(in.Metrics, &c.metrics) {
		return c, errConfig
	}
	if err := c.validate(); err != nil {
		return c, err
	}
	return c, nil
}

func parseBaseURL(value string) (*url.URL, error) {
	if value == "" {
		value = defaultURL
	}
	u, err := url.Parse(value)
	if err != nil || u.Hostname() == "" || u.User != nil || u.Opaque != "" ||
		strings.ContainsAny(value, "?#") || (u.Path != "" && u.Path != "/") || u.RawPath != "" {
		return nil, errConfig
	}
	host := u.Hostname()
	// Only a literal loopback address can use cleartext, independent of DNS.
	if u.Scheme != "https" && !(u.Scheme == "http" && net.ParseIP(host).IsLoopback()) {
		return nil, errConfig
	}
	u.Path = ""
	return u, nil
}

func parseList[T any](value string, dst *[]T) bool {
	if value == "" {
		return true
	}
	if len(value) > maxView {
		return false
	}
	dec := json.NewDecoder(strings.NewReader(value))
	dec.DisallowUnknownFields()
	return dec.Decode(dst) == nil && dec.Decode(new(any)) == io.EOF
}

func (c *config) validate() error {
	if len(c.rooms) > 24 || len(c.entities)+len(c.metrics)+len(c.scenes) > maxRows {
		return errConfig
	}
	rooms := make(map[string]bool)
	for _, r := range c.rooms {
		if !roomID.MatchString(r.ID) || !validLabel(r.Label, 80) || rooms[r.ID] {
			return errConfig
		}
		rooms[r.ID] = true
	}
	rows := len(c.entities) + len(c.metrics) + len(c.scenes)
	for _, e := range c.entities {
		if !entityID.MatchString(e.ID) || !validLabel(e.Label, 80) || c.devices[e.ID].ID != "" ||
			(e.Room != "" && !rooms[e.Room]) || (e.Control && !canControl(e.ID)) {
			return errConfig
		}
		// Favorites also shown in their room take two places in the view.
		if e.Favorite && e.Room != "" {
			rows++
		}
		c.devices[e.ID] = e
		c.ids = append(c.ids, e.ID)
	}
	if rows > maxRows {
		return errConfig
	}
	for _, m := range c.metrics {
		if !entityID.MatchString(m.ID) || !strings.HasPrefix(m.ID, "sensor.") ||
			!validLabel(m.Label, 80) || (m.Unit != "" && !validLabel(m.Unit, 20)) ||
			c.sensors[m.ID].ID != "" || c.devices[m.ID].ID != "" {
			return errConfig
		}
		c.sensors[m.ID] = m
		c.ids = append(c.ids, m.ID)
	}
	for _, s := range c.scenes {
		if !validLabel(s.Label, 80) || len(s.Effects) == 0 || len(s.Effects) > maxSceneEffects {
			return errConfig
		}
		seen := make(map[string]bool)
		for _, e := range s.Effects {
			if !c.devices[e.Entity].Control || !canControl(e.Entity) || !binaryState(e.State) || seen[e.Entity] {
				return errConfig
			}
			seen[e.Entity] = true
		}
	}
	return nil
}

func validLabel(value string, limit int) bool {
	return strings.TrimSpace(value) != "" && utf8.ValidString(value) &&
		utf8.RuneCountInString(value) <= limit && strings.IndexFunc(value, unicode.IsControl) == -1
}

func canControl(id string) bool {
	return strings.HasPrefix(id, "light.") || strings.HasPrefix(id, "switch.")
}

func binaryState(state string) bool { return state == "on" || state == "off" }
