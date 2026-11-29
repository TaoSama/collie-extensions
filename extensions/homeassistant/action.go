package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"strconv"
	"strings"
	"time"
)

const (
	prepareLifetime  = 75 * time.Second
	receiptLifetime  = 10 * time.Minute
	maxOperations    = 1024
	readbackInterval = 200 * time.Millisecond
	readbackTimeout  = 3 * time.Second
)

var operationID = regexp.MustCompile(`^[a-zA-Z0-9_-]{1,80}$`)

type actionRequest struct {
	View        string `json:"view"`
	Phase       string `json:"phase"`
	Action      string `json:"action"`
	OperationID string `json:"operation_id"`
	Expected    string `json:"expected,omitempty"`
}

func decodeAction(raw json.RawMessage, req *actionRequest) bool {
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.DisallowUnknownFields()
	return json.Valid(raw) && dec.Decode(req) == nil
}

type preview struct {
	Title    string `json:"title"`
	Detail   string `json:"detail"`
	Expected string `json:"expected"`
}

type actionResult struct {
	Message string `json:"message"`
}

type operation struct {
	generation uint64
	action     string
	preview    preview
	deadline   time.Time
	expires    time.Time
	consumed   bool
	result     actionResult
	failure    *rpcError
}

type actionTarget struct {
	label   string
	effects []effect
	scene   bool
}

func deviceAction(index int, target string) string { return fmt.Sprintf("device-%d-%s", index, target) }
func sceneAction(index int) string                 { return fmt.Sprintf("scene-%d", index) }

func (c config) target(action string) (actionTarget, bool) {
	kind, rest, _ := strings.Cut(action, "-")
	index, state, _ := strings.Cut(rest, "-")
	i, err := strconv.Atoi(index)
	if err != nil || i < 0 {
		return actionTarget{}, false
	}
	switch {
	case kind == "device" && binaryState(state) && i < len(c.entities) && action == deviceAction(i, state):
		e := c.entities[i]
		if e.Control && canControl(e.ID) {
			return actionTarget{label: e.Label, effects: []effect{{Entity: e.ID, State: state}}}, true
		}
	case kind == "scene" && i < len(c.scenes) && action == sceneAction(i):
		s := c.scenes[i]
		for _, e := range s.Effects {
			if !c.devices[e.Entity].Control || !canControl(e.Entity) || !binaryState(e.State) {
				return actionTarget{}, false
			}
		}
		return actionTarget{label: s.Label, effects: s.Effects, scene: true}, len(s.Effects) != 0
	}
	return actionTarget{}, false
}

func (a *app) action(ctx context.Context, req actionRequest) (any, *rpcError) {
	if req.View != viewID || !operationID.MatchString(req.OperationID) ||
		(req.Phase != "prepare" && req.Phase != "execute") ||
		(req.Phase == "prepare" && req.Expected != "") || len(req.Expected) > 64 {
		return nil, invalidParams()
	}
	if !a.credentials.TryLock() {
		return nil, failure("not_ready", "正在更新授权或执行操作，请稍后重试")
	}
	defer a.credentials.Unlock()
	s := a.session.Load()
	if s == nil {
		return nil, failure("not_signed_in", string(needsAuth))
	}
	target, ok := s.config.target(req.Action)
	if !ok {
		return nil, failure("forbidden", "该操作未获授权")
	}
	now := time.Now()
	for id, op := range a.operations {
		if !now.Before(op.expires) {
			delete(a.operations, id)
		}
	}
	op := a.operations[req.OperationID]
	if op != nil && (op.generation != a.generation || op.action != req.Action) {
		return nil, conflict()
	}
	if req.Phase == "execute" {
		if op == nil || op.preview.Expected != req.Expected {
			return nil, conflict()
		}
		if op.consumed {
			return op.result, op.failure
		}
		if !now.Before(op.deadline) {
			return nil, conflict()
		}
		// Consume before any network work. Uncertain outcomes are never sent again.
		op.consumed = true
		op.result, op.failure = s.execute(ctx, req, target, a.waitForReadback)
		return op.result, op.failure
	}
	if op != nil {
		if op.consumed || !now.Before(op.deadline) {
			return nil, conflict()
		}
		return op.preview, nil
	}
	if len(a.operations) >= maxOperations {
		return nil, failure("not_ready", "待确认操作过多，请稍后重试")
	}
	states, rpcErr := s.controlStates(ctx, target)
	if rpcErr != nil {
		return nil, rpcErr
	}
	if !target.scene && states[0].Value == target.effects[0].State {
		return nil, conflict()
	}
	var detail strings.Builder
	for i, e := range target.effects {
		fmt.Fprintf(&detail, "%s：%s → %s\n", s.config.devices[e.Entity].Label, displayState(states[i].Value), displayState(e.State))
	}
	expected, err := revision(req, states)
	if err != nil {
		return nil, failure("internal", "无法生成状态确认")
	}
	p := preview{Title: "确认操作 · " + target.label, Detail: strings.TrimSpace(detail.String()), Expected: expected}
	now = time.Now()
	a.operations[req.OperationID] = &operation{generation: a.generation, action: req.Action, preview: p,
		deadline: now.Add(prepareLifetime), expires: now.Add(receiptLifetime)}
	return p, nil
}

func revision(req actionRequest, states []haState) (string, error) {
	payload, err := json.Marshal(struct {
		Operation string
		Action    string
		States    []haState
	}{req.OperationID, req.Action, states})
	if err != nil {
		return "", err
	}
	sum := sha256.Sum256(payload)
	return hex.EncodeToString(sum[:]), nil
}

func conflict() *rpcError {
	return failure("conflict", "操作已失效或状态已变化，请刷新并重新确认")
}

func (s *session) controlStates(ctx context.Context, target actionTarget) ([]haState, *rpcError) {
	s.mu.RLock()
	ready := s.readyLocked()
	s.mu.RUnlock()
	if !ready {
		return nil, failure("not_ready", "连接中断或数据过期，请刷新状态")
	}
	ids := make([]string, 0, len(target.effects))
	for _, e := range target.effects {
		ids = append(ids, e.Entity)
	}
	found := s.ha.fetch(ctx, ids)
	if authenticationRejected(found) {
		s.setStatus(needsAuth)
		return nil, failure("not_signed_in", string(needsAuth))
	}
	states := make([]haState, len(found))
	for i, observed := range found {
		if observed.err != nil || !binaryState(observed.state.Value) {
			return nil, failure("not_ready", "当前设备状态不可用，请刷新状态")
		}
		states[i] = observed.state
		s.update(observed.state)
	}
	return states, nil
}

func (s *session) execute(ctx context.Context, req actionRequest, target actionTarget, waitForReadback func(context.Context) bool) (actionResult, *rpcError) {
	states, rpcErr := s.controlStates(ctx, target)
	if rpcErr != nil {
		return actionResult{}, rpcErr
	}
	expected, err := revision(req, states)
	if err != nil || expected != req.Expected {
		return actionResult{}, conflict()
	}
	if !s.stillCurrent(states) {
		return actionResult{}, conflict()
	}
	if target.scene && matches(states, target.effects) {
		return actionResult{Message: "场景所列设备已处于目标状态"}, nil
	}
	applyErr := s.ha.apply(ctx, target.effects, target.scene)
	if errors.Is(applyErr, errAuth) {
		s.setStatus(needsAuth)
		return actionResult{}, uncertain()
	}
	ctx, cancel := context.WithTimeout(ctx, readbackTimeout)
	defer cancel()
	for {
		observed, rpcErr := s.controlStates(ctx, target)
		if rpcErr != nil && rpcErr.Code == "not_signed_in" {
			return actionResult{}, uncertain()
		}
		if rpcErr == nil && matches(observed, target.effects) {
			if applyErr != nil {
				return actionResult{}, uncertain()
			}
			if target.scene {
				return actionResult{Message: "已核实场景所列设备的目标状态"}, nil
			}
			return actionResult{Message: target.label + " · " + displayState(observed[0].Value)}, nil
		}
		if !waitForReadback(ctx) {
			return actionResult{}, uncertain()
		}
	}
}

func waitForReadback(ctx context.Context) bool {
	timer := time.NewTimer(readbackInterval)
	select {
	case <-ctx.Done():
		timer.Stop()
		return false
	case <-timer.C:
		return true
	}
}

func (s *session) stillCurrent(states []haState) bool {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if !s.readyLocked() {
		return false
	}
	for _, observed := range states {
		current := s.states[observed.ID]
		if !current.Updated.Equal(observed.Updated) || current.Value != observed.Value ||
			current.Context.ID != observed.Context.ID {
			return false
		}
	}
	return true
}

func matches(states []haState, effects []effect) bool {
	for i, state := range states {
		if state.Value != effects[i].State {
			return false
		}
	}
	return true
}

func uncertain() *rpcError {
	return failure("uncertain", "结果未确认，请刷新状态后再决定是否重试")
}
