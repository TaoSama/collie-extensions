package main

import (
	"bufio"
	"context"
	_ "embed"
	"encoding/json"
	"fmt"
	"io"
	"strconv"
	"sync"
	"time"
)

const (
	protocolVersion = 1
	extensionID     = "homeassistant"
	maxFrame        = 1 << 20
	rpcTimeout      = 12 * time.Second
)

//go:embed collie-extension.json
var manifestJSON []byte

var version = func() string {
	var manifest struct {
		Version string `json:"version"`
	}
	if err := json.Unmarshal(manifestJSON, &manifest); err != nil {
		panic(fmt.Errorf("decode embedded extension manifest: %w", err))
	}
	if manifest.Version == "" {
		panic("embedded extension manifest has no version")
	}
	return manifest.Version
}()

type rpcError struct {
	Code    string `json:"code"`
	Message string `json:"message"`
}

func (e *rpcError) Error() string            { return e.Message }
func failure(code, message string) *rpcError { return &rpcError{code, message} }
func invalidParams() *rpcError               { return failure("invalid_params", "无效的请求参数") }

type frame struct {
	ID     string          `json:"id,omitempty"`
	Method string          `json:"method,omitempty"`
	Params json.RawMessage `json:"params,omitempty"`
	Result json.RawMessage `json:"result,omitempty"`
	Error  *rpcError       `json:"error,omitempty"`
	Event  string          `json:"event,omitempty"`
}

type peer struct {
	out    io.Writer
	output sync.Mutex
	mu     sync.Mutex
	calls  map[string]chan frame
	next   uint64
}

func newPeer(out io.Writer) *peer { return &peer{out: out, calls: make(map[string]chan frame)} }

func (p *peer) write(f frame) error {
	p.output.Lock()
	defer p.output.Unlock()
	return json.NewEncoder(p.out).Encode(f)
}

func (p *peer) notifyStatus() error {
	params, err := json.Marshal(struct {
		Contribution string `json:"contribution"`
		Scope        string `json:"scope"`
	}{extensionID, "status"})
	if err != nil {
		return err
	}
	return p.write(frame{Event: "connector.changed", Params: params})
}

func (p *peer) call(ctx context.Context, method string, in, out any) error {
	raw, err := json.Marshal(in)
	if err != nil {
		return err
	}
	p.mu.Lock()
	p.next++
	id := "p" + strconv.FormatUint(p.next, 10)
	answer := make(chan frame, 1)
	p.calls[id] = answer
	p.mu.Unlock()
	defer func() {
		p.mu.Lock()
		delete(p.calls, id)
		p.mu.Unlock()
	}()
	if err := p.write(frame{ID: id, Method: method, Params: raw}); err != nil {
		return err
	}
	select {
	case <-ctx.Done():
		return ctx.Err()
	case f := <-answer:
		if f.Error != nil {
			return f.Error
		}
		if len(f.Result) == 0 || string(f.Result) == "null" {
			return failure("internal", "宿主缺少结果")
		}
		if out != nil {
			return json.Unmarshal(f.Result, out)
		}
		return nil
	}
}

func (p *peer) serve(ctx context.Context, in io.Reader, a *app) error {
	ctx, cancel := context.WithCancel(ctx)
	var workers sync.WaitGroup
	defer func() {
		cancel()
		workers.Wait()
		a.close()
	}()
	scanner := bufio.NewScanner(in)
	scanner.Buffer(make([]byte, 16<<10), maxFrame)
	slots := make(chan struct{}, 16)
	for scanner.Scan() {
		var f frame
		if json.Unmarshal(scanner.Bytes(), &f) != nil || f.ID == "" || f.Event != "" {
			continue
		}
		if f.Method == "" {
			p.mu.Lock()
			ch := p.calls[f.ID]
			delete(p.calls, f.ID)
			p.mu.Unlock()
			if ch != nil {
				ch <- f
			}
			continue
		}
		if f.Method == "initialize" {
			if err := p.answer(ctx, a, f); err != nil {
				return err
			}
			continue
		}
		select {
		case slots <- struct{}{}:
			workers.Add(1)
			go func() {
				defer workers.Done()
				defer func() { <-slots }()
				callCtx, stop := context.WithTimeout(ctx, rpcTimeout)
				defer stop()
				if err := p.answer(callCtx, a, f); err != nil {
					a.logError("协议应答写入失败")
				}
			}()
		default:
			if err := p.write(frame{ID: f.ID, Error: failure("not_ready", "扩展繁忙")}); err != nil {
				return err
			}
		}
	}
	return scanner.Err()
}

func (p *peer) answer(ctx context.Context, a *app, f frame) error {
	result, rpcErr := a.handle(ctx, f.Method, f.Params)
	reply := frame{ID: f.ID, Error: rpcErr}
	if rpcErr == nil {
		raw, err := json.Marshal(result)
		limit := maxView
		if f.Method == "workbench.read" {
			limit = maxRead
		}
		if err != nil || len(raw) > limit {
			reply.Error = failure("internal", "响应超出协议限制或无法编码")
		} else {
			reply.Result = raw
		}
	}
	return p.write(reply)
}
