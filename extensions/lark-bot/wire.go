package main

import (
	"bufio"
	"context"
	_ "embed"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strconv"
	"sync"
	"time"
)

const (
	extensionID       = "lark-bot"
	capDecision       = "decision_respond"
	capMultiBot       = "multi_bot"
	methodInboxRecent = "connector.inbox.recent"
	maxFrame          = 64 << 20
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
	Message string `json:"message"`
	Code    string `json:"code"`
}

func (e *rpcError) Error() string { return e.Message }

func failure(code, message string) *rpcError { return &rpcError{Message: message, Code: code} }

type frame struct {
	ID     string          `json:"id,omitempty"`
	Method string          `json:"method,omitempty"`
	Params json.RawMessage `json:"params,omitempty"`
	Result json.RawMessage `json:"result,omitempty"`
	Error  *rpcError       `json:"error,omitempty"`
	Event  string          `json:"event,omitempty"`
}

type wire struct {
	out     io.Writer
	writeMu sync.Mutex
	mu      sync.Mutex
	next    uint64
	calls   map[string]chan frame
	done    chan struct{}
}

func newWire(out io.Writer) *wire {
	return &wire{out: out, calls: make(map[string]chan frame), done: make(chan struct{})}
}

func (p *wire) write(f frame) error {
	p.writeMu.Lock()
	defer p.writeMu.Unlock()
	return json.NewEncoder(p.out).Encode(f)
}

func (p *wire) Call(ctx context.Context, method string, payload, result any) error {
	raw, err := json.Marshal(payload)
	if err != nil {
		return err
	}
	p.mu.Lock()
	p.next++
	id := "p" + strconv.FormatUint(p.next, 10)
	reply := make(chan frame, 1)
	p.calls[id] = reply
	p.mu.Unlock()
	defer func() {
		p.mu.Lock()
		delete(p.calls, id)
		p.mu.Unlock()
	}()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-p.done:
		return failure("closed", "宿主连接已关闭")
	default:
	}
	if err := p.write(frame{ID: id, Method: method, Params: raw}); err != nil {
		return err
	}
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-p.done:
		return failure("closed", "宿主连接已关闭")
	case answer := <-reply:
		if answer.Error != nil {
			return answer.Error
		}
		if len(answer.Result) == 0 {
			return errors.New("宿主缺少 RPC 结果")
		}
		if result != nil {
			return json.Unmarshal(answer.Result, result)
		}
		return nil
	}
}

func (p *wire) Notify(scope string) error {
	raw, err := json.Marshal(struct {
		Contribution string `json:"contribution"`
		Scope        string `json:"scope"`
	}{extensionID, scope})
	if err != nil {
		return err
	}
	return p.write(frame{Event: "connector.changed", Params: raw})
}

func (p *wire) serve(ctx context.Context, in io.Reader, handle func(context.Context, string, json.RawMessage) (any, *rpcError)) error {
	ctx, cancel := context.WithCancel(ctx)
	var workers sync.WaitGroup
	defer func() {
		cancel()
		close(p.done)
		workers.Wait()
	}()
	// Reserve a separate path for nested status lookups and health checks.
	slots := make(chan struct{}, 16)
	control := make(chan struct{}, 4)
	scanner := bufio.NewScanner(in)
	scanner.Buffer(make([]byte, 64<<10), maxFrame)
	for scanner.Scan() {
		var f frame
		if json.Unmarshal(scanner.Bytes(), &f) != nil || f.ID == "" || f.Event != "" {
			continue
		}
		if f.Method == "" {
			p.mu.Lock()
			reply := p.calls[f.ID]
			delete(p.calls, f.ID)
			p.mu.Unlock()
			if reply != nil {
				reply <- f
			}
			continue
		}
		if f.Method == "initialize" {
			if err := p.answer(ctx, f, handle); err != nil {
				return err
			}
			continue
		}
		queue := slots
		if f.Method == "connector.status" || f.Method == "ping" {
			queue = control
		}
		select {
		case queue <- struct{}{}:
			workers.Add(1)
			go func() {
				defer workers.Done()
				defer func() { <-queue }()
				if err := p.answer(ctx, f, handle); err != nil {
					logFailure("协议应答写入失败")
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

func (p *wire) answer(ctx context.Context, f frame, handle func(context.Context, string, json.RawMessage) (any, *rpcError)) error {
	res, rpcErr := handle(ctx, f.Method, f.Params)
	answer := frame{ID: f.ID, Error: rpcErr}
	if rpcErr == nil {
		var err error
		answer.Result, err = json.Marshal(res)
		if err != nil {
			answer.Error = failure("internal", "无法编码 RPC 结果")
		}
	}
	return p.write(answer)
}

type contribution struct {
	Contribution string `json:"contribution,omitempty"`
}

type initParams struct {
	Protocol int `json:"protocol"`
	Host     struct {
		Capabilities []string `json:"capabilities"`
	} `json:"hub"`
	Extension struct {
		ID      string `json:"id"`
		Version string `json:"version"`
		DataDir string `json:"data_dir"`
	} `json:"extension"`
	Config botConfig `json:"config"`
}

type botConfig struct {
	AppID        string `json:"app_id"`
	LoginMethod  string `json:"login_method"`
	SignupName   string `json:"signup_name"`
	SignupAvatar string `json:"signup_avatar"`
}

type initResult struct {
	Protocol int    `json:"protocol"`
	ID       string `json:"id"`
	Version  string `json:"version"`
}

type binding struct {
	ID    string `json:"id"`
	Owner string `json:"owner"`
}

type status struct {
	State     string         `json:"state"`
	Error     string         `json:"error,omitempty"`
	Account   string         `json:"account,omitempty"`
	AccountID string         `json:"account_id,omitempty"`
	Detail    map[string]any `json:"detail,omitempty"`
	Binding   *binding       `json:"binding,omitempty"`
}

type botTarget struct {
	contribution
	BotID string `json:"bot_id,omitempty"`
}

type loginParams struct {
	contribution
	BotID     string     `json:"bot_id,omitempty"`
	Config    *botConfig `json:"config,omitempty"`
	Step      string     `json:"step"`
	Secret    string     `json:"secret"`
	AvatarURL string     `json:"signup_avatar_url"`
}

type loginStep struct {
	Step     string `json:"step,omitempty"`
	Kind     string `json:"kind,omitempty"`
	URL      string `json:"url,omitempty"`
	Interval int    `json:"interval,omitempty"`
	Hint     string `json:"hint,omitempty"`
	Error    string `json:"error,omitempty"`
	Done     bool   `json:"done,omitempty"`
	Account  string `json:"account,omitempty"`
	Label    string `json:"label,omitempty"`

	RegistrationComplete bool `json:"registration_complete,omitempty"`
	RegistrationTTL      int  `json:"registration_ttl,omitempty"`
}

type secretBlob struct {
	contribution
	Data string `json:"data,omitempty"`
}

type message struct {
	ID           string   `json:"id"`
	Text         string   `json:"text"`
	ChatID       string   `json:"chat_id,omitempty"`
	Chat         string   `json:"chat,omitempty"`
	ChatKind     string   `json:"chat_kind,omitempty"`
	ChatAvatar   string   `json:"chat_avatar,omitempty"`
	Sender       string   `json:"sender,omitempty"`
	SenderName   string   `json:"sender_name,omitempty"`
	SenderAvatar string   `json:"sender_avatar,omitempty"`
	Owner        *bool    `json:"owner,omitempty"`
	Addressed    bool     `json:"addressed,omitempty"`
	OtherMention *bool    `json:"other_mention,omitempty"`
	HumanSender  *bool    `json:"human_sender,omitempty"`
	At           string   `json:"at,omitempty"`
	Quote        string   `json:"quote,omitempty"`
	Thread       string   `json:"thread,omitempty"`
	Unsupported  []string `json:"unsupported,omitempty"`
}

type receive struct {
	contribution
	Message message `json:"message"`
}

type sendRequest struct {
	contribution
	Ref       string        `json:"ref"`
	Chat      string        `json:"chat,omitempty"`
	Text      string        `json:"text"`
	Kind      string        `json:"kind"`
	ReplyTo   string        `json:"reply_to,omitempty"`
	ReplyMode string        `json:"reply_mode,omitempty"`
	Images    []blob        `json:"images,omitempty"`
	Files     []blob        `json:"files,omitempty"`
	Link      string        `json:"link,omitempty"`
	Decision  *decisionCard `json:"decision,omitempty"`
}

type sendResult struct {
	MessageID string `json:"message_id,omitempty"`
}

type decisionCard struct {
	ID        string    `json:"id"`
	Ticket    string    `json:"ticket"`
	Options   []string  `json:"options"`
	ExpiresAt time.Time `json:"expires_at"`
	URL       string    `json:"url,omitempty"`
}

type decisionResponse struct {
	contribution
	Ticket    string `json:"ticket"`
	Chat      string `json:"chat"`
	MessageID string `json:"message_id"`
	Operator  string `json:"operator"`
	Option    int    `json:"option"`
}

type decisionReceipt struct {
	State  string `json:"state"`
	Option int    `json:"option,omitempty"`
}

func decodeParams(raw json.RawMessage, dst any) *rpcError {
	if len(raw) == 0 {
		raw = json.RawMessage("{}")
	}
	if err := json.Unmarshal(raw, dst); err != nil {
		return failure("invalid_params", "无效的请求参数")
	}
	return nil
}

func internalError(operation string) *rpcError {
	logFailure(operation)
	return failure("internal", fmt.Sprintf("%s，请重试", operation))
}
