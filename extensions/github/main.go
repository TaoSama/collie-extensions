package main

import (
	"bufio"
	"context"
	_ "embed"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"slices"
	"strings"
	"sync"
	"time"
)

const (
	protocol    = 1
	extensionID = "github"
	maxFrame    = 4 << 20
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

type frame struct {
	ID     string          `json:"id"`
	Method string          `json:"method,omitempty"`
	Params json.RawMessage `json:"params,omitempty"`
	Result any             `json:"result,omitempty"`
	Error  *rpcError       `json:"error,omitempty"`
}

type rpcError struct {
	Code    string `json:"code"`
	Message string `json:"message"`
}

func (e *rpcError) Error() string { return e.Message }

func main() {
	flag.Parse()
	if flag.NArg() != 0 {
		flag.Usage()
		os.Exit(2)
	}
	if err := serve(os.Stdin, os.Stdout); err != nil {
		log.Fatal(err)
	}
}

func serve(input io.Reader, output io.Writer) error {
	ctx, cancel := context.WithCancel(context.Background())
	var workers sync.WaitGroup
	defer func() {
		cancel()
		workers.Wait()
	}()
	encoder := json.NewEncoder(output)
	var writeMu sync.Mutex
	write := func(response frame) error {
		writeMu.Lock()
		defer writeMu.Unlock()
		return encoder.Encode(response)
	}
	host := newGitHubHost(write)
	scanner := bufio.NewScanner(input)
	scanner.Buffer(make([]byte, 64<<10), maxFrame)
	var inbox *githubInbox
	for scanner.Scan() {
		var request frame
		if err := json.Unmarshal(scanner.Bytes(), &request); err != nil {
			return fmt.Errorf("读取扩展协议：%w", err)
		}
		if request.ID == "" {
			continue
		}
		if request.Method == "" {
			host.answer(request)
			continue
		}
		if request.Method == "initialize" {
			if inbox != nil {
				return errors.New("扩展已经初始化")
			}
			var init struct {
				Protocol  int
				Hub       struct{ Capabilities []string }
				Extension struct {
					ID      string
					DataDir string `json:"data_dir"`
				}
				Config map[string]any
			}
			if err := json.Unmarshal(request.Params, &init); err != nil {
				return err
			}
			if init.Protocol != protocol || init.Extension.ID != extensionID || init.Extension.DataDir == "" {
				return errors.New("GitHub 扩展初始化参数不匹配")
			}
			var err error
			inbox, err = newGitHubInbox(init.Extension.DataDir, githubSettings(init.Config))
			if err != nil {
				return fmt.Errorf("读取 GitHub 收件箱：%w", err)
			}
			inbox.hooks, err = newGitHubHooks(init.Extension.DataDir)
			if err != nil {
				return fmt.Errorf("读取仓库 webhook 状态：%w", err)
			}
			if slices.Contains(init.Hub.Capabilities, "managed_webhook") {
				inbox.hooks.endpoint = host.endpoint
			}
			if err := write(frame{ID: request.ID, Result: map[string]any{"protocol": protocol, "id": extensionID, "version": version}}); err != nil {
				return err
			}
			workers.Add(2)
			go func() { defer workers.Done(); inbox.run(ctx) }()
			// The host restarts the extension when its program settings change.
			go func() { defer workers.Done(); inbox.runHooks(ctx, githubHookSyncEvery, githubHookRetryEvery) }()
			continue
		}
		if inbox == nil {
			if err := write(frame{ID: request.ID, Error: &rpcError{"not_ready", "扩展尚未初始化"}}); err != nil {
				return err
			}
			continue
		}
		workers.Add(1)
		go func() {
			defer workers.Done()
			result, error := inbox.handle(ctx, request)
			if err := write(frame{ID: request.ID, Result: result, Error: error}); err != nil {
				log.Printf("GitHub 扩展回复失败：%v", err)
			}
		}()
	}
	return scanner.Err()
}

func (g *githubInbox) handle(ctx context.Context, req frame) (any, *rpcError) {
	bad := func(err error) (any, *rpcError) { return nil, &rpcError{"internal", err.Error()} }
	switch req.Method {
	case "ping":
		return map[string]bool{"ok": true}, nil
	case "connector.webhook.cleanup":
		if g.hooks != nil {
			result, err := g.hooks.cleanup(ctx)
			if err != nil {
				return bad(err)
			}
			return result, nil
		}
		return struct{}{}, nil
	case "connector.status":
		view := g.view()
		state := "ok"
		if view.Unlinked || view.Login == "" {
			state = "not_signed_in"
		} else if view.Error != "" {
			state = "error"
		}
		return map[string]any{"state": state, "account": view.Login, "error": view.Error}, nil
	case "connector.inbox.github.import_issue":
		var ref githubIssueRef
		if err := json.Unmarshal(req.Params, &ref); err != nil || !g.settings.acceptsIssue(ref) {
			return nil, &rpcError{"invalid_params", "新 Issue 导入只适用于已开启新 Issue 的指定仓库"}
		}
		ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
		defer cancel()
		if err := g.importIssue(ctx, ref); err != nil {
			return bad(err)
		}
		return map[string]bool{"ok": true}, nil
	case "connector.inbox.items":
		return g.view(), nil
	case "connector.inbox.items.read_pending":
		return g.pendingReads(), nil
	case "connector.inbox.items.sync":
		if err := g.sync(ctx); err != nil && ctx.Err() != nil {
			return bad(err)
		}
		return g.view(), nil
	case "connector.inbox.items.read", "connector.read.mark":
		var body githubReadRequest
		if err := json.Unmarshal(req.Params, &body); err != nil || body.Login == "" || len(body.Items) == 0 {
			return nil, &rpcError{"invalid_params", "无效的 GitHub 事项参数"}
		}
		for _, item := range body.Items {
			if item.ID == "" || item.Version == "" {
				return nil, &rpcError{"invalid_params", "无效的 GitHub 事项参数"}
			}
		}
		if req.Method == "connector.inbox.items.read" {
			result, err := g.read(body)
			if err != nil {
				return bad(err)
			}
			return result, nil
		}
		ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
		defer cancel()
		result, err := g.markReadBack(ctx, body)
		if err != nil {
			return bad(err)
		}
		return result, nil
	case "connector.inbox.items.detail", "connector.inbox.items.mark", "connector.inbox.items.comment":
		var body struct {
			ID, Login, Text, Version string
			Done                     bool
		}
		if err := json.Unmarshal(req.Params, &body); err != nil {
			return nil, &rpcError{"invalid_params", "无效的 GitHub 事项参数"}
		}
		if req.Method == "connector.inbox.items.mark" {
			if err := g.mark(body.ID, body.Login, body.Version, body.Done); err != nil {
				return bad(err)
			}
			return g.view(), nil
		}
		ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
		defer cancel()
		it, client, login, err := g.itemClient(ctx, body.ID, body.Login)
		if err != nil {
			return bad(err)
		}
		if req.Method == "connector.inbox.items.detail" {
			detail, err := githubReadDetail(ctx, client, it, login)
			if err != nil {
				return bad(err)
			}
			return detail, nil
		}
		if it.Number == 0 || strings.TrimSpace(body.Text) == "" || len(body.Text) > 65536 {
			return nil, &rpcError{"invalid_params", "评论应为 1 到 65536 字节，且只能发到 PR 或 Issue"}
		}
		path := fmt.Sprintf("/repos/%s/issues/%d/comments", it.Repo, it.Number)
		if _, err := client.request(ctx, http.MethodPost, path, map[string]string{"body": body.Text}, nil); err != nil {
			var upstream githubHTTPError
			if errors.Is(err, errGitHubConnection) || errors.As(err, &upstream) && upstream >= http.StatusInternalServerError {
				return nil, &rpcError{"uncertain", "评论结果不明，请先到 GitHub 核对是否已发布。"}
			}
			return bad(err)
		}
		return map[string]bool{"ok": true}, nil
	default:
		return nil, &rpcError{"method_not_found", "GitHub 扩展没有这个方法"}
	}
}
