package main

import (
	"bufio"
	"context"
	"encoding/json"
	"io"
	"net"
	"os"
	"sync"
)

// JSON-RPC 2.0 wire types. We only use a subset — ids are always integers,
// params are always objects, and we never issue server-to-client requests
// that expect responses (notifications only).

type rpcRequest struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      *uint64         `json:"id,omitempty"`
	Method  string          `json:"method"`
	Params  json.RawMessage `json:"params,omitempty"`
}

type rpcResponse struct {
	JSONRPC string  `json:"jsonrpc"`
	ID      uint64  `json:"id"`
	Result  any     `json:"result,omitempty"`
	Error   *rpcErr `json:"error,omitempty"`
}

type rpcNotification struct {
	JSONRPC string `json:"jsonrpc"`
	Method  string `json:"method"`
	Params  any    `json:"params,omitempty"`
}

type rpcErr struct {
	Code    int    `json:"code"`
	Message string `json:"message"`
	Data    any    `json:"data,omitempty"`
}

// writerWithLock bundles an io.Writer with a mutex. Multiple goroutines
// (request handlers + the bridge's event goroutine) write concurrently, and
// the Unix socket has no implicit framing, so every write must be atomic.
type writerWithLock struct {
	w  io.Writer
	mu *sync.Mutex
}

// Server routes incoming RPC calls to bridge methods. A new Server is created
// per-connection, but they all share the same underlying Bridge.
type Server struct {
	bridge *Bridge
}

func NewServer(b *Bridge) *Server {
	return &Server{bridge: b}
}

func (s *Server) Serve(ctx context.Context, conn net.Conn) {
	defer conn.Close()

	writer := writerWithLock{w: conn, mu: &sync.Mutex{}}
	s.bridge.SetNotifier(func(method string, params any) {
		_ = writeJSON(writer, rpcNotification{
			JSONRPC: "2.0",
			Method:  method,
			Params:  params,
		})
	})

	reader := bufio.NewReader(conn)
	for {
		if ctx.Err() != nil {
			return
		}
		line, err := reader.ReadBytes('\n')
		if err != nil {
			if err != io.EOF {
				logf("read: %v", err)
			}
			return
		}
		if len(line) == 0 {
			continue
		}

		var req rpcRequest
		if err := json.Unmarshal(line, &req); err != nil {
			logf("bad json from parent: %v", err)
			continue
		}

		// Notifications (no id) — only `shutdown` today.
		if req.ID == nil {
			if req.Method == "shutdown" {
				// Stop the connectors (session stores are written synchronously),
				// then exit: one process serves one account.
				s.bridge.Shutdown()
				os.Exit(0)
			}
			logf("unhandled notification: %s", req.Method)
			continue
		}

		// Dispatch each request on its own goroutine so a slow login
		// challenge doesn't block unrelated pings.
		go func(req rpcRequest) {
			result, rpcError := s.dispatch(ctx, req.Method, req.Params)
			resp := rpcResponse{JSONRPC: "2.0", ID: *req.ID}
			if rpcError != nil {
				resp.Error = rpcError
			} else {
				resp.Result = result
			}
			if err := writeJSON(writer, resp); err != nil {
				logf("write response: %v", err)
			}
		}(req)
	}
}

func (s *Server) dispatch(ctx context.Context, method string, raw json.RawMessage) (any, *rpcErr) {
	b := s.bridge
	switch method {
	case "login":
		return call(raw, func(p loginParams) (any, *rpcErr) { return b.Login(ctx, p) })
	case "resume":
		return call(raw, func(p resumeParams) (any, *rpcErr) { return b.Resume(ctx, p) })
	case "x_passcode":
		return call(raw, func(p xPasscodeParams) (any, *rpcErr) { return b.XPasscode(ctx, p) })
	case "wa_link":
		return call(raw, func(p waLinkParams) (any, *rpcErr) { return b.WALink(ctx, p) })
	case "wa_cancel_link":
		return b.WACancelLink()
	case "begin_events":
		return call(raw, func(p beginEventsParams) (any, *rpcErr) { return b.BeginEvents(ctx, p) })
	case "send_message":
		return call(raw, func(p sendParams) (any, *rpcErr) { return b.SendMessage(ctx, p) })
	case "mark_read":
		return call(raw, func(p markReadParams) (any, *rpcErr) { return b.MarkRead(ctx, p) })
	case "mark_unread":
		return call(raw, func(p markUnreadParams) (any, *rpcErr) { return b.MarkUnread(ctx, p) })
	case "react":
		return call(raw, func(p reactParams) (any, *rpcErr) { return b.React(ctx, p) })
	case "edit":
		return call(raw, func(p editParams) (any, *rpcErr) { return b.Edit(ctx, p) })
	case "set_mute":
		return call(raw, func(p muteParams) (any, *rpcErr) { return b.SetMute(ctx, p) })
	case "unsend":
		return call(raw, func(p unsendParams) (any, *rpcErr) { return b.Unsend(ctx, p) })
	case "delete_for_me":
		return call(raw, func(p unsendParams) (any, *rpcErr) { return b.DeleteForMe(ctx, p) })
	case "set_viewing":
		return call(raw, func(p viewingParams) (any, *rpcErr) { return b.SetViewing(ctx, p) })
	case "fetch_history":
		return call(raw, func(p historyParams) (any, *rpcErr) { return b.FetchHistory(ctx, p) })
	case "list_chats":
		return call(raw, func(p listChatsParams) (any, *rpcErr) { return b.ListChats(ctx, p) })
	case "fetch_latest":
		return call(raw, func(p historyParams) (any, *rpcErr) { return b.FetchLatest(ctx, p) })
	case "download_media":
		return call(raw, func(p mediaParams) (any, *rpcErr) { return b.DownloadMedia(ctx, p) })
	case "avatar":
		return call(raw, func(p avatarParams) (any, *rpcErr) { return b.Avatar(ctx, p) })
	case "group_info":
		return call(raw, func(p groupInfoParams) (any, *rpcErr) { return b.GroupInfo(ctx, p) })
	case "resolve_handles":
		return call(raw, func(p resolveHandlesParams) (any, *rpcErr) { return b.ResolveHandles(ctx, p) })
	case "group_members":
		return call(raw, func(p groupInfoParams) (any, *rpcErr) { return b.GroupMembers(ctx, p) })
	case "find_person":
		return call(raw, func(p findPersonParams) (any, *rpcErr) { return b.FindPerson(ctx, p) })
	case "export_store":
		return call(raw, func(p beginEventsParams) (any, *rpcErr) { return b.ExportStore(ctx, p.AccountID) })
	case "logout":
		return call(raw, func(p beginEventsParams) (any, *rpcErr) { return b.Logout(ctx, p.AccountID) })
	case "li_invite":
		return call(raw, func(p liInviteParams) (any, *rpcErr) { return b.LinkedInInvite(ctx, p) })
	case "li_outreach_state":
		return call(raw, func(p beginEventsParams) (any, *rpcErr) { return b.LinkedInOutreachState(ctx, p) })
	case "exit_ip":
		return b.ExitIP(ctx), nil
	case "health":
		return map[string]any{"ok": true}, nil
	default:
		return nil, &rpcErr{Code: -32601, Message: "method not found: " + method}
	}
}

func call[T any](raw json.RawMessage, fn func(T) (any, *rpcErr)) (any, *rpcErr) {
	var p T
	if err := unmarshal(raw, &p); err != nil {
		return nil, invalidParams(err)
	}
	return fn(p)
}

func unmarshal[T any](raw json.RawMessage, dest *T) error {
	if len(raw) == 0 {
		return nil
	}
	return json.Unmarshal(raw, dest)
}

func invalidParams(err error) *rpcErr {
	return &rpcErr{Code: -32602, Message: "invalid params: " + err.Error()}
}

func internalError(err error) *rpcErr {
	return &rpcErr{Code: -32000, Message: err.Error()}
}
