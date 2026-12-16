package sources

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"sync"
	"sync/atomic"
	"time"

	"github.com/gorilla/websocket"
	"github.com/wuxiansheng8/BNxinhao/backend/internal/domain"
	"github.com/wuxiansheng8/BNxinhao/backend/internal/logger"
)

type eqnWSMessage struct {
	SourceName    string   `json:"source_name"`
	NewsTitle     string   `json:"news_title"`
	CoinsIncluded []string `json:"coins_included"`
	URL           string   `json:"url"`
	Timestamp     int64    `json:"timestamp"`
}

// EqnWS 接入方程式新闻公开主频道 WebSocket (wss://api.eqn.news/public/ws)。
type EqnWS struct {
	enabled bool
	log     *logger.Logger

	mu        sync.RWMutex
	connected bool
	latencyMs int64
	lastMsgAt int64
	lastErr   string
	msgCount  atomic.Int64
}

func NewEqnWS(enabled bool, log *logger.Logger) *EqnWS {
	return &EqnWS{enabled: enabled, log: log}
}

func (e *EqnWS) Name() string  { return "eqn_ws" }
func (e *EqnWS) Label() string { return "EQN 主频道 WS" }

func (e *EqnWS) Status() domain.SourceHealth {
	e.mu.RLock()
	defer e.mu.RUnlock()
	return domain.SourceHealth{
		Name:          e.Name(),
		Label:         e.Label(),
		Enabled:       e.enabled,
		Connected:     e.connected,
		LatencyMs:     e.latencyMs,
		LastMessageAt: e.lastMsgAt,
		LastError:     e.lastErr,
		MessageCount:  e.msgCount.Load(),
	}
}

func (e *EqnWS) Start(ctx context.Context, out chan<- domain.RawMessage) error {
	if !e.enabled {
		return nil
	}
	backoff := time.Second
	for {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		err := e.runSession(ctx, out)
		e.mu.Lock()
		e.connected = false
		if err != nil && ctx.Err() == nil {
			e.lastErr = err.Error()
		}
		e.mu.Unlock()
		if ctx.Err() != nil {
			return ctx.Err()
		}
		e.log.Warn("公告", "", "EQN 主频道 WS 连接断开 (%v)，%s 后重连", err, backoff)
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(backoff):
		}
		if backoff < 30*time.Second {
			backoff *= 2
		}
	}
}

func (e *EqnWS) runSession(ctx context.Context, out chan<- domain.RawMessage) error {
	dialer := websocket.Dialer{HandshakeTimeout: 10 * time.Second}
	conn, _, err := dialer.DialContext(ctx, "wss://api.eqn.news/public/ws", http.Header{
		"User-Agent": []string{"BNxinhao-Sniper/1.0"},
	})
	if err != nil {
		return err
	}
	defer conn.Close()

	e.mu.Lock()
	e.connected = true
	e.lastErr = ""
	e.mu.Unlock()
	e.log.Info("公告", "", "EQN 主频道 WS 已连接 (wss://api.eqn.news/public/ws)")

	var writeMu sync.Mutex
	var lastPingAt time.Time
	pingDone := make(chan struct{})
	defer close(pingDone)

	// 官方规范：每 30 秒发送文本帧 "ping"，服务端回复 "pong"
	go func() {
		ticker := time.NewTicker(30 * time.Second)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-pingDone:
				return
			case <-ticker.C:
				writeMu.Lock()
				lastPingAt = time.Now()
				err := conn.WriteMessage(websocket.TextMessage, []byte("ping"))
				writeMu.Unlock()
				if err != nil {
					return
				}
			}
		}
	}()

	go func() {
		select {
		case <-ctx.Done():
			_ = conn.Close()
		case <-pingDone:
		}
	}()

	for {
		_, data, err := conn.ReadMessage()
		if err != nil {
			return err
		}
		recvAt := time.Now()
		txt := string(data)
		if txt == "pong" {
			writeMu.Lock()
			if !lastPingAt.IsZero() {
				rtt := time.Since(lastPingAt).Milliseconds()
				e.mu.Lock()
				e.latencyMs = rtt
				e.mu.Unlock()
			}
			writeMu.Unlock()
			continue
		}

		var msg eqnWSMessage
		if err := json.Unmarshal(data, &msg); err != nil || msg.NewsTitle == "" {
			continue
		}
		pubAt := recvAt.UTC()
		if msg.Timestamp > 0 {
			pubAt = time.Unix(msg.Timestamp, 0).UTC()
		}
		e.mu.Lock()
		e.lastMsgAt = recvAt.UTC().UnixMilli()
		e.mu.Unlock()
		e.msgCount.Add(1)

		srcID := msg.URL
		if srcID == "" {
			srcID = fmt.Sprintf("eqn:%d:%s", msg.Timestamp, msg.NewsTitle)
		}
		select {
		case out <- domain.RawMessage{
			Source:          e.Name(),
			VenueHint:       "",
			SourceMessageID: srcID,
			EventStatus:     "FIRST_SEEN", // DEC-13: EQN 无 CREATED 字段，标为 FIRST_SEEN
			Title:           msg.NewsTitle,
			Body:            msg.SourceName,
			URL:             msg.URL,
			CoinsHint:       msg.CoinsIncluded,
			PublishedAt:     pubAt,
			ReceivedAt:      recvAt,
		}:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}
