package sources

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/gorilla/websocket"
	"github.com/wuxiansheng8/BNxinhao/backend/internal/domain"
	"github.com/wuxiansheng8/BNxinhao/backend/internal/logger"
)

type eqnWSMessage struct {
	SourceName    string   `json:"source_name"`
	Source        string   `json:"source"`
	NewsTitle     string   `json:"news_title"`
	NewsTitleZH   string   `json:"news_title_zh"`
	Title         string   `json:"title"`
	EN            string   `json:"en"`
	ZH            string   `json:"zh"`
	CoinsIncluded []string `json:"coins_included"`
	Coins         []string `json:"coins"`
	URL           string   `json:"url"`
	Timestamp     int64    `json:"timestamp"`
}

func parseEqnWSFrame(data []byte) (title, source, url string, coins []string, ts int64, ok bool) {
	var msg eqnWSMessage
	if err := json.Unmarshal(data, &msg); err != nil {
		return "", "", "", nil, 0, false
	}
	for _, cand := range []string{msg.NewsTitle, msg.EN, msg.Title, msg.NewsTitleZH, msg.ZH} {
		if s := strings.TrimSpace(cand); s != "" {
			title = s
			break
		}
	}
	if title == "" {
		return "", "", "", nil, 0, false
	}
	source = strings.TrimSpace(msg.SourceName)
	if source == "" {
		source = strings.TrimSpace(msg.Source)
	}
	coins = msg.CoinsIncluded
	if len(coins) == 0 {
		coins = msg.Coins
	}
	return title, source, strings.TrimSpace(msg.URL), coins, msg.Timestamp, true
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

		title, srcName, msgURL, coins, ts, ok := parseEqnWSFrame(data)
		if !ok {
			preview := txt
			if len(preview) > 240 {
				preview = preview[:240] + "..."
			}
			e.log.Warn("公告", "", "EQN 主频道 WS 收到未识别/空标题帧（已记录原文便于排查）: %s", preview)
			continue
		}
		pubAt := recvAt.UTC()
		if ts > 0 {
			if ts > 1e12 {
				pubAt = time.UnixMilli(ts).UTC()
			} else {
				pubAt = time.Unix(ts, 0).UTC()
			}
		}
		e.mu.Lock()
		e.lastMsgAt = recvAt.UTC().UnixMilli()
		e.mu.Unlock()
		e.msgCount.Add(1)

		srcID := msgURL
		if srcID == "" {
			srcID = fmt.Sprintf("eqn:%d:%s", ts, title)
		}
		select {
		case out <- domain.RawMessage{
			Source:          e.Name(),
			VenueHint:       "",
			SourceMessageID: srcID,
			EventStatus:     "FIRST_SEEN", // DEC-13: EQN 无 CREATED 字段，标为 FIRST_SEEN
			Title:           title,
			Body:            srcName,
			URL:             msgURL,
			CoinsHint:       coins,
			PublishedAt:     pubAt,
			ReceivedAt:      recvAt,
		}:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}
