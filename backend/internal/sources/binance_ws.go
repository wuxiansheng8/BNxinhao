package sources

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"
	"sync"
	"sync/atomic"
	"time"

	"github.com/gorilla/websocket"
	"github.com/wuxiansheng8/BNxinhao/backend/internal/domain"
	"github.com/wuxiansheng8/BNxinhao/backend/internal/exchange"
	"github.com/wuxiansheng8/BNxinhao/backend/internal/logger"
)

type binanceAnnEnvelope struct {
	Type  string `json:"type"`
	Topic string `json:"topic"`
	Data  string `json:"data"`
}

type binanceAnnData struct {
	CatalogID   int64  `json:"catalogId"`
	CatalogName string `json:"catalogName"`
	PublishDate int64  `json:"publishDate"`
	Title       string `json:"title"`
	Body        string `json:"body"`
}

// BinanceAnnouncementWS 接入币安官方公告 WebSocket (com_announcement_en)。
type BinanceAnnouncementWS struct {
	enabled   bool
	keyType   string
	apiKey    string
	apiSecret string
	log       *logger.Logger

	mu        sync.RWMutex
	connected bool
	latencyMs int64
	lastMsgAt int64
	lastErr   string
	msgCount  atomic.Int64
}

func NewBinanceAnnouncementWS(enabled bool, keyType, apiKey, apiSecret string, log *logger.Logger) *BinanceAnnouncementWS {
	return &BinanceAnnouncementWS{
		enabled:   enabled,
		keyType:   keyType,
		apiKey:    apiKey,
		apiSecret: apiSecret,
		log:       log,
	}
}

func (b *BinanceAnnouncementWS) Name() string  { return "binance_ws" }
func (b *BinanceAnnouncementWS) Label() string { return "币安官方公告 WS" }

func (b *BinanceAnnouncementWS) Status() domain.SourceHealth {
	b.mu.RLock()
	defer b.mu.RUnlock()
	disabledReason := ""
	if b.enabled && (b.apiKey == "" || b.apiSecret == "") {
		disabledReason = "未配置币安 API 密钥"
	} else {
		disabledReason = b.lastErr
	}
	return domain.SourceHealth{
		Name:          b.Name(),
		Label:         b.Label(),
		Enabled:       b.enabled && b.apiKey != "" && b.apiSecret != "",
		Connected:     b.connected,
		LatencyMs:     b.latencyMs,
		LastMessageAt: b.lastMsgAt,
		LastError:     disabledReason,
		MessageCount:  b.msgCount.Load(),
	}
}

const minStableAnnWSSession = 10 * time.Second

func (b *BinanceAnnouncementWS) Start(ctx context.Context, out chan<- domain.RawMessage) error {
	if !b.enabled || b.apiKey == "" || b.apiSecret == "" {
		return nil
	}
	backoff := time.Second
	for {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		wasStable, err := b.runSession(ctx, out)
		b.mu.Lock()
		b.connected = false
		if err != nil && ctx.Err() == nil {
			b.lastErr = err.Error()
		}
		b.mu.Unlock()
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if wasStable {
			// 仅当本次连接曾稳定在线 >=10s 时重置退避为 1 秒；握手后 <10s 闪断则继续指数退避防重连风暴
			backoff = time.Second
		}
		b.log.Warn("公告", "", "币安官方公告 WS 断开 (%v)，%s 后重连", err, backoff)
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(backoff):
		}
		if backoff < 15*time.Second {
			backoff *= 2
			if backoff > 15*time.Second {
				backoff = 15 * time.Second
			}
		}
	}
}

func randomHex(nBytes int) string {
	buf := make([]byte, nBytes)
	_, _ = rand.Read(buf)
	return hex.EncodeToString(buf)
}

func (b *BinanceAnnouncementWS) runSession(ctx context.Context, out chan<- domain.RawMessage) (bool, error) {
	ts := time.Now().UTC().UnixMilli()
	rnd := randomHex(16)
	// 官方文档要求按参数字母序拼接签名：random, recvWindow, timestamp, topic
	qs := fmt.Sprintf("random=%s&recvWindow=30000&timestamp=%d&topic=com_announcement_en", rnd, ts)
	sig, err := exchange.SignPayload(b.keyType, b.apiSecret, qs)
	if err != nil {
		return false, fmt.Errorf("签名失败: %w", err)
	}
	wsURL := fmt.Sprintf("wss://api.binance.com/sapi/wss?%s&signature=%s", qs, url.QueryEscape(sig))

	dialer := websocket.Dialer{HandshakeTimeout: 10 * time.Second}
	conn, _, err := dialer.DialContext(ctx, wsURL, http.Header{
		"X-MBX-APIKEY": []string{b.apiKey},
	})
	if err != nil {
		return false, err
	}
	defer conn.Close()

	// 币安 SAPI WS 最长有效 24 小时，提前在 23 小时 30 分主动轮换重连
	sessionCtx, sessionCancel := context.WithTimeout(ctx, 23*time.Hour+30*time.Minute)
	defer sessionCancel()

	connectedAt := time.Now()
	b.mu.Lock()
	b.connected = true
	b.lastErr = ""
	b.mu.Unlock()
	b.log.Info("公告", "", "币安官方公告 WS 已连接 (com_announcement_en)")

	var pongMu sync.Mutex
	var lastPingAt time.Time
	conn.SetPongHandler(func(string) error {
		pongMu.Lock()
		if !lastPingAt.IsZero() {
			rtt := time.Since(lastPingAt).Milliseconds()
			b.mu.Lock()
			b.latencyMs = rtt
			b.mu.Unlock()
		}
		pongMu.Unlock()
		return nil
	})

	done := make(chan struct{})
	defer close(done)

	// 每 30 秒发送 PING（1 分钟无 PING 服务器将断连）
	go func() {
		ticker := time.NewTicker(30 * time.Second)
		defer ticker.Stop()
		for {
			select {
			case <-sessionCtx.Done():
				_ = conn.Close()
				return
			case <-done:
				return
			case <-ticker.C:
				pongMu.Lock()
				lastPingAt = time.Now()
				err := conn.WriteControl(websocket.PingMessage, nil, time.Now().Add(5*time.Second))
				pongMu.Unlock()
				if err != nil {
					return
				}
			}
		}
	}()

	for {
		_, data, err := conn.ReadMessage()
		if err != nil {
			return time.Since(connectedAt) >= minStableAnnWSSession, err
		}
		recvAt := time.Now()
		var env binanceAnnEnvelope
		if err := json.Unmarshal(data, &env); err != nil {
			continue
		}
		if env.Topic != "com_announcement_en" || env.Data == "" {
			continue
		}
		var ann binanceAnnData
		if err := json.Unmarshal([]byte(env.Data), &ann); err != nil || ann.Title == "" {
			continue
		}
		pubAt := recvAt.UTC()
		if ann.PublishDate > 0 {
			pubAt = time.UnixMilli(ann.PublishDate).UTC()
		}
		b.mu.Lock()
		b.lastMsgAt = recvAt.UTC().UnixMilli()
		b.mu.Unlock()
		b.msgCount.Add(1)

		msgID := fmt.Sprintf("bn:%d:%d", ann.CatalogID, ann.PublishDate)
		select {
		case out <- domain.RawMessage{
			Source:          b.Name(),
			VenueHint:       "BINANCE",
			SourceMessageID: msgID,
			EventStatus:     "CREATED",
			Title:           ann.Title,
			Body:            ann.CatalogName + "\n" + ann.Body,
			URL:             "https://www.binance.com/en/support/announcement",
			PublishedAt:     pubAt,
			ReceivedAt:      recvAt,
		}:
		case <-ctx.Done():
			return time.Since(connectedAt) >= minStableAnnWSSession, ctx.Err()
		}
	}
}
