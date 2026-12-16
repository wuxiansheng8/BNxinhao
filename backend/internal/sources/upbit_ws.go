package sources

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"sync"
	"sync/atomic"
	"time"

	"github.com/golang-jwt/jwt/v5"
	"github.com/google/uuid"
	"github.com/gorilla/websocket"
	"github.com/wuxiansheng8/BNxinhao/backend/internal/domain"
	"github.com/wuxiansheng8/BNxinhao/backend/internal/logger"
)

type upbitAnnPayload struct {
	Type          string `json:"type"`
	EventType     string `json:"event_type"` // CREATED / UPDATED
	UUID          string `json:"uuid"`
	Title         string `json:"title"`
	Category      string `json:"category"`
	URL           string `json:"url"`
	FirstListedAt string `json:"first_listed_at"`
	ListedAt      string `json:"listed_at"`
	Timestamp     int64  `json:"timestamp"`
	Body          string `json:"body"`
}

// UpbitAnnouncementWS 接入 Upbit 官方公告私有 WebSocket (include_body=true)。
type UpbitAnnouncementWS struct {
	enabled   bool
	accessKey string
	secretKey string
	log       *logger.Logger

	mu        sync.RWMutex
	connected bool
	latencyMs int64
	lastMsgAt int64
	lastErr   string
	msgCount  atomic.Int64
}

func normalizeUpbitEventStatus(rawStatus string) string {
	switch rawStatus {
	case "CREATED", "UPDATED":
		return rawStatus
	default:
		// 失败关闭：未知或未来新增事件类型统一标为 UNKNOWN，绝不当作 CREATED 误触发开仓
		return "UNKNOWN"
	}
}
func NewUpbitAnnouncementWS(enabled bool, accessKey, secretKey string, log *logger.Logger) *UpbitAnnouncementWS {
	return &UpbitAnnouncementWS{
		enabled:   enabled,
		accessKey: accessKey,
		secretKey: secretKey,
		log:       log,
	}
}

func (u *UpbitAnnouncementWS) Name() string  { return "upbit_ws" }
func (u *UpbitAnnouncementWS) Label() string { return "Upbit 官方公告 WS" }

func (u *UpbitAnnouncementWS) Status() domain.SourceHealth {
	u.mu.RLock()
	defer u.mu.RUnlock()
	errMsg := u.lastErr
	active := u.enabled && u.accessKey != "" && u.secretKey != ""
	if u.enabled && !active {
		errMsg = "未配置 Upbit API Key（已自动禁用，由 EQN 兜底）"
	}
	return domain.SourceHealth{
		Name:          u.Name(),
		Label:         u.Label(),
		Enabled:       active,
		Connected:     u.connected,
		LatencyMs:     u.latencyMs,
		LastMessageAt: u.lastMsgAt,
		LastError:     errMsg,
		MessageCount:  u.msgCount.Load(),
	}
}

func (u *UpbitAnnouncementWS) Start(ctx context.Context, out chan<- domain.RawMessage) error {
	if !u.enabled || u.accessKey == "" || u.secretKey == "" {
		return nil
	}
	backoff := 2 * time.Second
	for {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		err := u.runSession(ctx, out)
		u.mu.Lock()
		u.connected = false
		if err != nil && ctx.Err() == nil {
			u.lastErr = err.Error()
		}
		u.mu.Unlock()
		if ctx.Err() != nil {
			return ctx.Err()
		}
		u.log.Warn("公告", "", "Upbit 官方公告 WS 断开 (%v)，%s 后重连", err, backoff)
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

func (u *UpbitAnnouncementWS) buildJWT() (string, error) {
	claims := jwt.MapClaims{
		"access_key": u.accessKey,
		"nonce":      uuid.NewString(),
	}
	token := jwt.NewWithClaims(jwt.SigningMethodHS256, claims)
	return token.SignedString([]byte(u.secretKey))
}

func (u *UpbitAnnouncementWS) runSession(ctx context.Context, out chan<- domain.RawMessage) error {
	jwtToken, err := u.buildJWT()
	if err != nil {
		return fmt.Errorf("生成 Upbit JWT 失败: %w", err)
	}
	dialer := websocket.Dialer{HandshakeTimeout: 10 * time.Second}
	conn, _, err := dialer.DialContext(ctx, "wss://api.upbit.com/websocket/v1/private", http.Header{
		"Authorization": []string{"Bearer " + jwtToken},
	})
	if err != nil {
		return err
	}
	defer conn.Close()

	// 订阅全部实时公告流（省略 categories 避免因分类枚举不匹配触发 INVALID_PARAM，统一由本地解析器精确分类）
	subPayload := []any{
		map[string]string{"ticket": "sniper-" + uuid.NewString()},
		map[string]any{
			"type":         "announcement",
			"include_body": true,
		},
		map[string]string{"format": "DEFAULT"},
	}
	if err := conn.WriteJSON(subPayload); err != nil {
		return err
	}

	u.mu.Lock()
	u.connected = true
	u.lastErr = ""
	u.mu.Unlock()
	u.log.Info("公告", "", "Upbit 官方公告 WS 已连接并开启 include_body 正文订阅")

	var pongMu sync.Mutex
	var lastPingAt time.Time
	conn.SetPongHandler(func(string) error {
		pongMu.Lock()
		if !lastPingAt.IsZero() {
			rtt := time.Since(lastPingAt).Milliseconds()
			u.mu.Lock()
			u.latencyMs = rtt
			u.mu.Unlock()
		}
		pongMu.Unlock()
		return nil
	})

	done := make(chan struct{})
	defer close(done)
	go func() {
		ticker := time.NewTicker(30 * time.Second)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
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
			return err
		}
		recvAt := time.Now()
		var ann upbitAnnPayload
		if err := json.Unmarshal(data, &ann); err != nil {
			continue
		}
		if ann.Type != "announcement" || ann.Title == "" {
			continue
		}
		status := normalizeUpbitEventStatus(ann.EventType)
		pubAt := recvAt.UTC()
		if t, err := time.Parse(time.RFC3339, ann.FirstListedAt); err == nil {
			pubAt = t.UTC()
		} else if ann.Timestamp > 0 {
			pubAt = time.UnixMilli(ann.Timestamp).UTC()
		}

		u.mu.Lock()
		u.lastMsgAt = recvAt.UTC().UnixMilli()
		u.mu.Unlock()
		u.msgCount.Add(1)

		select {
		case out <- domain.RawMessage{
			Source:          u.Name(),
			VenueHint:       "UPBIT",
			SourceMessageID: ann.UUID,
			EventStatus:     status,
			Title:           ann.Title,
			Body:            ann.Body,
			URL:             ann.URL,
			PublishedAt:     pubAt,
			ReceivedAt:      recvAt,
		}:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}
