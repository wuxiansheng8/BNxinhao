package sources

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/wuxiansheng8/BNxinhao/backend/internal/domain"
	"github.com/wuxiansheng8/BNxinhao/backend/internal/logger"
)

// eqnRESTItem 匹配 EQN 官方 REST API (/public/v1/news) 真实返回结构 {items: [...]}。
type eqnRESTItem struct {
	No        int64           `json:"no"`
	Time      string          `json:"time"` // RFC3339，如 "2026-10-22T13:40:05.217Z"
	Channels  []string        `json:"channels"`
	Source    string          `json:"source"` // 如 "Binance EN", "Upbit"
	ZH        string          `json:"zh"`
	EN        string          `json:"en"`
	Coins     []string        `json:"coins"`
	URL       string          `json:"url"`
	SourceURL string          `json:"source_url"`
	AI        json.RawMessage `json:"ai"`
}

// extractEqnAISummary 安全提取 EQN ai.summary.points 文本，用于兜底提取标题未列币种的批量下架合约（如 PNUTUSDT/LYNUSDT/GUAUSDT）。
func extractEqnAISummary(raw json.RawMessage) string {
	if len(raw) == 0 || string(raw) == "null" {
		return ""
	}
	var ai struct {
		Summary *struct {
			Points []struct {
				EN string `json:"en"`
				ZH string `json:"zh"`
			} `json:"points"`
		} `json:"summary"`
	}
	if err := json.Unmarshal(raw, &ai); err != nil || ai.Summary == nil || len(ai.Summary.Points) == 0 {
		return ""
	}
	parts := make([]string, 0, len(ai.Summary.Points))
	for _, p := range ai.Summary.Points {
		if s := strings.TrimSpace(p.EN); s != "" {
			parts = append(parts, s)
		} else if s := strings.TrimSpace(p.ZH); s != "" {
			parts = append(parts, s)
		}
	}
	return strings.Join(parts, "\n")
}

type eqnRESTResp struct {
	Items      []eqnRESTItem `json:"items"`
	NextCursor string        `json:"next_cursor"`
}

func parseEqnRESTPayload(body []byte) ([]eqnRESTItem, error) {
	var wrapped eqnRESTResp
	if err := json.Unmarshal(body, &wrapped); err != nil {
		return nil, err
	}
	if wrapped.Items == nil {
		return nil, fmt.Errorf("EQN REST 响应缺少 items 字段")
	}
	return wrapped.Items, nil
}

// EqnREST 轮询 EQN binance 与 korea 频道作为辅助补漏来源。
type EqnREST struct {
	enabled bool
	log     *logger.Logger
	client  *http.Client

	mu        sync.RWMutex
	connected bool
	latencyMs int64
	lastMsgAt int64
	lastErr   string
	msgCount  atomic.Int64
	seen      map[string]int64
}

func NewEqnREST(enabled bool, log *logger.Logger) *EqnREST {
	return &EqnREST{
		enabled: enabled,
		log:     log,
		client:  &http.Client{Timeout: 5 * time.Second},
		seen:    make(map[string]int64),
	}
}

func (e *EqnREST) Name() string  { return "eqn_rest" }
func (e *EqnREST) Label() string { return "EQN 币安/韩所 REST" }

func (e *EqnREST) Status() domain.SourceHealth {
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

func (e *EqnREST) Start(ctx context.Context, out chan<- domain.RawMessage) error {
	if !e.enabled {
		return nil
	}
	// 首次预热标记历史公告，避免把旧闻当实时信号发出
	e.pollChannel(ctx, "binance", out, true)
	e.pollChannel(ctx, "korea", out, true)
	e.log.Info("公告", "", "EQN REST 辅助频道 (binance/korea) 已启动")

	// 每 500ms 交替轮询 binance 与 korea，实现单频道每秒 1 次高频抓取且错峰不突发
	ticker := time.NewTicker(500 * time.Millisecond)
	defer ticker.Stop()
	toggle := false
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
			toggle = !toggle
			if toggle {
				e.pollChannel(ctx, "binance", out, false)
			} else {
				e.pollChannel(ctx, "korea", out, false)
			}
		}
	}
}

func (e *EqnREST) pollChannel(ctx context.Context, ch string, out chan<- domain.RawMessage, warmup bool) {
	u := fmt.Sprintf("https://api.eqn.news/public/v1/news?channel=%s&limit=10", ch)
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u, nil)
	if err != nil {
		return
	}
	req.Header.Set("User-Agent", "BNxinhao-Sniper/1.0")
	t0 := time.Now()
	resp, err := e.client.Do(req)
	rtt := time.Since(t0).Milliseconds()
	if err != nil {
		e.mu.Lock()
		e.connected = false
		e.lastErr = err.Error()
		e.mu.Unlock()
		return
	}
	defer resp.Body.Close()

	body, err := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if err != nil || resp.StatusCode != http.StatusOK {
		e.mu.Lock()
		e.connected = false
		e.lastErr = fmt.Sprintf("HTTP %d", resp.StatusCode)
		e.mu.Unlock()
		return
	}

	items, parseErr := parseEqnRESTPayload(body)
	if parseErr != nil {
		e.mu.Lock()
		e.connected = false
		e.lastErr = "响应解析失败: " + parseErr.Error()
		e.mu.Unlock()
		return
	}

	// 仅在 HTTP 200 且响应结构解析成功后才标记在线
	e.mu.Lock()
	e.connected = true
	e.latencyMs = rtt
	e.lastErr = ""
	e.mu.Unlock()

	now := time.Now()
	for _, it := range items {
		// 优先使用英文原标题（保留完整币安/Upbit 关键词与市场列表），辅以中文标题
		title := strings.TrimSpace(it.EN)
		if title == "" {
			title = strings.TrimSpace(it.ZH)
		}
		if title == "" {
			continue
		}
		link := strings.TrimSpace(it.SourceURL)
		if link == "" {
			link = strings.TrimSpace(it.URL)
		}
		key := fmt.Sprintf("%s:%d:%s", ch, it.No, link)
		nowUnix := now.Unix()
		e.mu.Lock()
		_, exists := e.seen[key]
		if !exists {
			if len(e.seen) > 2000 {
				// 仅淘汰超过 6 小时的历史键，绝不整表清空重放当前列表旧闻
				cutoff := nowUnix - 6*3600
				for k, ts := range e.seen {
					if ts < cutoff {
						delete(e.seen, k)
					}
				}
			}
			e.seen[key] = nowUnix
		}
		e.mu.Unlock()
		if exists || warmup {
			continue
		}

		venue := ""
		if ch == "binance" {
			venue = "BINANCE"
		}
		pubAt := now.UTC()
		if it.Time != "" {
			if t, err := time.Parse(time.RFC3339Nano, it.Time); err == nil {
				pubAt = t.UTC()
			} else if t, err := time.Parse(time.RFC3339, it.Time); err == nil {
				pubAt = t.UTC()
			}
		}
		bodyText := strings.TrimSpace(it.Source)
		if it.ZH != "" && it.ZH != title {
			bodyText = strings.TrimSpace(bodyText + " " + it.ZH)
		}
		if aiSummary := extractEqnAISummary(it.AI); aiSummary != "" {
			bodyText = strings.TrimSpace(bodyText + "\n" + aiSummary)
		}

		e.mu.Lock()
		e.lastMsgAt = now.UTC().UnixMilli()
		e.mu.Unlock()
		e.msgCount.Add(1)

		select {
		case out <- domain.RawMessage{
			Source:          e.Name(),
			VenueHint:       venue,
			SourceMessageID: key,
			EventStatus:     "FIRST_SEEN",
			Title:           title,
			Body:            bodyText,
			URL:             link,
			CoinsHint:       it.Coins,
			PublishedAt:     pubAt,
			ReceivedAt:      now,
		}:
		case <-ctx.Done():
			return
		}
	}
}
