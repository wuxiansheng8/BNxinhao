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

type bithumbNotice struct {
	Categories  []string `json:"categories"`
	Title       string   `json:"title"`
	PCURL       string   `json:"pc_url"`
	PublishedAt string   `json:"published_at"`
	ModifiedAt  string   `json:"modified_at"`
}

// BithumbREST 轮询 Bithumb 官方公告接口 (https://api.bithumb.com/v1/notices)。
type BithumbREST struct {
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

func NewBithumbREST(enabled bool, log *logger.Logger) *BithumbREST {
	return &BithumbREST{
		enabled: enabled,
		log:     log,
		client:  &http.Client{Timeout: 5 * time.Second},
		seen:    make(map[string]int64),
	}
}

func (b *BithumbREST) Name() string  { return "bithumb_rest" }
func (b *BithumbREST) Label() string { return "Bithumb 官方 REST" }

func (b *BithumbREST) Status() domain.SourceHealth {
	b.mu.RLock()
	defer b.mu.RUnlock()
	return domain.SourceHealth{
		Name:          b.Name(),
		Label:         b.Label(),
		Enabled:       b.enabled,
		Connected:     b.connected,
		LatencyMs:     b.latencyMs,
		LastMessageAt: b.lastMsgAt,
		LastError:     b.lastErr,
		MessageCount:  b.msgCount.Load(),
	}
}

func (b *BithumbREST) Start(ctx context.Context, out chan<- domain.RawMessage) error {
	if !b.enabled {
		return nil
	}
	b.poll(ctx, out, true)
	b.log.Info("公告", "", "Bithumb 官方公告 REST 轮询已启动")

	// 官方限速：每 IP 每秒 1 次，设置为 1200ms 稳妥运行
	ticker := time.NewTicker(1200 * time.Millisecond)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
			b.poll(ctx, out, false)
		}
	}
}

func (b *BithumbREST) poll(ctx context.Context, out chan<- domain.RawMessage, warmup bool) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, "https://api.bithumb.com/v1/notices?count=5", nil)
	if err != nil {
		return
	}
	req.Header.Set("Accept", "application/json")
	t0 := time.Now()
	resp, err := b.client.Do(req)
	rtt := time.Since(t0).Milliseconds()
	if err != nil {
		b.mu.Lock()
		b.connected = false
		b.lastErr = err.Error()
		b.mu.Unlock()
		return
	}
	defer resp.Body.Close()

	body, err := io.ReadAll(io.LimitReader(resp.Body, 512*1024))
	if err != nil || resp.StatusCode != http.StatusOK {
		b.mu.Lock()
		b.connected = false
		b.lastErr = fmt.Sprintf("HTTP %d", resp.StatusCode)
		b.mu.Unlock()
		return
	}

	var items []bithumbNotice
	if err := json.Unmarshal(body, &items); err != nil {
		return
	}

	b.mu.Lock()
	b.connected = true
	b.latencyMs = rtt
	b.lastErr = ""
	b.mu.Unlock()

	now := time.Now()
	kstLoc := time.FixedZone("KST", 9*3600)

	for _, it := range items {
		if it.Title == "" {
			continue
		}
		key := it.PCURL + "|" + it.PublishedAt
		nowUnix := now.Unix()
		b.mu.Lock()
		_, exists := b.seen[key]
		if !exists {
			if len(b.seen) > 2000 {
				// 仅清理超过 6 小时的旧键，绝不整表清空以免重放当前页旧公告
				cutoff := nowUnix - 6*3600
				for k, ts := range b.seen {
					if ts < cutoff {
						delete(b.seen, k)
					}
				}
			}
			b.seen[key] = nowUnix
		}
		b.mu.Unlock()
		if exists || warmup {
			continue
		}

		pubAt := now.UTC()
		if t, err := time.ParseInLocation("2006-01-02 15:04:05", it.PublishedAt, kstLoc); err == nil {
			pubAt = t.UTC()
		}

		b.mu.Lock()
		b.lastMsgAt = now.UTC().UnixMilli()
		b.mu.Unlock()
		b.msgCount.Add(1)

		select {
		case out <- domain.RawMessage{
			Source:          b.Name(),
			VenueHint:       "BITHUMB",
			SourceMessageID: key,
			EventStatus:     "FIRST_SEEN",
			Title:           it.Title,
			Body:            "CATEGORIES:" + strings.Join(it.Categories, ","),
			URL:             it.PCURL,
			PublishedAt:     pubAt,
			ReceivedAt:      now,
		}:
		case <-ctx.Done():
			return
		}
	}
}
