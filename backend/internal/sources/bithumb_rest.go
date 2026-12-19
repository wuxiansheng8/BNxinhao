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
// 配置韩所代理池时自动多 IP 轮询提速；未配置时自动直连。
type BithumbREST struct {
	enabled      bool
	pool         *KRProxyPool
	log          *logger.Logger
	directClient *http.Client

	mu         sync.RWMutex
	connected  bool
	warmedUp   bool
	consecFail int
	latencyMs  int64
	lastMsgAt  int64
	lastErr    string
	msgCount   atomic.Int64
	seen       map[string]int64
}

func NewBithumbREST(enabled bool, pool *KRProxyPool, log *logger.Logger) *BithumbREST {
	return &BithumbREST{
		enabled:      enabled,
		pool:         pool,
		log:          log,
		directClient: &http.Client{Timeout: 5 * time.Second},
		seen:         make(map[string]int64),
	}
}

func (b *BithumbREST) Name() string { return "bithumb_rest" }

func (b *BithumbREST) Label() string {
	n := b.pool.Len()
	if n > 0 {
		return fmt.Sprintf("Bithumb 官方 REST (%dIP · %.2fs)", n, b.effectiveInterval().Seconds())
	}
	return "Bithumb 官方 REST (直连)"
}

func (b *BithumbREST) effectiveInterval() time.Duration {
	n := b.pool.Len()
	if n <= 0 {
		return 1200 * time.Millisecond
	}
	// Bithumb 官方单 IP 限制约 1 次/秒，单 IP 保守按 2.0s 分摊，多 IP 合并最快压至 350ms
	ms := 2000 / n
	if ms < 350 {
		ms = 350
	}
	return time.Duration(ms) * time.Millisecond
}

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
	interval := b.effectiveInterval()
	b.poll(ctx, out)
	if b.pool.Len() > 0 {
		b.log.Info("公告", "", "Bithumb 官方公告 REST 轮询已启动（共享代理池 %d 节点，轮询间隔 %.2fs）", b.pool.Len(), interval.Seconds())
	} else {
		b.log.Info("公告", "", "Bithumb 官方公告 REST 轮询已启动（直连模式，轮询间隔 %.2fs）", interval.Seconds())
	}

	concurrency := b.pool.Len()
	if concurrency < 1 {
		concurrency = 1
	}
	sem := make(chan struct{}, concurrency)
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
			select {
			case sem <- struct{}{}:
				go func() {
					defer func() { <-sem }()
					b.poll(ctx, out)
				}()
			default:
			}
		}
	}
}

func (b *BithumbREST) markFailure(errMsg string) {
	b.mu.Lock()
	b.consecFail++
	b.lastErr = errMsg
	failThreshold := 3
	if n := b.pool.Len(); n > 0 && n < failThreshold {
		failThreshold = n
	} else if b.pool.Len() == 0 {
		failThreshold = 1
	}
	if b.consecFail >= failThreshold {
		b.connected = false
	}
	b.mu.Unlock()
}

func (b *BithumbREST) poll(ctx context.Context, out chan<- domain.RawMessage) {
	var node *ProxyNode
	client := b.directClient
	if b.pool.Len() > 0 {
		node = b.pool.PickForBithumb()
		if node != nil && node.Client != nil {
			client = node.Client
		}
	}

	reqCtx, cancel := context.WithTimeout(ctx, 4*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(reqCtx, http.MethodGet, "https://api.bithumb.com/v1/notices?count=5", nil)
	if err != nil {
		return
	}
	req.Header.Set("Accept", "application/json")
	req.Header.Set("User-Agent", "Mozilla/5.0")

	t0 := time.Now()
	resp, err := client.Do(req)
	rtt := time.Since(t0).Milliseconds()
	if err != nil {
		if node != nil {
			_, cErr := b.pool.RecordBithumbResult(node, 0, err)
			if ctx.Err() == nil {
				b.log.Warn("公告", "", "Bithumb 代理 #%d (%s) 连接失败/失效（累计失败: %d 次）: %v，该节点冷却 60s",
					node.Index, node.Host, cErr, err)
			}
		}
		b.markFailure(err.Error())
		return
	}
	defer resp.Body.Close()

	body, err := io.ReadAll(io.LimitReader(resp.Body, 512*1024))
	if err != nil || resp.StatusCode != http.StatusOK {
		if node != nil {
			c429, _ := b.pool.RecordBithumbResult(node, resp.StatusCode, err)
			if resp.StatusCode == http.StatusTooManyRequests {
				b.log.Warn("公告", "", "Bithumb 代理 #%d (%s) 触发 429 限流（累计 429: %d 次），冷却 5s", node.Index, node.Host, c429)
			}
		} else if resp.StatusCode == http.StatusTooManyRequests {
			b.log.Warn("公告", "", "Bithumb 直连触发 429 限流")
		}
		b.markFailure(fmt.Sprintf("HTTP %d", resp.StatusCode))
		return
	}

	var items []bithumbNotice
	if err := json.Unmarshal(body, &items); err != nil {
		return
	}
	if node != nil {
		b.pool.RecordBithumbResult(node, http.StatusOK, nil)
	}

	b.mu.Lock()
	isWarmup := !b.warmedUp
	b.warmedUp = true
	b.connected = true
	b.consecFail = 0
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
		if exists || isWarmup {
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
