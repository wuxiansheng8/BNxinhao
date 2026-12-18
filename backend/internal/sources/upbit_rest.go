package sources

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/wuxiansheng8/BNxinhao/backend/internal/domain"
	"github.com/wuxiansheng8/BNxinhao/backend/internal/logger"
)

const (
	upbitListURL   = "https://api-manager.upbit.com/api/v1/announcements?os=web&page=1&per_page=5&category=trade"
	upbitDetailFmt = "https://api-manager.upbit.com/api/v1/announcements/%d"
)

var reUpbitTitleHasMarket = regexp.MustCompile(`(?i)\b(KRW|BTC|USDT)\b|원화\s*마켓|한화\s*마켓|韩元`)

type upbitListResponse struct {
	Success bool `json:"success"`
	Data    struct {
		Notices []upbitNoticeItem `json:"notices"`
	} `json:"data"`
}

type upbitNoticeItem struct {
	ID            int64  `json:"id"`
	Title         string `json:"title"`
	ListedAt      string `json:"listed_at"`
	FirstListedAt string `json:"first_listed_at"`
	Category      string `json:"category"`
}

type upbitDetailResponse struct {
	Success bool `json:"success"`
	Data    struct {
		ID    int64  `json:"id"`
		Title string `json:"title"`
		Body  string `json:"body"`
	} `json:"data"`
}

// UpbitREST 通过多 IP 代理池错峰轮询 Upbit 官方交易公告 REST 接口，
// 发现标题未标明市场的新上币公告时，立刻换下一个空闲 IP 接力拉取官方正文 HTML 表格。
type UpbitREST struct {
	enabled          bool
	pool             *KRProxyPool
	perIPIntervalSec float64
	log              *logger.Logger

	mu        sync.RWMutex
	connected bool
	latencyMs int64
	lastMsgAt int64
	lastErr   string
	msgCount  atomic.Int64
	seen      map[int64]int64
}

func NewUpbitREST(enabled bool, pool *KRProxyPool, perIPIntervalSec float64, log *logger.Logger) *UpbitREST {
	if perIPIntervalSec < 1.0 {
		perIPIntervalSec = 6.3
	}
	if perIPIntervalSec > 60.0 {
		perIPIntervalSec = 60.0
	}
	return &UpbitREST{
		enabled:          enabled,
		pool:             pool,
		perIPIntervalSec: perIPIntervalSec,
		log:              log,
		seen:             make(map[int64]int64),
	}
}

func (u *UpbitREST) Name() string { return "upbit_rest" }

func (u *UpbitREST) Label() string {
	n := u.pool.Len()
	if n == 0 {
		return "Upbit 官方 REST (未配代理)"
	}
	eff := u.effectiveInterval().Seconds()
	return fmt.Sprintf("Upbit 官方 REST (%dIP · %.2fs)", n, eff)
}

func (u *UpbitREST) effectiveInterval() time.Duration {
	n := u.pool.Len()
	if n <= 0 {
		return 6300 * time.Millisecond
	}
	ms := int64((u.perIPIntervalSec * 1000.0) / float64(n))
	if ms < 150 {
		ms = 150
	}
	return time.Duration(ms) * time.Millisecond
}

func (u *UpbitREST) Status() domain.SourceHealth {
	u.mu.RLock()
	defer u.mu.RUnlock()
	return domain.SourceHealth{
		Name:          u.Name(),
		Label:         u.Label(),
		Enabled:       u.enabled,
		Connected:     u.connected,
		LatencyMs:     u.latencyMs,
		LastMessageAt: u.lastMsgAt,
		LastError:     u.lastErr,
		MessageCount:  u.msgCount.Load(),
	}
}

func (u *UpbitREST) Start(ctx context.Context, out chan<- domain.RawMessage) error {
	if !u.enabled {
		return nil
	}
	if u.pool.Len() == 0 {
		u.mu.Lock()
		u.connected = false
		u.lastErr = "未配置韩所代理池，请在《全局设置》添加有效代理 IP"
		u.mu.Unlock()
		u.log.Warn("公告", "", "Upbit 官方 REST 未启动：请先在《全局设置》配置韩所代理池")
		<-ctx.Done()
		return ctx.Err()
	}

	eff := u.effectiveInterval()
	u.poll(ctx, out, true)
	u.log.Info("公告", "", "Upbit 官方 REST 已启动：代理池 %d 个节点，单 IP 间隔 %.1fs，合计轮询间隔 %.2fs",
		u.pool.Len(), u.perIPIntervalSec, eff.Seconds())

	ticker := time.NewTicker(eff)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
			u.poll(ctx, out, false)
		}
	}
}

func (u *UpbitREST) poll(ctx context.Context, out chan<- domain.RawMessage, warmup bool) {
	minInterval := time.Duration(u.perIPIntervalSec * float64(time.Second))
	node, waitDur := u.pool.PickForUpbit(0, minInterval)
	if node == nil {
		// 所有节点尚在单 IP 最小间隔或 429/403 冷却期内，跳过本拍不越界
		if waitDur > 0 && warmup {
			return
		}
		return
	}

	reqCtx, cancel := context.WithTimeout(ctx, 4*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(reqCtx, http.MethodGet, upbitListURL, nil)
	if err != nil {
		return
	}
	req.Header.Set("Accept", "application/json")
	req.Header.Set("User-Agent", "Mozilla/5.0")

	t0 := time.Now()
	resp, err := node.Client.Do(req)
	rtt := time.Since(t0).Milliseconds()
	if err != nil {
		u.pool.RecordUpbitResult(node, 0, err)
		u.mu.Lock()
		u.connected = false
		u.lastErr = fmt.Sprintf("代理#%d(%s): %v", node.Index, node.Host, err)
		u.mu.Unlock()
		return
	}
	defer resp.Body.Close()

	raw, readErr := io.ReadAll(io.LimitReader(resp.Body, 512<<10))
	if readErr != nil {
		u.pool.RecordUpbitResult(node, resp.StatusCode, readErr)
		return
	}

	if resp.StatusCode != http.StatusOK {
		c429, c403 := u.pool.RecordUpbitResult(node, resp.StatusCode, nil)
		switch resp.StatusCode {
		case http.StatusTooManyRequests:
			u.log.Warn("公告", "", "Upbit 代理 #%d (%s) 触发 429 限流（累计 429: %d 次，单 IP 间隔 %.1fs），该节点冷却 15s",
				node.Index, node.Host, c429, u.perIPIntervalSec)
		case http.StatusForbidden:
			u.log.Warn("公告", "", "Upbit 代理 #%d (%s) 返回 403 被盾拦截（累计 403: %d 次），该节点冷却 60s",
				node.Index, node.Host, c403)
		default:
			u.log.Warn("公告", "", "Upbit 代理 #%d (%s) 列表请求异常: HTTP %d", node.Index, node.Host, resp.StatusCode)
		}
		u.mu.Lock()
		u.lastErr = fmt.Sprintf("代理#%d(%s) HTTP %d", node.Index, node.Host, resp.StatusCode)
		u.mu.Unlock()
		return
	}

	var parsed upbitListResponse
	if err := json.Unmarshal(raw, &parsed); err != nil || !parsed.Success {
		u.pool.RecordUpbitResult(node, resp.StatusCode, fmt.Errorf("bad json"))
		return
	}
	u.pool.RecordUpbitResult(node, http.StatusOK, nil)

	u.mu.Lock()
	u.connected = true
	u.latencyMs = rtt
	u.lastErr = ""
	u.mu.Unlock()

	now := time.Now()
	nowUnix := now.Unix()

	for _, it := range parsed.Data.Notices {
		if it.ID <= 0 || strings.TrimSpace(it.Title) == "" {
			continue
		}
		u.mu.Lock()
		_, exists := u.seen[it.ID]
		if !exists {
			if len(u.seen) > 2000 {
				cutoff := nowUnix - 6*3600
				for k, ts := range u.seen {
					if ts < cutoff {
						delete(u.seen, k)
					}
				}
			}
			u.seen[it.ID] = nowUnix
		}
		u.mu.Unlock()
		if exists || warmup {
			continue
		}

		pubAt := now.UTC()
		tsStr := it.FirstListedAt
		if tsStr == "" {
			tsStr = it.ListedAt
		}
		if tsStr != "" {
			if t, err := time.Parse(time.RFC3339, tsStr); err == nil {
				pubAt = t.UTC()
			}
		}

		body := ""
		if upbitNeedsDetailFetch(it.Title) {
			// 换下一个空闲 IP 接力秒拉官方正文 HTML 表格，避免撞原 IP 的 6 秒 429 限制
			detailBody, detailNode, detailMs, detailErr := u.fetchDetailRelay(ctx, it.ID, node.Index)
			if detailErr != nil {
				u.log.Warn("公告", "", "Upbit 公告(id=%d) 换 IP 接力拉取正文失败 (%dms): %v", it.ID, detailMs, detailErr)
			} else {
				body = detailBody
				u.log.Info("公告", "", "Upbit 公告(id=%d) 由代理 #%d (%s) 接力拉取官方正文成功 (%dms)",
					it.ID, detailNode.Index, detailNode.Host, detailMs)
			}
		}

		u.mu.Lock()
		u.lastMsgAt = now.UTC().UnixMilli()
		u.mu.Unlock()
		u.msgCount.Add(1)

		select {
		case out <- domain.RawMessage{
			Source:          u.Name(),
			VenueHint:       "UPBIT",
			SourceMessageID: strconv.FormatInt(it.ID, 10),
			EventStatus:     "CREATED",
			Title:           it.Title,
			Body:            body,
			URL:             fmt.Sprintf("https://upbit.com/service_center/notice?id=%d", it.ID),
			PublishedAt:     pubAt,
			ReceivedAt:      now,
		}:
		case <-ctx.Done():
			return
		}
	}
}

// upbitNeedsDetailFetch 判断 Upbit 公告标题是否缺少市场信息（如多币种上新），需要接力拉取正文表格。
func upbitNeedsDetailFetch(title string) bool {
	lower := strings.ToLower(title)
	isListing := strings.Contains(title, "신규 거래지원") ||
		strings.Contains(title, "마켓 추가") ||
		strings.Contains(title, "거래지원 안내") ||
		strings.Contains(lower, "market support") ||
		strings.Contains(lower, "new trading support")
	if !isListing {
		return false
	}
	// 如果标题已明确包含市场标签（例如單币种 "(KRW, BTC, USDT 마켓)"），无需多等 40ms 拉正文，直接 0 延迟触发
	return !reUpbitTitleHasMarket.MatchString(title)
}

func (u *UpbitREST) fetchDetailRelay(ctx context.Context, noticeID int64, excludeIdx int) (string, *ProxyNode, int64, error) {
	maxTry := 2
	if u.pool.Len() < 2 {
		maxTry = 1
	}
	var lastErr error
	var lastMs int64
	triedExclude := excludeIdx

	for attempt := 0; attempt < maxTry; attempt++ {
		relayNode, _ := u.pool.PickForUpbit(triedExclude, 0)
		if relayNode == nil {
			return "", nil, lastMs, fmt.Errorf("暂无可用空闲代理节点")
		}
		triedExclude = relayNode.Index

		dCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
		req, err := http.NewRequestWithContext(dCtx, http.MethodGet, fmt.Sprintf(upbitDetailFmt, noticeID), nil)
		if err != nil {
			cancel()
			return "", relayNode, 0, err
		}
		req.Header.Set("Accept", "application/json")
		req.Header.Set("User-Agent", "Mozilla/5.0")

		t0 := time.Now()
		resp, err := relayNode.Client.Do(req)
		lastMs = time.Since(t0).Milliseconds()
		if err != nil {
			cancel()
			u.pool.RecordUpbitResult(relayNode, 0, err)
			lastErr = err
			continue
		}
		raw, readErr := io.ReadAll(io.LimitReader(resp.Body, 2<<20))
		resp.Body.Close()
		cancel()
		if readErr != nil {
			u.pool.RecordUpbitResult(relayNode, resp.StatusCode, readErr)
			lastErr = readErr
			continue
		}
		if resp.StatusCode != http.StatusOK {
			c429, c403 := u.pool.RecordUpbitResult(relayNode, resp.StatusCode, nil)
			if resp.StatusCode == http.StatusTooManyRequests {
				u.log.Warn("公告", "", "Upbit 详情接力代理 #%d (%s) 触发 429 限流（累计 429: %d 次），自动切换备用代理",
					relayNode.Index, relayNode.Host, c429)
			} else if resp.StatusCode == http.StatusForbidden {
				u.log.Warn("公告", "", "Upbit 详情接力代理 #%d (%s) 返回 403（累计 403: %d 次），自动切换备用代理",
					relayNode.Index, relayNode.Host, c403)
			}
			lastErr = fmt.Errorf("HTTP %d", resp.StatusCode)
			continue
		}

		var detail upbitDetailResponse
		if err := json.Unmarshal(raw, &detail); err != nil || !detail.Success || detail.Data.Body == "" {
			lastErr = fmt.Errorf("详情响应缺少 body")
			continue
		}
		u.pool.RecordUpbitResult(relayNode, http.StatusOK, nil)
		return detail.Data.Body, relayNode, lastMs, nil
	}
	return "", nil, lastMs, lastErr
}
