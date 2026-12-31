package market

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
	"github.com/shopspring/decimal"
	"github.com/wuxiansheng8/BNxinhao/backend/internal/domain"
	"github.com/wuxiansheng8/BNxinhao/backend/internal/logger"
)

const (
	// 币安官方全市场精简行情流（每秒 1 帧，仅推送有成交变动的交易对）
	futuresMiniTickerURL = "wss://fstream.binance.com/market/ws/!miniTicker@arr"
	spotMiniTickerURL    = "wss://stream.binance.com:9443/ws/!miniTicker@arr"

	// 启动一次性价格预热接口，避免低流动性冷门币在首笔成交前缺失初始价
	futuresPriceSeedURL = "https://fapi.binance.com/fapi/v1/ticker/price"
	spotPriceSeedURL    = "https://api.binance.com/api/v3/ticker/price"

	// 行情流静音超时：!miniTicker@arr 每秒推送 1 帧，超过 30 秒无任何数据判定为僵死连接并主动重连
	miniTickerReadTimeout = 30 * time.Second
)

type priceSample struct {
	price decimal.Decimal
	tsMs  int64
}

type tickerBucket struct {
	latest  domain.BookTicker
	history []priceSample // 保留最近 ~90 秒用于防追涨追跌窗口对比
}

type miniTickerItem struct {
	EventType string `json:"e"`
	EventTime int64  `json:"E"`
	Symbol    string `json:"s"`
	Close     string `json:"c"`
}

type priceSeedItem struct {
	Symbol string `json:"symbol"`
	Price  string `json:"price"`
}

type parsedTickerUpdate struct {
	symbol string
	price  decimal.Decimal
}

// BookTickerHub 通过币安官方全市场 !miniTicker@arr（合约 1 条 + 现货 1 条，每秒 1 帧）
// 维护全市场 USDT 交易对最新价与 90 秒短周期价格轨迹。
type BookTickerHub struct {
	mu      sync.RWMutex
	futures map[string]*tickerBucket
	spot    map[string]*tickerBucket

	futConnected  atomic.Bool
	futLastMsgAt  atomic.Int64
	futFrameCount atomic.Int64
	futLastErr    string

	spotConnected  atomic.Bool
	spotLastMsgAt  atomic.Int64
	spotFrameCount atomic.Int64
	spotLastErr    string

	log    *logger.Logger
	cancel context.CancelFunc
	wg     sync.WaitGroup
}

func NewBookTickerHub(log *logger.Logger) *BookTickerHub {
	return &BookTickerHub{
		futures: make(map[string]*tickerBucket),
		spot:    make(map[string]*tickerBucket),
		log:     log,
	}
}

// Start 启动币安合约 + 现货全市场 !miniTicker@arr 实时行情流，并异步做一次初始价预热。
func (h *BookTickerHub) Start(parent context.Context, cache *SymbolCache) {
	h.Stop()
	ctx, cancel := context.WithCancel(parent)
	h.mu.Lock()
	h.cancel = cancel
	h.mu.Unlock()

	futAllowed := buildAllowedSet(cache.AllFuturesSymbols())
	spotAllowed := buildAllowedSet(cache.AllSpotSymbols())

	// 启动后异步拉取一次全市场当前价，确保极冷门小币在首笔成交到来前已有基线价
	h.wg.Add(2)
	go func() {
		defer h.wg.Done()
		h.seedPrices(ctx, "FUTURES", futuresPriceSeedURL, futAllowed)
	}()
	go func() {
		defer h.wg.Done()
		h.seedPrices(ctx, "SPOT", spotPriceSeedURL, spotAllowed)
	}()

	// 合约 1 条 + 现货 1 条全市场 !miniTicker@arr 长连接
	h.wg.Add(2)
	go func() {
		defer h.wg.Done()
		h.runStream(ctx, "FUTURES", futuresMiniTickerURL, futAllowed)
	}()
	go func() {
		defer h.wg.Done()
		h.runStream(ctx, "SPOT", spotMiniTickerURL, spotAllowed)
	}()

	h.log.Info("系统", "", "币安实时行情已启动 (!miniTicker@arr 全市场模式)：合约 1 条连接(%d 交易对)，现货 1 条连接(%d 交易对)",
		len(futAllowed), len(spotAllowed))
}

func (h *BookTickerHub) Stop() {
	h.mu.Lock()
	cancel := h.cancel
	h.cancel = nil
	h.mu.Unlock()
	if cancel != nil {
		cancel()
		h.wg.Wait()
	}
}

// Statuses 分别返回币安合约行情与现货行情的独立健康状态卡。
func (h *BookTickerHub) Statuses() []domain.SourceHealth {
	h.mu.RLock()
	futErr := h.futLastErr
	spotErr := h.spotLastErr
	h.mu.RUnlock()

	return []domain.SourceHealth{
		{
			Name:          "binance_futures_bookticker",
			Label:         "币安合约行情 (全市场)",
			Enabled:       true,
			Connected:     h.futConnected.Load(),
			LatencyMs:     0,
			LastMessageAt: h.futLastMsgAt.Load(),
			LastError:     futErr,
			MessageCount:  h.futFrameCount.Load(),
		},
		{
			Name:          "binance_spot_bookticker",
			Label:         "币安现货行情 (全市场)",
			Enabled:       true,
			Connected:     h.spotConnected.Load(),
			LatencyMs:     0,
			LastMessageAt: h.spotLastMsgAt.Load(),
			LastError:     spotErr,
			MessageCount:  h.spotFrameCount.Load(),
		},
	}
}

func buildAllowedSet(syms []string) map[string]struct{} {
	set := make(map[string]struct{}, len(syms))
	for _, s := range syms {
		set[strings.ToUpper(s)] = struct{}{}
	}
	return set
}

func (h *BookTickerHub) setStreamErr(marketType string, msg string) {
	h.mu.Lock()
	if marketType == "SPOT" {
		h.spotLastErr = msg
	} else {
		h.futLastErr = msg
	}
	h.mu.Unlock()
}

func (h *BookTickerHub) seedPrices(ctx context.Context, marketType, seedURL string, allowed map[string]struct{}) {
	reqCtx, cancel := context.WithTimeout(ctx, 8*time.Second)
	defer cancel()

	req, err := http.NewRequestWithContext(reqCtx, http.MethodGet, seedURL, nil)
	if err != nil {
		return
	}
	resp, err := (&http.Client{Timeout: 8 * time.Second}).Do(req)
	if err != nil {
		return
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return
	}
	var items []priceSeedItem
	if err := json.NewDecoder(resp.Body).Decode(&items); err != nil {
		return
	}
	updates := make([]parsedTickerUpdate, 0, len(items))
	for _, it := range items {
		sym := strings.ToUpper(it.Symbol)
		if !isSymbolAllowed(sym, allowed) {
			continue
		}
		px, err := decimal.NewFromString(it.Price)
		if err != nil || !px.IsPositive() {
			continue
		}
		updates = append(updates, parsedTickerUpdate{symbol: sym, price: px})
	}
	if len(updates) == 0 {
		return
	}
	nowMs := time.Now().UTC().UnixMilli()
	h.applyUpdates(marketType, updates, nowMs, true)
}

const minStableStreamSession = 10 * time.Second

func (h *BookTickerHub) runStream(ctx context.Context, marketType, wsURL string, allowed map[string]struct{}) {
	mktLabel := "合约"
	if marketType == "SPOT" {
		mktLabel = "现货"
	}

	backoff := time.Second
	reconnecting := false
	for {
		if ctx.Err() != nil {
			return
		}
		wasStable, err := h.dialAndRead(ctx, marketType, wsURL, allowed, reconnecting)
		if ctx.Err() != nil {
			return
		}
		reconnecting = true
		if wasStable {
			// 仅当本次连接曾稳定在线 >=10s 时重置退避为 1 秒；闪断 (<10s) 则继续指数退避防重连风暴
			backoff = time.Second
		}
		h.setStreamErr(marketType, fmt.Sprintf("%s: %v", marketType, err))
		h.log.Warn("行情", "", "币安%s全市场行情流断开 (%v)，%s 后自动重连", mktLabel, err, backoff)
		select {
		case <-ctx.Done():
			return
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

func (h *BookTickerHub) dialAndRead(ctx context.Context, marketType, wsURL string, allowed map[string]struct{}, isReconnect bool) (bool, error) {
	dialer := websocket.Dialer{HandshakeTimeout: 10 * time.Second}
	conn, _, err := dialer.DialContext(ctx, wsURL, nil)
	if err != nil {
		return false, err
	}
	defer conn.Close()

	// 币安 WS 最长 24 小时，提前在 23 小时主动轮换
	sCtx, sCancel := context.WithTimeout(ctx, 23*time.Hour)
	defer sCancel()

	mktLabel := "合约"
	if marketType == "SPOT" {
		mktLabel = "现货"
	}

	// 仅在收到首帧有效行情后才置为在线，杜绝握手假绿灯
	confirmed := false
	var confirmedAt time.Time
	markConfirmed := func() {
		if confirmed {
			return
		}
		confirmed = true
		confirmedAt = time.Now()
		if marketType == "SPOT" {
			h.spotConnected.Store(true)
		} else {
			h.futConnected.Store(true)
		}
		h.setStreamErr(marketType, "")
		if isReconnect {
			h.log.Info("行情", "", "币安%s全市场行情流已自动重连恢复", mktLabel)
		}
	}
	defer func() {
		if confirmed {
			if marketType == "SPOT" {
				h.spotConnected.Store(false)
			} else {
				h.futConnected.Store(false)
			}
		}
	}()

	go func() {
		<-sCtx.Done()
		_ = conn.Close()
	}()

	for {
		_ = conn.SetReadDeadline(time.Now().Add(miniTickerReadTimeout))
		_, data, err := conn.ReadMessage()
		if err != nil {
			return confirmed && time.Since(confirmedAt) >= minStableStreamSession, err
		}
		nowMs := time.Now().UTC().UnixMilli()
		n, err := h.applyMiniTickerFrame(marketType, data, allowed, nowMs)
		if err != nil {
			continue
		}
		markConfirmed()
		if marketType == "SPOT" {
			h.spotLastMsgAt.Store(nowMs)
			h.spotFrameCount.Add(1)
		} else {
			h.futLastMsgAt.Store(nowMs)
			h.futFrameCount.Add(1)
		}
		_ = n
	}
}

func isSymbolAllowed(sym string, allowed map[string]struct{}) bool {
	if len(allowed) > 0 {
		_, ok := allowed[sym]
		return ok
	}
	return strings.HasSuffix(sym, "USDT")
}

// applyMiniTickerFrame 在锁外完成整帧 JSON 解析与小数转换，随后仅获取 1 次写锁批量落入内存缓存。
func (h *BookTickerHub) applyMiniTickerFrame(marketType string, data []byte, allowed map[string]struct{}, nowMs int64) (int, error) {
	var items []miniTickerItem
	if err := json.Unmarshal(data, &items); err != nil {
		return 0, err
	}
	updates := make([]parsedTickerUpdate, 0, len(items))
	for _, it := range items {
		if it.Symbol == "" || it.Close == "" {
			continue
		}
		sym := strings.ToUpper(it.Symbol)
		if !isSymbolAllowed(sym, allowed) {
			continue
		}
		px, err := decimal.NewFromString(it.Close)
		if err != nil || !px.IsPositive() {
			continue
		}
		updates = append(updates, parsedTickerUpdate{symbol: sym, price: px})
	}
	if len(updates) > 0 {
		h.applyUpdates(marketType, updates, nowMs, false)
	}
	return len(updates), nil
}

func (h *BookTickerHub) applyUpdates(marketType string, updates []parsedTickerUpdate, nowMs int64, seedOnly bool) {
	cutoff := nowMs - 90_000

	h.mu.Lock()
	m := h.futures
	if marketType == "SPOT" {
		m = h.spot
	}
	for _, u := range updates {
		b, ok := m[u.symbol]
		if !ok {
			b = &tickerBucket{history: make([]priceSample, 0, 96)}
			m[u.symbol] = b
		} else if seedOnly && b.latest.UpdatedAtMs > 0 {
			// WS 实时流已经写入过更新鲜的价格，预热数据不再覆盖
			continue
		}
		b.latest = domain.BookTicker{
			Symbol:      u.symbol,
			MarketType:  marketType,
			BidPrice:    u.price,
			AskPrice:    u.price,
			UpdatedAtMs: nowMs,
		}
		if len(b.history) == 0 || nowMs-b.history[len(b.history)-1].tsMs >= 800 {
			b.history = append(b.history, priceSample{price: u.price, tsMs: nowMs})
			trimIdx := 0
			for trimIdx < len(b.history) && b.history[trimIdx].tsMs < cutoff {
				trimIdx++
			}
			if trimIdx > 0 {
				b.history = append(b.history[:0], b.history[trimIdx:]...)
			}
		}
	}
	h.mu.Unlock()
}

// GetFresh 读取内存最新行情。
// 由于 !miniTicker@arr 仅推送 1 秒内有成交变动的交易对，若该市场全市场流本身保持活跃（未超过 maxAgeMs）
// 且内存中已有有效价格，则视为价格未变动且数据新鲜；若流本身已断线或超时静音，则判定行情过期。
func (h *BookTickerHub) GetFresh(marketType, symbol string, maxAgeMs int64) (domain.BookTicker, bool) {
	h.mu.RLock()
	defer h.mu.RUnlock()
	m := h.futures
	streamLastMsgAt := h.futLastMsgAt.Load()
	streamConnected := h.futConnected.Load()
	if marketType == "SPOT" {
		m = h.spot
		streamLastMsgAt = h.spotLastMsgAt.Load()
		streamConnected = h.spotConnected.Load()
	}
	b, ok := m[strings.ToUpper(symbol)]
	if !ok || !b.latest.AskPrice.IsPositive() {
		return domain.BookTicker{}, false
	}
	if maxAgeMs <= 0 {
		return b.latest, true
	}
	nowMs := time.Now().UTC().UnixMilli()
	if nowMs-b.latest.UpdatedAtMs <= maxAgeMs {
		return b.latest, true
	}
	if streamConnected && streamLastMsgAt > 0 && nowMs-streamLastMsgAt <= maxAgeMs {
		return b.latest, true
	}
	return b.latest, false
}

// GetPriceAgo 获取 windowSec 秒前的参考价格（用于防追涨追跌计算）。
func (h *BookTickerHub) GetPriceAgo(marketType, symbol string, windowSec int) (decimal.Decimal, bool) {
	if windowSec <= 0 {
		return decimal.Zero, false
	}
	h.mu.RLock()
	defer h.mu.RUnlock()
	m := h.futures
	if marketType == "SPOT" {
		m = h.spot
	}
	b, ok := m[strings.ToUpper(symbol)]
	if !ok || len(b.history) == 0 {
		return decimal.Zero, false
	}
	targetMs := time.Now().UTC().UnixMilli() - int64(windowSec)*1000
	best := b.history[0]
	for _, s := range b.history {
		if s.tsMs <= targetMs {
			best = s
		} else {
			break
		}
	}
	return best.price, best.price.IsPositive()
}
