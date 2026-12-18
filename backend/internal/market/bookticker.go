package market

import (
	"context"
	"encoding/json"
	"fmt"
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
	maxStreamsPerConn    = 150 // 单连接 150 流（低于币安官方 200 流上限），采用 JSON SUBSCRIBE 彻底避免 414 URL 过长
	futuresBookTickerURL = "wss://fstream.binance.com/public/stream"
	spotBookTickerURL    = "wss://stream.binance.com:9443/stream"
)

type priceSample struct {
	price decimal.Decimal
	tsMs  int64
}

type tickerBucket struct {
	latest  domain.BookTicker
	history []priceSample // 保留最近 ~90 秒用于防追涨追跌窗口对比
}

type combinedStreamFrame struct {
	ID     int             `json:"id"`
	Result json.RawMessage `json:"result"`
	Error  *struct {
		Code int    `json:"code"`
		Msg  string `json:"msg"`
	} `json:"error"`
	Stream string `json:"stream"`
	Data   struct {
		Symbol   string `json:"s"`
		BidPrice string `json:"b"`
		BidQty   string `json:"B"`
		AskPrice string `json:"a"`
		AskQty   string `json:"A"`
	} `json:"data"`
}

// BookTickerHub 分片订阅所有符合 DEC-04 的单交易对 <symbol>@bookTicker，维护实时盘口与短周期价格轨迹。
type BookTickerHub struct {
	mu      sync.RWMutex
	futures map[string]*tickerBucket
	spot    map[string]*tickerBucket

	futConnected  atomic.Int32
	futTotalShard atomic.Int32
	futLastMsgAt  atomic.Int64
	futLastErr    string

	spotConnected  atomic.Int32
	spotTotalShard atomic.Int32
	spotLastMsgAt  atomic.Int64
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

// Start 根据 SymbolCache 自动按每组 <=150 个流分片启动合约(/public/stream)与现货实时行情 WS。
func (h *BookTickerHub) Start(parent context.Context, cache *SymbolCache) {
	h.Stop()
	ctx, cancel := context.WithCancel(parent)
	h.mu.Lock()
	h.cancel = cancel
	h.mu.Unlock()

	futSyms := cache.AllFuturesSymbols()
	spotSyms := cache.AllSpotSymbols()

	futChunks := chunkSymbols(futSyms, maxStreamsPerConn)
	spotChunks := chunkSymbols(spotSyms, maxStreamsPerConn)
	h.futTotalShard.Store(int32(len(futChunks)))
	h.spotTotalShard.Store(int32(len(spotChunks)))

	for idx, ch := range futChunks {
		shard := ch
		i := idx
		h.wg.Add(1)
		go func() {
			defer h.wg.Done()
			h.runShard(ctx, "FUTURES", futuresBookTickerURL, shard, i)
		}()
	}
	for idx, ch := range spotChunks {
		shard := ch
		i := idx
		h.wg.Add(1)
		go func() {
			defer h.wg.Done()
			h.runShard(ctx, "SPOT", spotBookTickerURL, shard, i)
		}()
	}
	h.log.Info("系统", "", "币安实时行情分片已启动：合约(/public/stream) %d 分片(%d 交易对)，现货 %d 分片(%d 交易对)",
		len(futChunks), len(futSyms), len(spotChunks), len(spotSyms))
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

// Statuses 分别返回币安合约行情与现货行情的独立健康状态卡（仅在全部分片确认订阅成功且收到数据时全绿）。
func (h *BookTickerHub) Statuses() []domain.SourceHealth {
	h.mu.RLock()
	futErr := h.futLastErr
	spotErr := h.spotLastErr
	h.mu.RUnlock()

	futConn := h.futConnected.Load()
	futTotal := h.futTotalShard.Load()
	spotConn := h.spotConnected.Load()
	spotTotal := h.spotTotalShard.Load()

	return []domain.SourceHealth{
		{
			Name:          "binance_futures_bookticker",
			Label:         fmt.Sprintf("币安合约行情 (%d/%d分片)", futConn, futTotal),
			Enabled:       true,
			Connected:     futTotal > 0 && futConn == futTotal,
			LatencyMs:     0,
			LastMessageAt: h.futLastMsgAt.Load(),
			LastError:     futErr,
		},
		{
			Name:          "binance_spot_bookticker",
			Label:         fmt.Sprintf("币安现货行情 (%d/%d分片)", spotConn, spotTotal),
			Enabled:       true,
			Connected:     spotTotal > 0 && spotConn == spotTotal,
			LatencyMs:     0,
			LastMessageAt: h.spotLastMsgAt.Load(),
			LastError:     spotErr,
		},
	}
}

func chunkSymbols(syms []string, size int) [][]string {
	if len(syms) == 0 {
		return nil
	}
	var chunks [][]string
	for i := 0; i < len(syms); i += size {
		end := i + size
		if end > len(syms) {
			end = len(syms)
		}
		chunks = append(chunks, syms[i:end])
	}
	return chunks
}

func (h *BookTickerHub) setShardErr(marketType string, msg string) {
	h.mu.Lock()
	if marketType == "SPOT" {
		h.spotLastErr = msg
	} else {
		h.futLastErr = msg
	}
	h.mu.Unlock()
}

func (h *BookTickerHub) runShard(ctx context.Context, marketType, endpoint string, syms []string, shardIdx int) {
	streams := make([]string, 0, len(syms))
	for _, s := range syms {
		streams = append(streams, strings.ToLower(s)+"@bookTicker")
	}

	backoff := time.Second
	reconnecting := false
	for {
		if ctx.Err() != nil {
			return
		}
		wasConfirmed, err := h.dialAndRead(ctx, marketType, endpoint, streams, shardIdx, reconnecting)
		if ctx.Err() != nil {
			return
		}
		if wasConfirmed {
			// 本次连接曾稳定在线，重置退避时间为 1 秒实现秒级重连，避免 23h 轮换或偶发 1006 闪断后卡 20 秒
			backoff = time.Second
			reconnecting = true
		}
		h.setShardErr(marketType, fmt.Sprintf("%s#%d: %v", marketType, shardIdx, err))
		mktLabel := "合约"
		if marketType == "SPOT" {
			mktLabel = "现货"
		}
		h.log.Warn("行情", "", "币安%s行情分片 #%d 连接断开 (%v)，%s 后自动重连", mktLabel, shardIdx, err, backoff)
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

func (h *BookTickerHub) dialAndRead(ctx context.Context, marketType, wsURL string, streams []string, shardIdx int, isReconnect bool) (bool, error) {
	dialer := websocket.Dialer{HandshakeTimeout: 10 * time.Second}
	conn, _, err := dialer.DialContext(ctx, wsURL, nil)
	if err != nil {
		return false, err
	}
	defer conn.Close()

	// 通过 JSON RPC 帧发送订阅列表，彻底规避 URL 长度限制 (HTTP 414)
	subReq := map[string]any{
		"method": "SUBSCRIBE",
		"params": streams,
		"id":     1,
	}
	if err := conn.WriteJSON(subReq); err != nil {
		return false, fmt.Errorf("发送行情 SUBSCRIBE 失败: %w", err)
	}

	// 币安 WS 最长 24 小时，提前在 23 小时主动轮换
	sCtx, sCancel := context.WithTimeout(ctx, 23*time.Hour)
	defer sCancel()

	// 仅在收到订阅确认 ACK 或实际 bookTicker 帧后才计入已连接分片，杜绝握手假绿灯
	confirmed := false
	markConfirmed := func() {
		if confirmed {
			return
		}
		confirmed = true
		if marketType == "SPOT" {
			h.spotConnected.Add(1)
		} else {
			h.futConnected.Add(1)
		}
		h.setShardErr(marketType, "")
		if isReconnect {
			mktLabel := "合约"
			if marketType == "SPOT" {
				mktLabel = "现货"
			}
			h.log.Info("行情", "", "币安%s行情分片 #%d 已自动重连恢复", mktLabel, shardIdx)
		}
	}
	defer func() {
		if confirmed {
			if marketType == "SPOT" {
				h.spotConnected.Add(-1)
			} else {
				h.futConnected.Add(-1)
			}
		}
	}()

	go func() {
		<-sCtx.Done()
		_ = conn.Close()
	}()

	for {
		_, data, err := conn.ReadMessage()
		if err != nil {
			return confirmed, err
		}
		nowMs := time.Now().UTC().UnixMilli()
		var f combinedStreamFrame
		if err := json.Unmarshal(data, &f); err != nil {
			continue
		}
		if f.Error != nil {
			return confirmed, fmt.Errorf("币安行情订阅被拒 code=%d msg=%s", f.Error.Code, f.Error.Msg)
		}
		if f.ID == 1 && f.Data.Symbol == "" {
			// 收到 SUBSCRIBE 成功回执 {"result":null,"id":1}
			markConfirmed()
			continue
		}
		if f.Data.Symbol == "" {
			continue
		}
		bid, err1 := decimal.NewFromString(f.Data.BidPrice)
		ask, err2 := decimal.NewFromString(f.Data.AskPrice)
		if err1 != nil || err2 != nil || !bid.IsPositive() || !ask.IsPositive() {
			continue
		}
		markConfirmed()
		bidQty, _ := decimal.NewFromString(f.Data.BidQty)
		askQty, _ := decimal.NewFromString(f.Data.AskQty)

		bt := domain.BookTicker{
			Symbol:      strings.ToUpper(f.Data.Symbol),
			MarketType:  marketType,
			BidPrice:    bid,
			BidQty:      bidQty,
			AskPrice:    ask,
			AskQty:      askQty,
			UpdatedAtMs: nowMs,
		}
		mid := bid.Add(ask).Div(decimal.NewFromInt(2))
		if marketType == "SPOT" {
			h.spotLastMsgAt.Store(nowMs)
		} else {
			h.futLastMsgAt.Store(nowMs)
		}

		h.mu.Lock()
		m := h.futures
		if marketType == "SPOT" {
			m = h.spot
		}
		b, ok := m[bt.Symbol]
		if !ok {
			b = &tickerBucket{history: make([]priceSample, 0, 128)}
			m[bt.Symbol] = b
		}
		b.latest = bt
		// 按约 200ms 间隔或首条采样写入历史轨迹，保留 90 秒用于防追涨计算
		if len(b.history) == 0 || nowMs-b.history[len(b.history)-1].tsMs >= 200 {
			b.history = append(b.history, priceSample{price: mid, tsMs: nowMs})
			cutoff := nowMs - 90_000
			trimIdx := 0
			for trimIdx < len(b.history) && b.history[trimIdx].tsMs < cutoff {
				trimIdx++
			}
			if trimIdx > 0 {
				b.history = append(b.history[:0], b.history[trimIdx:]...)
			}
		}
		h.mu.Unlock()
	}
}

// GetFresh 读取内存最新实时盘口，若超过 maxAgeMs 未更新则判定为行情过期。
func (h *BookTickerHub) GetFresh(marketType, symbol string, maxAgeMs int64) (domain.BookTicker, bool) {
	h.mu.RLock()
	defer h.mu.RUnlock()
	m := h.futures
	if marketType == "SPOT" {
		m = h.spot
	}
	b, ok := m[strings.ToUpper(symbol)]
	if !ok {
		return domain.BookTicker{}, false
	}
	if maxAgeMs > 0 && time.Now().UTC().UnixMilli()-b.latest.UpdatedAtMs > maxAgeMs {
		return b.latest, false
	}
	return b.latest, true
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
