package market

import (
	"testing"
	"time"

	"github.com/shopspring/decimal"
	"github.com/wuxiansheng8/BNxinhao/backend/internal/logger"
)

func TestMiniTickerFrameAndFreshness(t *testing.T) {
	hub := NewBookTickerHub(logger.New(64))
	allowed := buildAllowedSet([]string{"BTCUSDT", "COOKIEUSDT"})
	nowMs := time.Now().UTC().UnixMilli()

	// 1. 解析全市场 !miniTicker@arr 帧，应过滤非白名单交易对（如 BNBBTC）
	frame := []byte(`[
		{"e":"24hrMiniTicker","E":1700000000000,"s":"BTCUSDT","c":"95000.50"},
		{"e":"24hrMiniTicker","E":1700000000000,"s":"BNBBTC","c":"0.0065"}
	]`)
	n, err := hub.applyMiniTickerFrame("FUTURES", frame, allowed, nowMs)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if n != 1 {
		t.Fatalf("expected 1 allowed update, got %d", n)
	}
	bt, ok := hub.GetFresh("FUTURES", "BTCUSDT", 5000)
	if !ok || !bt.AskPrice.Equal(decimal.RequireFromString("95000.50")) || !bt.BidPrice.Equal(bt.AskPrice) {
		t.Fatalf("unexpected BTCUSDT ticker: ok=%v bt=%+v", ok, bt)
	}
	if _, ok := hub.GetFresh("FUTURES", "BNBBTC", 5000); ok {
		t.Fatalf("BNBBTC should be filtered out")
	}

	// 2. 冷门币 15 秒前预热过价格，只要全市场流在线且 1 秒内刚收过帧，仍应判定新鲜
	hub.applyUpdates("FUTURES", []parsedTickerUpdate{
		{symbol: "COOKIEUSDT", price: decimal.RequireFromString("0.00544")},
	}, nowMs-15_000, true)

	// 流未标记在线时应判过期
	if _, ok := hub.GetFresh("FUTURES", "COOKIEUSDT", 5000); ok {
		t.Fatalf("expected stale when stream is disconnected")
	}
	// 流在线且刚收到全市场心跳帧时应判新鲜（说明该币无成交、价格未变）
	hub.futConnected.Store(true)
	hub.futLastMsgAt.Store(nowMs)
	bt2, ok := hub.GetFresh("FUTURES", "COOKIEUSDT", 5000)
	if !ok || !bt2.AskPrice.Equal(decimal.RequireFromString("0.00544")) {
		t.Fatalf("expected fresh quiet symbol on live stream: ok=%v bt=%+v", ok, bt2)
	}

	// 若全市场流自身超时静音 > 5000ms，则必须拦截过期
	hub.futLastMsgAt.Store(nowMs - 8000)
	if _, ok := hub.GetFresh("FUTURES", "COOKIEUSDT", 5000); ok {
		t.Fatalf("expected stale when whole stream is silent > maxAgeMs")
	}
}

func TestMiniTickerPriceAgo(t *testing.T) {
	hub := NewBookTickerHub(logger.New(64))
	nowMs := time.Now().UTC().UnixMilli()
	allowed := buildAllowedSet([]string{"NOTUSDT"})

	_, _ = hub.applyMiniTickerFrame("FUTURES", []byte(`[{"s":"NOTUSDT","c":"0.0100"}]`), allowed, nowMs-10_000)
	_, _ = hub.applyMiniTickerFrame("FUTURES", []byte(`[{"s":"NOTUSDT","c":"0.0110"}]`), allowed, nowMs-4_000)
	_, _ = hub.applyMiniTickerFrame("FUTURES", []byte(`[{"s":"NOTUSDT","c":"0.0120"}]`), allowed, nowMs)

	ago, ok := hub.GetPriceAgo("FUTURES", "NOTUSDT", 5)
	if !ok || !ago.Equal(decimal.RequireFromString("0.0100")) {
		t.Fatalf("expected 5s-ago price 0.0100, got ok=%v price=%s", ok, ago)
	}
}
