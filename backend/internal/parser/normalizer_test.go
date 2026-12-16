package parser

import (
	"testing"
	"time"

	"github.com/wuxiansheng8/BNxinhao/backend/internal/domain"
)

func TestNormalize_UpbitMultiCoinIndependentMarkets(t *testing.T) {
	raw := domain.RawMessage{
		Source:      "upbit_ws",
		VenueHint:   "UPBIT",
		EventStatus: "CREATED",
		Title:       "[거래] 신규 디지털 자산 거래지원 안내 (AAA, BBB)",
		Body:        "지원 마켓: AAA (KRW), BBB (KRW, USDT, BTC)",
		PublishedAt: time.Now().UTC(),
		ReceivedAt:  time.Now(),
	}
	evs := Normalize(raw)
	if len(evs) != 2 {
		t.Fatalf("期望拆分 2 个独立事件，实际得到 %d", len(evs))
	}
	if evs[0].Asset != "AAA" || len(evs[0].QuoteMarkets) != 1 || evs[0].QuoteMarkets[0] != "KRW" {
		t.Fatalf("AAA 市场解析错误: %+v", evs[0].QuoteMarkets)
	}
	if evs[1].Asset != "BBB" || len(evs[1].QuoteMarkets) != 3 {
		t.Fatalf("BBB 市场解析错误: %+v", evs[1].QuoteMarkets)
	}
}

func TestNormalize_BinanceDelistVsRemovePair(t *testing.T) {
	pairRaw := domain.RawMessage{
		Source:      "binance_ws",
		VenueHint:   "BINANCE",
		EventStatus: "CREATED",
		Title:       "Binance Will Remove Selected Spot Trading Pairs - ABC/BTC",
		ReceivedAt:  time.Now(),
	}
	evs := Normalize(pairRaw)
	if len(evs) == 0 || evs[0].EventType != domain.EventDelistPair {
		t.Fatalf("仅移除交易对应识别为 DELIST_PAIR，实际: %+v", evs)
	}

	delistRaw := domain.RawMessage{
		Source:      "binance_ws",
		VenueHint:   "BINANCE",
		EventStatus: "CREATED",
		Title:       "Binance Futures Will Delist XYZUSDT Perpetual Contract",
		ReceivedAt:  time.Now(),
	}
	evs2 := Normalize(delistRaw)
	if len(evs2) == 0 || evs2[0].EventType != domain.EventDelisting || evs2[0].MarketScope != "FUTURES" {
		t.Fatalf("合约下架识别错误: %+v", evs2)
	}
}

func TestNormalize_RejectPromoAirdropAndNumbers(t *testing.T) {
	// Bithumb 官方真实案例：上币纪念空投活动绝不可误判为 LISTING
	promoRaw := domain.RawMessage{
		Source:      "bithumb_rest",
		VenueHint:   "BITHUMB",
		EventStatus: "FIRST_SEEN",
		Title:       "마이쉘(SHELL) 원화 마켓 추가 기념 에어드랍 이벤트",
		Body:        "CATEGORIES:이벤트,안내",
		ReceivedAt:  time.Now(),
	}
	evs := Normalize(promoRaw)
	if len(evs) > 0 && evs[0].EventType == domain.EventListing {
		t.Fatalf("空投活动公告绝不应被识别为上新 LISTING: %+v", evs)
	}

	// 英文标题带 Seed Tag 与日期年份 UTC，不应把 2026 / UTC / SEED 当成币种拆出来
	enRaw := domain.RawMessage{
		Source:      "binance_ws",
		VenueHint:   "BINANCE",
		EventStatus: "CREATED",
		Title:       "Binance Will List Magic Eden (ME) with Seed Tag Applied on 2026-12-16 10:00 UTC",
		ReceivedAt:  time.Now(),
	}
	evsEn := Normalize(enRaw)
	if len(evsEn) != 1 || evsEn[0].Asset != "ME" {
		t.Fatalf("期望仅提取单一币种 ME，实际得到: %+v", evsEn)
	}

	// 无括号英文下架标题带日期：只提取真实代币，不提取 2026 / 12 / UTC
	delistDateRaw := domain.RawMessage{
		Source:      "binance_ws",
		VenueHint:   "BINANCE",
		EventStatus: "CREATED",
		Title:       "Binance Will Delist GFT, IRIS, KEY on 2026-12-18 03:00 UTC",
		ReceivedAt:  time.Now(),
	}
	evsDel := Normalize(delistDateRaw)
	if len(evsDel) != 3 || evsDel[0].Asset != "GFT" || evsDel[1].Asset != "IRIS" || evsDel[2].Asset != "KEY" {
		t.Fatalf("多币种无括号带日期下架提取错误: %+v", evsDel)
	}
}
