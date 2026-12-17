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

func TestNormalize_RealHistoricalNoticesRegression(t *testing.T) {
	now := time.Now().UTC()

	// 1. Upbit EQN 纯中文上新（KRW + USDT）-> 必须命中 LISTING + IOTX + [KRW, USDT]
	ev1 := Normalize(domain.RawMessage{
		Source:      "eqn_rest",
		Title:       "IOTX KRW、USDT 市场新增数字资产",
		Body:        "Upbit",
		CoinsHint:   []string{"IOTX"},
		EventStatus: "FIRST_SEEN",
		PublishedAt: now,
		ReceivedAt:  now,
	})
	if len(ev1) != 1 || ev1[0].Venue != "UPBIT" || ev1[0].EventType != domain.EventListing ||
		ev1[0].Asset != "IOTX" || len(ev1[0].QuoteMarkets) != 2 || ev1[0].QuoteMarkets[0] != "KRW" || ev1[0].QuoteMarkets[1] != "USDT" {
		t.Fatalf("Upbit 中文 KRW+USDT 上新解析错误: %+v", ev1)
	}

	// 2. Upbit EQN 中文混合多币种（既有裸币种 BNB 又有括号 BANK/ZEST）
	ev2 := Normalize(domain.RawMessage{
		Source:      "eqn_rest",
		Title:       "BNB、Lorenzo Protocol(BANK)、Zest Protocol(ZEST) 新增交易支持公告",
		Body:        "Upbit",
		CoinsHint:   []string{"BANK", "ZEST"},
		EventStatus: "FIRST_SEEN",
		PublishedAt: now,
		ReceivedAt:  now,
	})
	if len(ev2) != 3 || ev2[0].EventType != domain.EventListing {
		t.Fatalf("Upbit 中文多币种上新应拆出 3 个币种 (BANK/ZEST/BNB)，实际: %+v", ev2)
	}

	// 3. Upbit 中文仅 BTC+USDT（无 KRW）
	ev3 := Normalize(domain.RawMessage{
		Source:      "eqn_rest",
		Title:       "VERONA、JOE 新币上线交易公告（BTC、USDT 市场）",
		Body:        "Upbit",
		CoinsHint:   []string{"JOE", "VERONA"},
		EventStatus: "FIRST_SEEN",
		PublishedAt: now,
		ReceivedAt:  now,
	})
	if len(ev3) != 2 || ev3[0].EventType != domain.EventListing || len(ev3[0].QuoteMarkets) != 2 ||
		ev3[0].QuoteMarkets[0] != "BTC" || ev3[0].QuoteMarkets[1] != "USDT" {
		t.Fatalf("Upbit 中文 BTC+USDT 上新解析错误: %+v", ev3)
	}

	// 4. Bithumb EQN 中文韩元市场上新（含 EQN coins 漏提的 MEME）
	ev4 := Normalize(domain.RawMessage{
		Source:      "eqn_rest",
		Title:       "[新增市场] 新增 MEME、QNT 韩元市场",
		Body:        "Bithumb",
		CoinsHint:   []string{"QNT"},
		EventStatus: "FIRST_SEEN",
		PublishedAt: now,
		ReceivedAt:  now,
	})
	if len(ev4) != 2 || ev4[0].Venue != "BITHUMB" || ev4[0].EventType != domain.EventListing ||
		len(ev4[0].QuoteMarkets) != 1 || ev4[0].QuoteMarkets[0] != "KRW" {
		t.Fatalf("Bithumb 中文韩元上新解析错误: %+v", ev4)
	}

	// 5. 币安仅杠杆/借币下架 -> 必须过滤（选 B）
	for _, marginTitle := range []string{
		"Binance Margin Will Delist PNUT on 2026-12-16",
		"Binance Margin And Loans Will Delist ADX, DCR, MBL and SC on 2026-12-18",
	} {
		evM := Normalize(domain.RawMessage{
			Source:      "eqn_rest",
			VenueHint:   "BINANCE",
			Title:       marginTitle,
			CoinsHint:   []string{"PNUT"},
			EventStatus: "FIRST_SEEN",
			PublishedAt: now,
			ReceivedAt:  now,
		})
		if len(evM) > 0 && evM[0].EventType == domain.EventDelisting {
			t.Fatalf("币安杠杆/借币下架不应触发 DELISTING: %s -> %+v", marginTitle, evM)
		}
	}

	// 6. 币安真正全面下架 -> 必须识别为 DELISTING + PNUT
	evRealDelist := Normalize(domain.RawMessage{
		Source:      "eqn_rest",
		VenueHint:   "BINANCE",
		Title:       "Binance Will Delist PNUT on 2026-12-16",
		CoinsHint:   []string{"PNUT"},
		EventStatus: "FIRST_SEEN",
		PublishedAt: now,
		ReceivedAt:  now,
	})
	if len(evRealDelist) != 1 || evRealDelist[0].EventType != domain.EventDelisting || evRealDelist[0].Asset != "PNUT" {
		t.Fatalf("币安全面下架 PNUT 识别错误: %+v", evRealDelist)
	}

	// 7. 币安官方 WS 批量合约下架（标题无币种、正文列明 XXXUSDT 永续合约）
	evMultiFut := Normalize(domain.RawMessage{
		Source:      "binance_ws",
		VenueHint:   "BINANCE",
		Title:       "Binance Futures Will Delist Multiple USDⓈ-M Perpetual Contracts",
		Body:        "Binance Futures will close all positions and conduct an automatic settlement on the ALPACAUSDT and PLAYUSDT USDⓈ-M Perpetual Contracts.",
		EventStatus: "CREATED",
		PublishedAt: now,
		ReceivedAt:  now,
	})
	if len(evMultiFut) != 2 || evMultiFut[0].EventType != domain.EventDelisting || evMultiFut[0].MarketScope != "FUTURES" ||
		evMultiFut[0].Asset != "ALPACA" || evMultiFut[1].Asset != "PLAY" {
		t.Fatalf("币安批量合约下架正文提取错误: %+v", evMultiFut)
	}

	// 8. 韩所英文下架表达（trading support to end / termination of trading support）
	evKrDel1 := Normalize(domain.RawMessage{
		Source:      "eqn_rest",
		Title:       "WAVES, MAPO trading support to end",
		Body:        "Bithumb WAVES、MAPO 终止交易支持",
		CoinsHint:   []string{"MAPO", "WAVES"},
		EventStatus: "FIRST_SEEN",
		PublishedAt: now,
		ReceivedAt:  now,
	})
	if len(evKrDel1) != 2 || evKrDel1[0].EventType != domain.EventDelisting {
		t.Fatalf("Bithumb 英文下架解析错误: %+v", evKrDel1)
	}

	evKrDel2 := Normalize(domain.RawMessage{
		Source:      "eqn_rest",
		Title:       "Notice of termination of trading support for WAVES (1/11 15:00)",
		Body:        "Upbit",
		CoinsHint:   []string{"WAVES"},
		EventStatus: "FIRST_SEEN",
		PublishedAt: now,
		ReceivedAt:  now,
	})
	if len(evKrDel2) != 1 || evKrDel2[0].EventType != domain.EventDelisting || evKrDel2[0].Asset != "WAVES" {
		t.Fatalf("Upbit 英文下架解析错误: %+v", evKrDel2)
	}

	// 9. TradFi 股票永续合约必须拦截，不触发 LISTING
	evTradFi := Normalize(domain.RawMessage{
		Source:      "binance_ws",
		VenueHint:   "BINANCE",
		Title:       "Binance Futures Will Launch Multiple TradFi USDⓈ-Margined Perpetual Contracts (2026-12-17)",
		EventStatus: "CREATED",
		PublishedAt: now,
		ReceivedAt:  now,
	})
	if len(evTradFi) > 0 && evTradFi[0].EventType == domain.EventListing {
		t.Fatalf("TradFi 传统金融合约不应触发加密 LISTING: %+v", evTradFi)
	}

	// 10. EQN #22745 真实案例：多币种不同市场分组配对（BNB=KRW/BTC/USDT, BANK/ZEST=BTC/USDT，绝不被 KRW 100 million 污染）
	ev22745 := Normalize(domain.RawMessage{
		Source: "eqn_rest",
		Title:  "BNB、Lorenzo Protocol(BANK)、Zest Protocol(ZEST) 新增交易支持公告",
		Body: "UPBIT LISTING\n" +
			"12-15 13:00 (KST) BNB listed on KRW, BTC, USDT markets; BANK, ZEST listed on BTC, USDT markets at 12-15 13:30 (KST); all three based on the BNB Smart Chain network.\n" +
			"BNB deposits and withdrawals open within 1 hour 30 minutes after the announcement is published.\n" +
			"The single withdrawal limit is set to the equivalent of KRW 100 million from the next business day.",
		CoinsHint:   []string{"BANK", "ZEST"},
		EventStatus: "FIRST_SEEN",
		PublishedAt: now,
		ReceivedAt:  now,
	})
	if len(ev22745) != 3 {
		t.Fatalf("EQN #22745 期望拆出 3 个币种，实际: %+v", ev22745)
	}
	gotMkts := map[string][]string{}
	for _, ev := range ev22745 {
		gotMkts[ev.Asset] = ev.QuoteMarkets
	}
	if len(gotMkts["BNB"]) != 3 || gotMkts["BNB"][0] != "BTC" || gotMkts["BNB"][1] != "KRW" || gotMkts["BNB"][2] != "USDT" {
		t.Fatalf("BNB 期望 [BTC KRW USDT]，实际: %v", gotMkts["BNB"])
	}
	for _, nonKRW := range []string{"BANK", "ZEST"} {
		if len(gotMkts[nonKRW]) != 2 || gotMkts[nonKRW][0] != "BTC" || gotMkts[nonKRW][1] != "USDT" {
			t.Fatalf("%s 期望 [BTC USDT]（绝不能混入 KRW），实际: %v", nonKRW, gotMkts[nonKRW])
		}
	}

	// 11. 标题优先原则：标题写明 BTC/USDT 时，正文含 "KRW 100 million" 提现限额绝不可污染市场
	evTitleFirst := Normalize(domain.RawMessage{
		Source:      "eqn_rest",
		Title:       "VERONA、JOE 新币上线交易公告（BTC、USDT 市场）",
		Body:        "Upbit\nThe single withdrawal limit is set to the equivalent of KRW 100 million.",
		CoinsHint:   []string{"JOE", "VERONA"},
		EventStatus: "FIRST_SEEN",
		PublishedAt: now,
		ReceivedAt:  now,
	})
	if len(evTitleFirst) != 2 {
		t.Fatalf("期望 2 个币种，实际: %+v", evTitleFirst)
	}
	for _, ev := range evTitleFirst {
		if len(ev.QuoteMarkets) != 2 || ev.QuoteMarkets[0] != "BTC" || ev.QuoteMarkets[1] != "USDT" {
			t.Fatalf("标题优先原则失效，正文 KRW 100 million 污染了 %s 的市场: %v", ev.Asset, ev.QuoteMarkets)
		}
	}

	// 12. 批量合约下架正文只提取下架子句中的 XXXUSDT，不误抓“保留/不受影响”子句里的 SOLUSDT
	evBodyFilter := Normalize(domain.RawMessage{
		Source:      "binance_ws",
		VenueHint:   "BINANCE",
		Title:       "Binance Futures Will Delist Multiple USDⓈ-M Perpetual Contracts",
		Body:        "PNUTUSDT will be delisted on 2026-12-16. SOLUSDT will remain available for trading.",
		EventStatus: "CREATED",
		PublishedAt: now,
		ReceivedAt:  now,
	})
	if len(evBodyFilter) != 1 || evBodyFilter[0].Asset != "PNUT" {
		t.Fatalf("批量下架正文应只提取 PNUT（绝不能含 SOL），实际: %+v", evBodyFilter)
	}

	// 13. 中文杠杆/借币下架必须拦截，不误触发策略 2
	for _, zhMargin := range []string{
		"币安杠杆即将下架 PNUT",
		"币安杠杆及借币将下架 ADX, DCR",
	} {
		evZhM := Normalize(domain.RawMessage{
			Source:      "eqn_rest",
			VenueHint:   "BINANCE",
			Title:       zhMargin,
			CoinsHint:   []string{"PNUT"},
			EventStatus: "FIRST_SEEN",
			PublishedAt: now,
			ReceivedAt:  now,
		})
		if len(evZhM) > 0 && evZhM[0].EventType == domain.EventDelisting {
			t.Fatalf("中文杠杆/借币下架不应触发 DELISTING: %s -> %+v", zhMargin, evZhM)
		}
	}

	// 14. 2026-12-17 Upbit 官方正文 HTML <table> 真实案例 (id=6908: NOT=KRW/USDT, AEON/COOKIE=BTC/USDT)
	evUpbitTable := Normalize(domain.RawMessage{
		Source: "eqn_rest",
		Title:  "NOT、AEON、COOKIE 新增交易支持公告",
		Body: `UPBIT LISTING
<table>
<thead>
  <tr><th>디지털 자산</th><th>마켓</th><th>네트워크</th></tr>
</thead>
<tbody>
  <tr>
    <td>낫코인(NOT)</td>
    <td>KRW, USDT</td>
    <td>The Open Network</td>
  </tr>
  <tr>
    <td>이온(AEON)</td>
    <td>BTC, USDT</td>
    <td>BNB Smart Chain</td>
  </tr>
  <tr>
    <td>쿠키다오(COOKIE)</td>
    <td>BTC, USDT</td>
    <td>BNB Smart Chain</td>
  </tr>
</tbody>
</table>
<table>
<thead>
  <tr><th>디지털 자산</th><th>전일 종가</th><th>최근 시세</th></tr>
</thead>
<tbody>
  <tr><td>COOKIE</td><td>7.5 KRW</td><td>7.8 KRW</td></tr>
</tbody>
</table>
The per-withdrawal limit is set to the equivalent of KRW 100 million.`,
		CoinsHint:   []string{"AEON", "COOKIE"},
		EventStatus: "FIRST_SEEN",
		PublishedAt: now,
		ReceivedAt:  now,
	})
	if len(evUpbitTable) != 3 {
		t.Fatalf("Upbit HTML 表格期望拆出 3 个币种，实际: %+v", evUpbitTable)
	}
	tblMkts := map[string][]string{}
	for _, ev := range evUpbitTable {
		if !ev.MarketComplete {
			t.Fatalf("Upbit HTML 表格拆出的 %s 应为 MarketComplete=true", ev.Asset)
		}
		tblMkts[ev.Asset] = ev.QuoteMarkets
	}
	if len(tblMkts["NOT"]) != 2 || tblMkts["NOT"][0] != "KRW" || tblMkts["NOT"][1] != "USDT" {
		t.Fatalf("NOT 期望 [KRW USDT]，实际: %v", tblMkts["NOT"])
	}
	for _, nonKRW := range []string{"AEON", "COOKIE"} {
		if len(tblMkts[nonKRW]) != 2 || tblMkts[nonKRW][0] != "BTC" || tblMkts[nonKRW][1] != "USDT" {
			t.Fatalf("%s 期望 [BTC USDT]，实际: %v", nonKRW, tblMkts[nonKRW])
		}
	}
}
