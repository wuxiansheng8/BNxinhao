package parser

import (
	"testing"
	"time"

	"github.com/wuxiansheng8/BNxinhao/backend/internal/domain"
)

func TestNormalize_BinanceDelistingsAndFilters(t *testing.T) {
	now := time.Now().UTC()

	// 1. 币安单币全面下架 -> DELISTING + ASSET_WIDE + PNUT
	ev1 := Normalize(domain.RawMessage{
		Source:      "binance_ws",
		VenueHint:   "BINANCE",
		EventStatus: "CREATED",
		Title:       "Binance Will Delist PNUT on 2026-12-16",
		PublishedAt: now,
		ReceivedAt:  now,
	})
	if len(ev1) != 1 || ev1[0].EventType != domain.EventDelisting || ev1[0].MarketScope != "ASSET_WIDE" || ev1[0].Asset != "PNUT" {
		t.Fatalf("币安单币下架解析错误: %+v", ev1)
	}

	// 2. 币安多币全面下架 -> 拆出 4 个独立事件 GLMR / GNS / HEI / MOVR
	ev2 := Normalize(domain.RawMessage{
		Source:      "binance_ws",
		VenueHint:   "BINANCE",
		EventStatus: "CREATED",
		Title:       "Binance Will Delist GLMR, GNS, HEI, MOVR on 2026-12-22",
		PublishedAt: now,
		ReceivedAt:  now,
	})
	if len(ev2) != 4 || ev2[0].Asset != "GLMR" || ev2[1].Asset != "GNS" || ev2[2].Asset != "HEI" || ev2[3].Asset != "MOVR" {
		t.Fatalf("币安多币下架解析错误: %+v", ev2)
	}

	// 3. 币安标题指名合约下架 -> DELISTING + FUTURES + PTB / MITO
	ev3 := Normalize(domain.RawMessage{
		Source:      "binance_ws",
		VenueHint:   "BINANCE",
		EventStatus: "CREATED",
		Title:       "Binance Futures Will Delist PTBUSDT and MITOUSDT USDⓈ-M Perpetual Contracts (2026-10-23)",
		PublishedAt: now,
		ReceivedAt:  now,
	})
	if len(ev3) != 2 || ev3[0].EventType != domain.EventDelisting || ev3[0].MarketScope != "FUTURES" ||
		ev3[0].Asset != "PTB" || ev3[1].Asset != "MITO" {
		t.Fatalf("币安合约指名下架解析错误: %+v", ev3)
	}

	// 4. 币安批量合约下架（标题无币名，正文含保留币种过滤）
	ev4 := Normalize(domain.RawMessage{
		Source:      "binance_ws",
		VenueHint:   "BINANCE",
		EventStatus: "CREATED",
		Title:       "Binance Futures Will Delist Multiple USDⓈ-M Perpetual Contracts",
		Body:        "Binance Futures will close all positions and conduct an automatic settlement on the ALPACAUSDT and PLAYUSDT USDⓈ-M Perpetual Contracts. SOLUSDT will remain available for trading.",
		PublishedAt: now,
		ReceivedAt:  now,
	})
	if len(ev4) != 2 || ev4[0].EventType != domain.EventDelisting || ev4[0].MarketScope != "FUTURES" ||
		ev4[0].Asset != "ALPACA" || ev4[1].Asset != "PLAY" {
		t.Fatalf("币安批量合约下架正文提取错误: %+v", ev4)
	}

	// 5. 必须拦截的币安干扰下架/移除（杠杆、借币、延期、仅删个别交易对、Alpha 移除）
	blocked := []string{
		"Binance Margin Will Delist PNUT on 2026-12-16",
		"Binance Margin And Loans Will Delist ADX, DCR, MBL and SC on 2026-12-18",
		"Binance Margin and Loans Delisting of GLMR and PORTO Postponed to 2026-12-14",
		"Binance Margin And Loans Token Delist on 2026-10-02",
		"Notice of Removal of Spot Trading Pairs - 2026-12-18",
		"Notice of Removal of Margin Trading Pairs - 2026-10-30",
		"Binance Alpha Will Remove PUNDIAI, XCX, OBT (2026-12-18)",
	}
	for _, title := range blocked {
		evs := Normalize(domain.RawMessage{
			Source:      "binance_ws",
			VenueHint:   "BINANCE",
			EventStatus: "CREATED",
			Title:       title,
			PublishedAt: now,
			ReceivedAt:  now,
		})
		if len(evs) > 0 && evs[0].EventType == domain.EventDelisting {
			t.Fatalf("干扰下架不应触发 DELISTING: %s -> %+v", title, evs)
		}
	}

	// 6. TradFi 与 Stock Options 股票期权必须拦截，不触发 LISTING
	for _, rejectTitle := range []string{
		"Binance Futures Will Launch Multiple TradFi USDⓈ-Margined Perpetual Contracts (2026-12-17)",
		"Binance Will Launch Stock Options on Anthropic (ANT)",
	} {
		evR := Normalize(domain.RawMessage{
			Source:      "binance_ws",
			VenueHint:   "BINANCE",
			EventStatus: "CREATED",
			Title:       rejectTitle,
			PublishedAt: now,
			ReceivedAt:  now,
		})
		if len(evR) > 0 && evR[0].EventType == domain.EventListing {
			t.Fatalf("TradFi/股票期权不应触发加密 LISTING: %s -> %+v", rejectTitle, evR)
		}
	}

	// 7. 币安 USDⓈ-Margined 合约上新绝不能被子串 margin 误杀
	evFut1 := Normalize(domain.RawMessage{
		Source:      "binance_ws",
		VenueHint:   "BINANCE",
		EventStatus: "CREATED",
		Title:       "Binance Futures Will Launch USDⓈ-Margined PREDICTUSDT Perpetual Contract Pre-Market Trading (2026-10-25)",
		PublishedAt: now,
		ReceivedAt:  now,
	})
	if len(evFut1) != 1 || evFut1[0].EventType != domain.EventListing || evFut1[0].MarketScope != "FUTURES" || evFut1[0].Asset != "PREDICT" {
		t.Fatalf("币安 USDⓈ-Margined 单币合约上新解析错误: %+v", evFut1)
	}
	evFut2 := Normalize(domain.RawMessage{
		Source:      "binance_ws",
		VenueHint:   "BINANCE",
		EventStatus: "CREATED",
		Title:       "Binance Futures Will Launch USDⓈ-Margined HYPEUSDC and TRXUSDC Perpetual Contracts (2026-11-16)",
		PublishedAt: now,
		ReceivedAt:  now,
	})
	if len(evFut2) != 2 || evFut2[0].EventType != domain.EventListing || evFut2[0].Asset != "HYPE" || evFut2[1].Asset != "TRX" {
		t.Fatalf("币安 USDⓈ-Margined 多币合约上新解析错误: %+v", evFut2)
	}
}

func TestNormalize_UpbitListingsAndDelistings(t *testing.T) {
	now := time.Now().UTC()

	// 1. Upbit 单币上新（KRW + USDT / KRW / KRW+BTC+USDT / BTC+USDT）
	singleCases := []struct {
		title   string
		asset   string
		markets []string
	}{
		{"아이오텍스(IOTX) KRW, USDT 마켓 디지털 자산 추가", "IOTX", []string{"KRW", "USDT"}},
		{"스타크넷(STRK) KRW 마켓 디지털 자산 추가", "STRK", []string{"KRW"}},
		{"하이퍼리퀴드(HYPE) 신규 거래지원 안내 (KRW, BTC, USDT 마켓)", "HYPE", []string{"BTC", "KRW", "USDT"}},
		{"사피엔(SAPIEN) 신규 거래지원 안내 (BTC, USDT 마켓) (거래지원 개시 시점 변경 안내)", "SAPIEN", []string{"BTC", "USDT"}},
	}
	for _, tc := range singleCases {
		evs := Normalize(domain.RawMessage{
			Source:      "upbit_rest",
			VenueHint:   "UPBIT",
			EventStatus: "CREATED",
			Title:       tc.title,
			PublishedAt: now,
			ReceivedAt:  now,
		})
		if len(evs) != 1 || evs[0].EventType != domain.EventListing || evs[0].Asset != tc.asset || !equalStrings(evs[0].QuoteMarkets, tc.markets) {
			t.Fatalf("Upbit 单币上新解析错误 %q -> %+v", tc.title, evs)
		}
	}

	// 2. Upbit 多币上新（标题带统一市场：覆盖韩文括号、裸大写紧贴市场括号、韩英混排、英文标题）
	evMultiTitle := Normalize(domain.RawMessage{
		Source:      "upbit_rest",
		VenueHint:   "UPBIT",
		EventStatus: "CREATED",
		Title:       "스타크넷(STRK), 아이겐클라우드(EIGEN), 탈루스(US), 리퀘스트(REQ) 신규 거래지원 안내 (BTC, USDT 마켓)",
		PublishedAt: now,
		ReceivedAt:  now,
	})
	if len(evMultiTitle) != 4 {
		t.Fatalf("Upbit 多币上新期望 4 币种，实际: %+v", evMultiTitle)
	}
	for _, ev := range evMultiTitle {
		if ev.EventType != domain.EventListing || !equalStrings(ev.QuoteMarkets, []string{"BTC", "USDT"}) {
			t.Fatalf("Upbit 多币标题市场解析错误: %+v", ev)
		}
	}

	// 2.1 回归防护：多币共享末尾括号市场（如 "AAA, BBB (BTC, USDT 마켓)" / 混排 / 英文标题）绝不能被 reMultiLineKo 截胡漏掉前面的币种，
	// 同时 "STEPN(GMT)" / "IO.NET(IO)" 绝不能把项目名当成额外币种
	sharedMarketMultiCases := []struct {
		title   string
		assets  []string
		markets []string
	}{
		{"마그마파이낸스(MAGMA), 프랙스(FRAX) 신규 거래지원 안내 (BTC, USDT 마켓)", []string{"MAGMA", "FRAX"}, []string{"BTC", "USDT"}},
		{"마그마파이낸스(MAGMA), 프랙스(FRAX) (BTC, USDT 마켓) 신규 거래지원 안내", []string{"MAGMA", "FRAX"}, []string{"BTC", "USDT"}},
		{"마그마파이낸스(MAGMA), FRAX (BTC, USDT 마켓) 신규 거래지원 안내", []string{"MAGMA", "FRAX"}, []string{"BTC", "USDT"}},
		{"AAA, BBB (BTC, USDT 마켓) 신규 거래지원 안내", []string{"AAA", "BBB"}, []string{"BTC", "USDT"}},
		{"AAA, BBB 신규 거래지원 안내 (KRW, USDT 마켓)", []string{"AAA", "BBB"}, []string{"KRW", "USDT"}},
		{"Market Support for MAGMA, FRAX (BTC, USDT Market)", []string{"MAGMA", "FRAX"}, []string{"BTC", "USDT"}},
		{"STEPN(GMT), IO.NET(IO) 신규 거래지원 안내 (BTC, USDT 마켓)", []string{"GMT", "IO"}, []string{"BTC", "USDT"}},
	}
	for _, tc := range sharedMarketMultiCases {
		evs := Normalize(domain.RawMessage{
			Source:      "upbit_rest",
			VenueHint:   "UPBIT",
			EventStatus: "CREATED",
			Title:       tc.title,
			PublishedAt: now,
			ReceivedAt:  now,
		})
		if len(evs) != len(tc.assets) {
			t.Fatalf("多币共享市场 %q 期望 %v，实际: %+v", tc.title, tc.assets, evs)
		}
		for i, wantAsset := range tc.assets {
			if evs[i].EventType != domain.EventListing || evs[i].Asset != wantAsset || !equalStrings(evs[i].QuoteMarkets, tc.markets) {
				t.Fatalf("多币共享市场 %q 第 %d 项期望 %s %v，实际: %+v", tc.title, i, wantAsset, tc.markets, evs[i])
			}
		}
	}

	// 2.2 真正的多币种逐币独立标注市场格式（每个币种各自携带市场括号）仍须精准独立拆分
	evPerCoinText := Normalize(domain.RawMessage{
		Source:      "upbit_rest",
		VenueHint:   "UPBIT",
		EventStatus: "CREATED",
		Title:       "[거래] 신규 디지털 자산 거래지원 안내 (AAA, BBB)",
		Body:        "지원 마켓: AAA (KRW), BBB (KRW, USDT, BTC)",
		PublishedAt: now,
		ReceivedAt:  now,
	})
	if len(evPerCoinText) != 2 ||
		evPerCoinText[0].Asset != "AAA" || !equalStrings(evPerCoinText[0].QuoteMarkets, []string{"KRW"}) ||
		evPerCoinText[1].Asset != "BBB" || !equalStrings(evPerCoinText[1].QuoteMarkets, []string{"BTC", "KRW", "USDT"}) {
		t.Fatalf("逐币独立标注市场拆分错误: %+v", evPerCoinText)
	}
	evPerCoinTitle := Normalize(domain.RawMessage{
		Source:      "upbit_rest",
		VenueHint:   "UPBIT",
		EventStatus: "CREATED",
		Title:       "오로치네트워크(ON) (KRW, USDT 마켓), 이온(AEON) (BTC, USDT 마켓) 신규 거래지원 안내",
		PublishedAt: now,
		ReceivedAt:  now,
	})
	if len(evPerCoinTitle) != 2 ||
		evPerCoinTitle[0].Asset != "ON" || !equalStrings(evPerCoinTitle[0].QuoteMarkets, []string{"KRW", "USDT"}) ||
		evPerCoinTitle[1].Asset != "AEON" || !equalStrings(evPerCoinTitle[1].QuoteMarkets, []string{"BTC", "USDT"}) {
		t.Fatalf("标题内逐币独立市场拆分错误: %+v", evPerCoinTitle)
	}
	evPerCoinBareTitle := Normalize(domain.RawMessage{
		Source:      "upbit_rest",
		VenueHint:   "UPBIT",
		EventStatus: "CREATED",
		Title:       "AAA (KRW, USDT 마켓), BBB (BTC, USDT 마켓) 신규 거래지원 안내",
		PublishedAt: now,
		ReceivedAt:  now,
	})
	if len(evPerCoinBareTitle) != 2 ||
		evPerCoinBareTitle[0].Asset != "AAA" || !equalStrings(evPerCoinBareTitle[0].QuoteMarkets, []string{"KRW", "USDT"}) ||
		evPerCoinBareTitle[1].Asset != "BBB" || !equalStrings(evPerCoinBareTitle[1].QuoteMarkets, []string{"BTC", "USDT"}) {
		t.Fatalf("裸大写标题内逐币独立市场拆分错误: %+v", evPerCoinBareTitle)
	}

	// 3. Upbit 多币上新（标题无市场 + 官方正文 HTML <table> 表格，附带参考价表干扰项与 (ON) 特殊币种名）
	evTable := Normalize(domain.RawMessage{
		Source:      "upbit_rest",
		VenueHint:   "UPBIT",
		EventStatus: "CREATED",
		Title:       "낫코인(NOT), 이온(AEON), 쿠키다오(COOKIE), 오로치네트워크(ON) 신규 거래지원 안내",
		Body: `<table>
<thead><tr><th>디지털 자산</th><th>마켓</th><th>네트워크</th></tr></thead>
<tbody>
  <tr><td>낫코인(NOT)</td><td>KRW, USDT</td><td>The Open Network</td></tr>
  <tr><td>이온(AEON)</td><td>BTC, USDT</td><td>BNB Smart Chain</td></tr>
  <tr><td>쿠키다오(COOKIE)</td><td>BTC, USDT</td><td>BNB Smart Chain</td></tr>
  <tr><td>오로치네트워크(ON)</td><td>KRW, BTC, USDT</td><td>Ethereum</td></tr>
</tbody>
</table>
<table>
<thead><tr><th>디지털 자산</th><th>전일 종가</th><th>최근 시세</th></tr></thead>
<tbody><tr><td>COOKIE</td><td>7.5 KRW</td><td>7.8 KRW</td></tr></tbody>
</table>`,
		PublishedAt: now,
		ReceivedAt:  now,
	})
	if len(evTable) != 4 {
		t.Fatalf("Upbit HTML 表格期望 4 币种(含 ON)，实际: %+v", evTable)
	}
	gotMkts := map[string][]string{}
	for _, ev := range evTable {
		if !ev.MarketComplete || ev.EventType != domain.EventListing {
			t.Fatalf("Upbit HTML 表格事件异常: %+v", ev)
		}
		gotMkts[ev.Asset] = ev.QuoteMarkets
	}
	if !equalStrings(gotMkts["NOT"], []string{"KRW", "USDT"}) ||
		!equalStrings(gotMkts["AEON"], []string{"BTC", "USDT"}) ||
		!equalStrings(gotMkts["COOKIE"], []string{"BTC", "USDT"}) ||
		!equalStrings(gotMkts["ON"], []string{"BTC", "KRW", "USDT"}) {
		t.Fatalf("Upbit HTML 表格市场分配错误: %+v", gotMkts)
	}

	// 4. Upbit 单币与多币下架 + 观察警告拦截
	evDel1 := Normalize(domain.RawMessage{
		Source:      "upbit_rest",
		VenueHint:   "UPBIT",
		EventStatus: "CREATED",
		Title:       "아하토큰(AHT) 거래지원 종료 안내 (1/18 15:00)",
		PublishedAt: now,
		ReceivedAt:  now,
	})
	if len(evDel1) != 1 || evDel1[0].EventType != domain.EventDelisting || evDel1[0].Asset != "AHT" {
		t.Fatalf("Upbit 单币下架解析错误: %+v", evDel1)
	}

	evDelMulti := Normalize(domain.RawMessage{
		Source:      "upbit_rest",
		VenueHint:   "UPBIT",
		EventStatus: "CREATED",
		Title:       "아하토큰(AHT), 시빅(CVC) 거래지원 종료 안내 (1/18 15:00)",
		PublishedAt: now,
		ReceivedAt:  now,
	})
	if len(evDelMulti) != 2 || evDelMulti[0].EventType != domain.EventDelisting || evDelMulti[0].Asset != "AHT" || evDelMulti[1].Asset != "CVC" {
		t.Fatalf("Upbit 多币下架解析错误: %+v", evDelMulti)
	}

	for _, warnTitle := range []string{
		"아하토큰(AHT) 거래 유의 종목 지정 안내",
		"에이프코인(APE) 유의 촉구 안내",
		"카바(KAVA) 거래 유의 종목 지정 기간 연장 안내",
	} {
		evW := Normalize(domain.RawMessage{
			Source:      "upbit_rest",
			VenueHint:   "UPBIT",
			EventStatus: "CREATED",
			Title:       warnTitle,
			PublishedAt: now,
			ReceivedAt:  now,
		})
		if len(evW) != 1 || evW[0].EventType != domain.EventWarning {
			t.Fatalf("Upbit 交易留意公告应归为 WARNING: %s -> %+v", warnTitle, evW)
		}
	}
}

func TestNormalize_BithumbListingsDelistingsAndPromo(t *testing.T) {
	now := time.Now().UTC()

	// 1. Bithumb 单币上新（含币种韩文名带 네트워크 的 Mind Network 真实案例）
	ev1 := Normalize(domain.RawMessage{
		Source:      "bithumb_rest",
		VenueHint:   "BITHUMB",
		EventStatus: "FIRST_SEEN",
		Title:       "젠레이어(GEN) 원화 마켓 추가 (거래 오픈 오후 5시 예정)",
		Body:        "CATEGORIES:마켓 추가",
		PublishedAt: now,
		ReceivedAt:  now,
	})
	if len(ev1) != 1 || ev1[0].EventType != domain.EventListing || ev1[0].Asset != "GEN" || !equalStrings(ev1[0].QuoteMarkets, []string{"KRW"}) {
		t.Fatalf("Bithumb 单币上新解析错误: %+v", ev1)
	}
	evFHE := Normalize(domain.RawMessage{
		Source:      "bithumb_rest",
		VenueHint:   "BITHUMB",
		EventStatus: "FIRST_SEEN",
		Title:       "마인드네트워크(FHE) 원화 마켓 추가",
		Body:        "CATEGORIES:마켓 추가",
		PublishedAt: now,
		ReceivedAt:  now,
	})
	if len(evFHE) != 1 || evFHE[0].EventType != domain.EventListing || evFHE[0].Asset != "FHE" || !equalStrings(evFHE[0].QuoteMarkets, []string{"KRW"}) {
		t.Fatalf("Bithumb 含 네트워크 币种名上新解析错误: %+v", evFHE)
	}

	// 2. Bithumb 多币上新（含 Orochi Network (ON) 真实案例）
	ev2 := Normalize(domain.RawMessage{
		Source:      "bithumb_rest",
		VenueHint:   "BITHUMB",
		EventStatus: "FIRST_SEEN",
		Title:       "오로치네트워크(ON), 생텀(SANC), 서브스퀴드(SQD) 원화 마켓 추가",
		Body:        "CATEGORIES:마켓 추가",
		PublishedAt: now,
		ReceivedAt:  now,
	})
	if len(ev2) != 3 || ev2[0].EventType != domain.EventListing || ev2[0].Asset != "ON" || ev2[1].Asset != "SANC" || ev2[2].Asset != "SQD" || !equalStrings(ev2[0].QuoteMarkets, []string{"KRW"}) {
		t.Fatalf("Bithumb 多币上新解析错误: %+v", ev2)
	}

	// 3. Bithumb 单币下架
	ev3 := Normalize(domain.RawMessage{
		Source:      "bithumb_rest",
		VenueHint:   "BITHUMB",
		EventStatus: "FIRST_SEEN",
		Title:       "레이(REI) 거래지원 종료",
		Body:        "CATEGORIES:거래지원종료",
		PublishedAt: now,
		ReceivedAt:  now,
	})
	if len(ev3) != 1 || ev3[0].EventType != domain.EventDelisting || ev3[0].Asset != "REI" {
		t.Fatalf("Bithumb 单币下架解析错误: %+v", ev3)
	}

	// 4. Bithumb 多币下架
	ev4 := Normalize(domain.RawMessage{
		Source:      "bithumb_rest",
		VenueHint:   "BITHUMB",
		EventStatus: "FIRST_SEEN",
		Title:       "아하토큰(AHT), 시빅(CVC) 거래지원 종료",
		Body:        "CATEGORIES:거래지원종료",
		PublishedAt: now,
		ReceivedAt:  now,
	})
	if len(ev4) != 2 || ev4[0].EventType != domain.EventDelisting || ev4[0].Asset != "AHT" || ev4[1].Asset != "CVC" {
		t.Fatalf("Bithumb 多币下架解析错误: %+v", ev4)
	}

	// 4.5 Bithumb 合并公告（解除交易留意 + 下架同发，覆盖 및 / 前后倒序 / 逗号+多币下架变体）：绝不误做空 CYBER
	for _, tc := range []struct {
		title string
		want  []string
	}{
		{"사이버(CYBER) 거래유의종목 지정 해제 및 이니시아(INIT) 거래지원 종료", []string{"INIT"}},
		{"이니시아(INIT) 거래지원 종료 및 사이버(CYBER) 거래유의종목 지정 해제", []string{"INIT"}},
		{"사이버(CYBER) 거래유의종목 지정 해제, 아하토큰(AHT), 시빅(CVC) 거래지원 종료", []string{"AHT", "CVC"}},
	} {
		evCombined := Normalize(domain.RawMessage{
			Source:      "bithumb_rest",
			VenueHint:   "BITHUMB",
			EventStatus: "FIRST_SEEN",
			Title:       tc.title,
			Body:        "CATEGORIES:거래지원종료,거래유의",
			PublishedAt: now,
			ReceivedAt:  now,
		})
		if len(evCombined) != len(tc.want) {
			t.Fatalf("合并公告 %q 期望 %v，实际: %+v", tc.title, tc.want, evCombined)
		}
		for i, w := range tc.want {
			if evCombined[i].EventType != domain.EventDelisting || evCombined[i].Asset != w {
				t.Fatalf("合并公告 %q 第 %d 项期望 DELISTING %s，实际: %+v", tc.title, i, w, evCombined[i])
			}
		}
	}

	// 5. Bithumb 上币纪念空投活动必须拦截
	evPromo := Normalize(domain.RawMessage{
		Source:      "bithumb_rest",
		VenueHint:   "BITHUMB",
		EventStatus: "FIRST_SEEN",
		Title:       "총 1.9억원 상당, 젠레이어(GEN) 원화마켓 추가 기념 에어드랍 이벤트",
		Body:        "CATEGORIES:이벤트",
		PublishedAt: now,
		ReceivedAt:  now,
	})
	if len(evPromo) > 0 && evPromo[0].EventType == domain.EventListing {
		t.Fatalf("Bithumb 空投活动绝不应触发 LISTING: %+v", evPromo)
	}
}

func equalStrings(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}
