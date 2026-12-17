package sources

import "testing"

func TestParseEqnRESTPayload_OfficialItemsSchema(t *testing.T) {
	raw := []byte(`{
		"items": [
			{
				"no": 6311,
				"time": "2026-10-22T13:40:05.217Z",
				"channels": ["main", "binance"],
				"source": "Binance EN",
				"zh": "币安将上线 XYZ (XYZ)",
				"en": "Binance Will List XYZ (XYZ)",
				"coins": ["XYZ"],
				"url": "https://eqn.news/main/6311",
				"source_url": "https://www.binance.com/en/support/announcement/123"
			}
		],
		"next_cursor": "1792676405217-6311"
	}`)

	items, err := parseEqnRESTPayload(raw)
	if err != nil {
		t.Fatalf("parseEqnRESTPayload failed: %v", err)
	}
	if len(items) != 1 {
		t.Fatalf("expected 1 item, got %d", len(items))
	}
	if items[0].EN != "Binance Will List XYZ (XYZ)" || items[0].Source != "Binance EN" || len(items[0].Coins) != 1 || items[0].Coins[0] != "XYZ" {
		t.Fatalf("unexpected parsed item: %+v", items[0])
	}

	// 非法或缺少 items 字段必须报错（防止假绿灯）
	if _, err := parseEqnRESTPayload([]byte(`{"data":[]}`)); err == nil {
		t.Fatalf("expected error when items field is missing")
	}
	if _, err := parseEqnRESTPayload([]byte(`not-json`)); err == nil {
		t.Fatalf("expected error on invalid json")
	}
}

func TestNormalizeUpbitEventStatus_FailClosed(t *testing.T) {
	if got := normalizeUpbitEventStatus("CREATED"); got != "CREATED" {
		t.Fatalf("expected CREATED, got %s", got)
	}
	if got := normalizeUpbitEventStatus("UPDATED"); got != "UPDATED" {
		t.Fatalf("expected UPDATED, got %s", got)
	}
	for _, unknown := range []string{"", "DELETED", "REVISED", "UNKNOWN_FUTURE_STATUS"} {
		if got := normalizeUpbitEventStatus(unknown); got != "UNKNOWN" {
			t.Fatalf("status %q must fail-closed to UNKNOWN, got %q", unknown, got)
		}
	}
}

func TestExtractEqnAISummary_BatchDelistGUA(t *testing.T) {
	raw := []byte(`{
		"items": [
			{
				"no": 22858,
				"time": "2026-12-15T11:14:52.975Z",
				"channels": ["main", "binance"],
				"source": "Binance EN",
				"zh": "币安合约将下架多个USDⓈ-M永续合约",
				"en": "Binance Futures Will Delist Multiple USDⓈ-M Perpetual Contracts",
				"coins": [],
				"ai": {
					"summary": {
						"type": "delisting",
						"points": [
							{
								"zh": "12-16 11:30 (UTC) 对 PNUTUSDT 平仓，12-17 09:00 (UTC) 对 LYNUSDT、GUAUSDT 平仓",
								"en": "12-16 11:30 (UTC): USDⓈ-M PNUTUSDT perpetual contracts will be closed; 12-17 09:00 (UTC): LYNUSDT and GUAUSDT perpetual contracts will be closed."
							}
						]
					}
				}
			}
		]
	}`)
	items, err := parseEqnRESTPayload(raw)
	if err != nil || len(items) != 1 {
		t.Fatalf("parseEqnRESTPayload failed: err=%v len=%d", err, len(items))
	}
	summary := extractEqnAISummary(items[0].AI)
	if summary == "" || len(summary) < 20 {
		t.Fatalf("expected non-empty AI summary, got %q", summary)
	}
	for _, want := range []string{"PNUTUSDT", "LYNUSDT", "GUAUSDT"} {
		found := false
		for i := 0; i+len(want) <= len(summary); i++ {
			if summary[i:i+len(want)] == want {
				found = true
				break
			}
		}
		if !found {
			t.Fatalf("expected %s in extracted AI summary, got %q", want, summary)
		}
	}
}

func TestParseEqnWSFrame_MultiFieldCompat(t *testing.T) {
	// 1. 标准 news_title
	title, src, u, coins, ts, ok := parseEqnWSFrame([]byte(`{"source_name":"UPBIT LISTING","news_title":"UPBIT LISTING: IOTX KRW, USDT","coins_included":["IOTX"],"url":"https://eqn.news/main/1","timestamp":1797400000}`))
	if !ok || title != "UPBIT LISTING: IOTX KRW, USDT" || src != "UPBIT LISTING" || u != "https://eqn.news/main/1" || len(coins) != 1 || ts != 1797400000 {
		t.Fatalf("standard frame parse failed: ok=%v title=%q src=%q coins=%v", ok, title, src, coins)
	}
	// 2. news_title 为空/null 时自动兼容 zh / source / coins 字段
	title2, src2, _, coins2, _, ok2 := parseEqnWSFrame([]byte(`{"source":"UPBIT LISTING","news_title":null,"zh":"NOT、AEON、COOKIE 新增交易支持公告","coins":["AEON","COOKIE"],"url":"https://eqn.news/main/23375","timestamp":1797474612}`))
	if !ok2 || title2 != "NOT、AEON、COOKIE 新增交易支持公告" || src2 != "UPBIT LISTING" || len(coins2) != 2 {
		t.Fatalf("zh fallback frame parse failed: ok=%v title=%q src=%q coins=%v", ok2, title2, src2, coins2)
	}
	// 3. 空标题帧返回 ok=false（触发告警日志便于排查）
	if _, _, _, _, _, ok3 := parseEqnWSFrame([]byte(`{"source":"UPBIT"}`)); ok3 {
		t.Fatalf("expected ok=false for empty title frame")
	}
}
