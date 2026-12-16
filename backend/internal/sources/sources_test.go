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
