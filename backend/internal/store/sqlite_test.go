package store

import (
	"context"
	"database/sql"
	"path/filepath"
	"testing"
	"time"

	"github.com/shopspring/decimal"
	"github.com/wuxiansheng8/BNxinhao/backend/internal/config"
	"github.com/wuxiansheng8/BNxinhao/backend/internal/domain"
	_ "modernc.org/sqlite"
)

func testConfig(t *testing.T, dbPath string) *config.Config {
	t.Helper()
	return &config.Config{
		DBPath:        dbPath,
		SQLiteSync:    "NORMAL",
		MasterKeyHex:  "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",
		InitAdminUser: "admin",
		InitAdminPass: "secret123",
		JWTSecret:     "jwt-secret",
	}
}

func TestMultiAccountCredentialsAndIntentIsolation(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "sniper_test.db")
	st, err := Open(testConfig(t, dbPath))
	if err != nil {
		t.Fatalf("Open store failed: %v", err)
	}
	defer st.Close()

	// 1. 验证多账户保存加密不污染调用方明文切片，且读取完整解密
	input := domain.APICredentials{
		BinanceAccounts: []domain.BinanceAccount{
			{
				ID:               "acc_main",
				Name:             "主账户",
				Enabled:          true,
				KeyType:          "HMAC",
				APIKey:           "KEY_MAIN_123456",
				APISecret:        "SECRET_MAIN_PLAIN",
				CustomMarginUSDT: decimal.Zero,
			},
			{
				ID:               "acc_friend",
				Name:             "朋友A",
				Enabled:          true,
				KeyType:          "ED25519",
				APIKey:           "KEY_FRIEND_789012",
				APISecret:        "SECRET_FRIEND_PLAIN",
				CustomMarginUSDT: decimal.NewFromInt(50),
			},
		},
		EnableUpbitNotice:  true,
		UpbitPerIPInterval: 6.3,
		KRProxyPool:        []string{"http://u:p@1.2.3.4:8080"},
	}
	if err := st.SaveAPICredentials(input); err != nil {
		t.Fatalf("SaveAPICredentials failed: %v", err)
	}
	if input.BinanceAccounts[0].APISecret != "SECRET_MAIN_PLAIN" {
		t.Fatalf("SaveAPICredentials mutated caller plaintext slice: got %q", input.BinanceAccounts[0].APISecret)
	}

	got, err := st.GetAPICredentials()
	if err != nil {
		t.Fatalf("GetAPICredentials failed: %v", err)
	}
	if len(got.BinanceAccounts) != 2 {
		t.Fatalf("expected 2 accounts, got %d", len(got.BinanceAccounts))
	}
	if got.BinanceAccounts[0].APISecret != "SECRET_MAIN_PLAIN" || got.BinanceAccounts[1].APISecret != "SECRET_FRIEND_PLAIN" {
		t.Fatalf("decrypted secrets mismatch")
	}
	if !got.BinanceAccounts[1].CustomMarginUSDT.Equal(decimal.NewFromInt(50)) {
		t.Fatalf("expected custom margin 50, got %s", got.BinanceAccounts[1].CustomMarginUSDT.String())
	}

	// 2. 验证同一 (event_uid, strategy_id) 允许不同账户同时开单，但拦截同一账户重复开单
	ctx := context.Background()
	now := time.Now().UTC().UnixMilli()
	intent1 := domain.OrderIntent{
		IntentID:          "intent_1",
		AccountID:         "acc_main",
		ClientOrderID:     "cid_1",
		EventUID:          "UPBIT:LISTING:XYZ:20261216",
		StrategyID:        "strat_upbit_krw_usdt",
		Symbol:            "XYZUSDT",
		MarketType:        "FUTURES",
		Side:              "LONG",
		PlannedMarginUSDT: decimal.NewFromInt(100),
		Leverage:          3,
		State:             domain.OrderCreated,
		CreatedAtMs:       now,
	}
	if err := st.SaveOrderIntentSync(ctx, intent1); err != nil {
		t.Fatalf("acc_main SaveOrderIntentSync failed: %v", err)
	}
	// 同一账户重复同一事件+策略 -> 必须拦截
	dupIntent := intent1
	dupIntent.IntentID = "intent_1_dup"
	dupIntent.ClientOrderID = "cid_1_dup"
	if err := st.SaveOrderIntentSync(ctx, dupIntent); err == nil {
		t.Fatalf("expected duplicate intent on same account to be rejected")
	}

	// 朋友账户在同一事件+策略并发开单 -> 必须放行
	if st.HasExecutedAccountEventStrategy("acc_friend", intent1.EventUID, intent1.StrategyID) {
		t.Fatalf("acc_friend should not be marked executed yet")
	}
	intent2 := intent1
	intent2.IntentID = "intent_2"
	intent2.AccountID = "acc_friend"
	intent2.ClientOrderID = "cid_2"
	intent2.PlannedMarginUSDT = decimal.NewFromInt(50)
	if err := st.SaveOrderIntentSync(ctx, intent2); err != nil {
		t.Fatalf("acc_friend SaveOrderIntentSync should succeed on same event, got error: %v", err)
	}
	if !st.HasExecutedAccountEventStrategy("acc_friend", intent1.EventUID, intent1.StrategyID) {
		t.Fatalf("acc_friend should be marked executed now")
	}
}

func TestLegacySingleAccountDBMigration(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "legacy.db")
	// 模拟 v1.1.3 旧表结构（无 account_id，且唯一键为 event_uid + strategy_id）
	rawDB, err := sql.Open("sqlite", "file:"+dbPath)
	if err != nil {
		t.Fatalf("open raw sqlite failed: %v", err)
	}
	_, err = rawDB.Exec(`
		CREATE TABLE order_intents (
			intent_id TEXT PRIMARY KEY,
			client_order_id TEXT NOT NULL UNIQUE,
			event_uid TEXT NOT NULL,
			strategy_id TEXT NOT NULL,
			symbol TEXT NOT NULL,
			market_type TEXT NOT NULL,
			side TEXT NOT NULL,
			planned_margin_usdt TEXT NOT NULL,
			leverage INTEGER NOT NULL,
			state TEXT NOT NULL,
			created_at_ms INTEGER NOT NULL,
			UNIQUE(event_uid, strategy_id)
		);
		INSERT INTO order_intents VALUES('old_1','old_cid','EV_OLD','S1','BTCUSDT','FUTURES','LONG','100',3,'FILLED',1700000000000);
		CREATE TABLE positions (
			id TEXT PRIMARY KEY,
			intent_id TEXT NOT NULL,
			binance_order_id TEXT NOT NULL,
			strategy_id TEXT NOT NULL,
			strategy_name TEXT NOT NULL,
			strategy_version_snapshot_json TEXT NOT NULL,
			event_uid TEXT NOT NULL,
			symbol TEXT NOT NULL,
			base_asset TEXT NOT NULL,
			market_type TEXT NOT NULL,
			side TEXT NOT NULL,
			margin_type TEXT NOT NULL,
			margin_usdt TEXT NOT NULL,
			leverage INTEGER NOT NULL,
			entry_price TEXT NOT NULL,
			entry_qty TEXT NOT NULL,
			remaining_qty TEXT NOT NULL,
			liquidation_price TEXT NOT NULL,
			order_state TEXT NOT NULL,
			status TEXT NOT NULL,
			opened_at_ms INTEGER NOT NULL,
			closed_at_ms INTEGER NOT NULL DEFAULT 0,
			realized_pnl TEXT NOT NULL DEFAULT '0',
			fee_usdt TEXT NOT NULL DEFAULT '0',
			slippage_pct TEXT NOT NULL DEFAULT '0',
			timing_json TEXT NOT NULL DEFAULT '{}'
		);
		INSERT INTO positions(id,intent_id,binance_order_id,strategy_id,strategy_name,strategy_version_snapshot_json,event_uid,symbol,base_asset,market_type,side,margin_type,margin_usdt,leverage,entry_price,entry_qty,remaining_qty,liquidation_price,order_state,status,opened_at_ms)
		VALUES('pos_old','old_1','999','S1','策略1','{}','EV_OLD','BTCUSDT','BTC','FUTURES','LONG','CROSSED','100',3,'90000','0.003','0.003','60000','FILLED','OPEN',1700000000000);
	`)
	_ = rawDB.Close()
	if err != nil {
		t.Fatalf("seed legacy tables failed: %v", err)
	}

	st, err := Open(testConfig(t, dbPath))
	if err != nil {
		t.Fatalf("Open & migrate legacy DB failed: %v", err)
	}
	defer st.Close()

	// 旧记录应归属到 'default'，新账户 'acc_2' 在同一 EV_OLD+S1 下应可正常插入
	if !st.HasExecutedAccountEventStrategy("default", "EV_OLD", "S1") {
		t.Fatalf("legacy order_intent should belong to 'default'")
	}
	err = st.SaveOrderIntentSync(context.Background(), domain.OrderIntent{
		IntentID:          "new_2",
		AccountID:         "acc_2",
		ClientOrderID:     "new_cid_2",
		EventUID:          "EV_OLD",
		StrategyID:        "S1",
		Symbol:            "BTCUSDT",
		MarketType:        "FUTURES",
		Side:              "LONG",
		PlannedMarginUSDT: decimal.NewFromInt(100),
		Leverage:          3,
		State:             domain.OrderCreated,
		CreatedAtMs:       time.Now().UTC().UnixMilli(),
	})
	if err != nil {
		t.Fatalf("new account order_intent after migration failed: %v", err)
	}

	posList, err := st.ListPositions("OPEN", 10)
	if err != nil || len(posList) != 1 {
		t.Fatalf("ListPositions after migration failed: %v, len=%d", err, len(posList))
	}
	if posList[0].AccountID != "default" || posList[0].AccountName != "主账户" {
		t.Fatalf("unexpected migrated position account: %+v", posList[0])
	}
}
