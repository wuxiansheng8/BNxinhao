package engine

import (
	"context"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/shopspring/decimal"
	"github.com/wuxiansheng8/BNxinhao/backend/internal/config"
	"github.com/wuxiansheng8/BNxinhao/backend/internal/domain"
	"github.com/wuxiansheng8/BNxinhao/backend/internal/exchange"
	"github.com/wuxiansheng8/BNxinhao/backend/internal/logger"
	"github.com/wuxiansheng8/BNxinhao/backend/internal/store"
	"github.com/wuxiansheng8/BNxinhao/backend/internal/strategy"
)

func newTestEngine(t *testing.T) (*Engine, *store.Store) {
	t.Helper()
	dbPath := filepath.Join(t.TempDir(), "engine_test.db")
	st, err := store.Open(&config.Config{
		DBPath:        dbPath,
		SQLiteSync:    "NORMAL",
		MasterKeyHex:  "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",
		InitAdminUser: "admin",
		InitAdminPass: "secret123",
		JWTSecret:     "jwt-secret",
	})
	if err != nil {
		t.Fatalf("open store failed: %v", err)
	}
	t.Cleanup(func() { _ = st.Close() })
	log := logger.New(200)
	log.BindSink(st)
	m := strategy.NewMatcher(nil, st.GetGlobalRisk())
	return New(st, log, m), st
}

// TestNoDeadlock_SyncTradersAndForceClose 压测并发更新账户与强平持仓，验证 accMu/posMu 绝不发生锁顺序反转死锁。
func TestNoDeadlock_SyncTradersAndForceClose(t *testing.T) {
	eng, _ := newTestEngine(t)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	eng.posMu.Lock()
	eng.openPos["pos_1"] = &domain.Position{
		ID:          "pos_1",
		AccountID:   "acc_1",
		AccountName: "主账户",
		Symbol:      "BTCUSDT",
		MarketType:  "FUTURES",
		Side:        "LONG",
		Status:      "OPEN",
	}
	eng.posMu.Unlock()

	done := make(chan struct{})
	go func() {
		var wg sync.WaitGroup
		wg.Add(2)
		go func() {
			defer wg.Done()
			for i := 0; i < 150; i++ {
				eng.syncTradersMemory(ctx, []domain.BinanceAccount{
					{ID: "acc_1", Name: "主账户", Enabled: i%2 == 0},
				})
			}
		}()
		go func() {
			defer wg.Done()
			for i := 0; i < 150; i++ {
				_ = eng.ForceClosePosition(ctx, "pos_1", "MANUAL", "压测")
				eng.posMu.Lock()
				eng.openPos["pos_1"] = &domain.Position{
					ID:          "pos_1",
					AccountID:   "acc_1",
					AccountName: "主账户",
					Symbol:      "BTCUSDT",
					MarketType:  "FUTURES",
					Side:        "LONG",
					Status:      "OPEN",
				}
				eng.posMu.Unlock()
			}
		}()
		wg.Wait()
		close(done)
	}()

	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("检测到并发锁死锁：syncTradersMemory 与 ForceClosePosition 在 5 秒内未完成")
	}
}

// TestHighWaterMarkPersistenceAndTodayPnL 验证移动止盈高点持久化恢复及当日盈亏全量汇总。
func TestHighWaterMarkPersistenceAndTodayPnL(t *testing.T) {
	_, st := newTestEngine(t)
	now := time.Now().UTC().UnixMilli()
	p := &domain.Position{
		ID:               "pos_hwm",
		AccountID:        "acc_1",
		AccountName:      "主账户",
		IntentID:         "int_hwm",
		BinanceOrderID:   "12345",
		StrategyID:       "s1",
		StrategyName:     "策略1",
		EventUID:         "EV1",
		Symbol:           "XYZUSDT",
		BaseAsset:        "XYZ",
		MarketType:       "FUTURES",
		Side:             "LONG",
		MarginType:       "CROSSED",
		MarginUSDT:       decimal.NewFromInt(100),
		Leverage:         3,
		EntryPrice:       decimal.NewFromInt(1),
		EntryQty:         decimal.NewFromInt(300),
		RemainingQty:     decimal.NewFromInt(300),
		HighWaterMarkPct: decimal.NewFromFloat(18.75),
		OrderState:       domain.OrderFilled,
		Status:           "OPEN",
		OpenedAtMs:       now,
		RealizedPnL:      decimal.NewFromFloat(-45.5),
		FeeUSDT:          decimal.NewFromFloat(1.5),
	}
	if err := st.UpsertPositionSync(p); err != nil {
		t.Fatalf("UpsertPositionSync failed: %v", err)
	}
	loaded, err := st.ListAllOpenPositions()
	if err != nil || len(loaded) != 1 {
		t.Fatalf("ListAllOpenPositions failed: err=%v len=%d", err, len(loaded))
	}
	if !loaded[0].HighWaterMarkPct.Equal(decimal.NewFromFloat(18.75)) {
		t.Fatalf("expected persisted HWM 18.75, got %s", loaded[0].HighWaterMarkPct.String())
	}
	pnl, err := st.CalcTodayRealizedPnL()
	if err != nil {
		t.Fatalf("CalcTodayRealizedPnL failed: %v", err)
	}
	if !pnl.Equal(decimal.NewFromFloat(-47.0)) {
		t.Fatalf("expected today net pnl -47.0, got %s", pnl.String())
	}
}

// TestEarlyUserStreamBufferedBeforeEntryResponse 验证 UserStream 早于开仓下单响应到达时可被预缓存无损捕获并合成成交结果。
func TestEarlyUserStreamBufferedBeforeEntryResponse(t *testing.T) {
	eng, _ := newTestEngine(t)
	cid := "bnx_early_12345"

	eng.posMu.Lock()
	eng.pendingEntries[cid] = nil
	eng.posMu.Unlock()

	// 模拟用户流在 PlaceOrder 返回前先推送了成交与手续费事件
	eng.handleUserStreamEvent("acc_1", exchange.UserStreamEvent{
		MarketType:      "FUTURES",
		Symbol:          "XYZUSDT",
		ClientOrderID:   cid,
		OrderID:         "888999",
		TradeID:         "t_1",
		OrderStatus:     "FILLED",
		ExecutedQty:     decimal.NewFromInt(200),
		LastFilledQty:   decimal.NewFromInt(200),
		LastFilledPrice: decimal.NewFromFloat(1.25),
		AvgPrice:        decimal.NewFromFloat(1.25),
		Commission:      decimal.NewFromFloat(0.12),
		CommissionAsset: "USDT",
		EventTimeMs:     time.Now().UTC().UnixMilli(),
	})

	synth, ok := eng.synthesizeEntryFromBufferedStream(domain.OrderIntent{
		ClientOrderID: cid,
		Symbol:        "XYZUSDT",
	})
	if !ok {
		t.Fatal("expected synthesizeEntryFromBufferedStream to succeed from buffered UserStream event")
	}
	if !synth.ExecutedQty.Equal(decimal.NewFromInt(200)) || !synth.AvgPrice.Equal(decimal.NewFromFloat(1.25)) {
		t.Fatalf("unexpected synthesized order response: %+v", synth)
	}
}

// TestMarketEntryAvgPriceBackfillFromUserStream 验证市价单同步响应 avgPrice="0" 时：
// 1) 优先从同毫秒已缓冲的 UserStream 成交事件回填真实成交均价与滑点（还原 12-31 TURBOUSDT 多笔成交）；
// 2) 若 UserStream 稍晚于下单响应到达，晚到的 isEntry 成交事件也能回填真实均价与滑点（还原 12-31 POPCATUSDT）。
func TestMarketEntryAvgPriceBackfillFromUserStream(t *testing.T) {
	eng, st := newTestEngine(t)
	nowMs := time.Now().UTC().UnixMilli()

	// 场景 1：模拟 TURBOUSDT（参考价 0.0004959，4 笔真实成交 0.0005007~0.0005009，avgPrice=0.00050077）
	cidTurbo := "bnx_turbo_market_1"
	eng.posMu.Lock()
	eng.pendingEntries[cidTurbo] = nil
	eng.posMu.Unlock()

	fills := []struct {
		tid   string
		qty   string
		price string
		cum   string
		avg   string
		fee   string
	}{
		{"528311327", "179315", "0.0005007", "179315", "0.0005007", "0.04489151"},
		{"528311328", "179315", "0.0005008", "358630", "0.00050075", "0.04490047"},
		{"528311329", "113818", "0.0005008", "472448", "0.00050076", "0.02850002"},
		{"528311330", "31685", "0.0005009", "504133", "0.00050077", "0.0079355"},
	}
	for _, f := range fills {
		eng.handleUserStreamEvent("acc_1", exchange.UserStreamEvent{
			MarketType:      "FUTURES",
			Symbol:          "TURBOUSDT",
			ClientOrderID:   cidTurbo,
			OrderID:         "10001",
			TradeID:         f.tid,
			OrderStatus:     "FILLED",
			ExecutedQty:     decimal.RequireFromString(f.cum),
			LastFilledQty:   decimal.RequireFromString(f.qty),
			LastFilledPrice: decimal.RequireFromString(f.price),
			AvgPrice:        decimal.RequireFromString(f.avg),
			Commission:      decimal.RequireFromString(f.fee),
			CommissionAsset: "USDT",
			EventTimeMs:     nowMs,
		})
	}

	tr := &accountTrader{
		cfg: domain.BinanceAccount{ID: "acc_1", Name: "琦"},
	}
	strat := domain.Strategy{
		ID:   "strat_4",
		Name: "策略4",
		Execution: domain.ExecutionConfig{
			OrderType:  "MARKET",
			MarginUSDT: decimal.NewFromInt(50),
			MarginType: "CROSSED",
			Leverage:   5,
		},
	}
	rule := domain.SymbolRule{
		Symbol:    "TURBOUSDT",
		BaseAsset: "TURBO",
		TickSize:  decimal.RequireFromString("0.0000001"),
		StepSize:  decimal.NewFromInt(1),
	}
	intent := domain.OrderIntent{
		IntentID:          "int_turbo",
		AccountID:         "acc_1",
		ClientOrderID:     cidTurbo,
		Symbol:            "TURBOUSDT",
		MarketType:        "FUTURES",
		Side:              "LONG",
		PlannedMarginUSDT: decimal.NewFromInt(50),
		Leverage:          5,
	}
	// 币安合约市价单同步响应 avgPrice="0"
	resp := exchange.OrderResponse{
		OrderID:       "10001",
		ClientOrderID: cidTurbo,
		Symbol:        "TURBOUSDT",
		Status:        "FILLED",
		ExecutedQty:   decimal.RequireFromString("504133"),
		AvgPrice:      decimal.Zero,
	}
	refPrice := decimal.RequireFromString("0.0004959")
	eng.finalizeEntryResponse(context.Background(), "tr_turbo", tr, strat, domain.NormalizedEvent{
		Venue:    "UPBIT",
		EventUID: "EV_TURBO",
	}, rule, intent, resp, refPrice, domain.TimingTrace{}, nil)

	openPositions, err := st.ListAllOpenPositions()
	if err != nil || len(openPositions) != 1 {
		t.Fatalf("expected 1 open position, err=%v len=%d", err, len(openPositions))
	}
	got := openPositions[0]
	wantAvg := decimal.RequireFromString("0.00050077")
	if !got.EntryPrice.Equal(wantAvg) {
		t.Fatalf("expected TURBO EntryPrice=%s from buffered UserStream, got %s", wantAvg, got.EntryPrice)
	}
	if !got.SlippagePct.GreaterThan(decimal.RequireFromString("0.9")) {
		t.Fatalf("expected TURBO SlippagePct > 0.9%%, got %s%%", got.SlippagePct.StringFixed(3))
	}

	// 场景 2：模拟 POPCATUSDT（下单响应先到且 avgPrice=0 -> 暂回退 refPrice 0.03055；随后 UserStream 晚到携带 0.03095 -> 自动回填）
	cidPopcat := "bnx_popcat_market_2"
	eng.posMu.Lock()
	eng.pendingEntries[cidPopcat] = nil
	eng.posMu.Unlock()

	intentPop := domain.OrderIntent{
		IntentID:          "int_popcat",
		AccountID:         "acc_1",
		ClientOrderID:     cidPopcat,
		Symbol:            "POPCATUSDT",
		MarketType:        "SPOT",
		Side:              "LONG",
		PlannedMarginUSDT: decimal.NewFromInt(50),
		Leverage:          1,
	}
	eng.finalizeEntryResponse(context.Background(), "tr_pop", tr, strat, domain.NormalizedEvent{
		Venue:    "UPBIT",
		EventUID: "EV_POPCAT",
	}, domain.SymbolRule{Symbol: "POPCATUSDT", BaseAsset: "POPCAT"}, intentPop, exchange.OrderResponse{
		OrderID:       "20002",
		ClientOrderID: cidPopcat,
		Symbol:        "POPCATUSDT",
		Status:        "FILLED",
		ExecutedQty:   decimal.RequireFromString("8183"),
		AvgPrice:      decimal.Zero,
	}, decimal.RequireFromString("0.03055"), domain.TimingTrace{}, nil)

	// 晚到 UserStream 先推第 1 笔 PARTIALLY_FILLED (0.03080)，再推最终 FILLED (均价 0.03095)：
	// 验证 PARTIALLY_FILLED 不会提前清除 entryPriceFallback，最终必须对齐至 FILLED 累计均价 0.03095
	eng.handleUserStreamEvent("acc_1", exchange.UserStreamEvent{
		MarketType:      "SPOT",
		Symbol:          "POPCATUSDT",
		ClientOrderID:   cidPopcat,
		OrderID:         "20002",
		TradeID:         "283899172",
		OrderStatus:     "PARTIALLY_FILLED",
		ExecutedQty:     decimal.RequireFromString("1626"),
		LastFilledQty:   decimal.RequireFromString("1626"),
		LastFilledPrice: decimal.RequireFromString("0.03080"),
		AvgPrice:        decimal.RequireFromString("0.03080"),
		Commission:      decimal.RequireFromString("0.0251"),
		CommissionAsset: "USDT",
		EventTimeMs:     nowMs,
	})
	eng.handleUserStreamEvent("acc_1", exchange.UserStreamEvent{
		MarketType:      "SPOT",
		Symbol:          "POPCATUSDT",
		ClientOrderID:   cidPopcat,
		OrderID:         "20002",
		TradeID:         "283899174",
		OrderStatus:     "FILLED",
		ExecutedQty:     decimal.RequireFromString("8183"),
		LastFilledQty:   decimal.RequireFromString("6557"),
		LastFilledPrice: decimal.RequireFromString("0.03099"),
		AvgPrice:        decimal.RequireFromString("0.03095"),
		Commission:      decimal.RequireFromString("0.1015"),
		CommissionAsset: "USDT",
		EventTimeMs:     nowMs,
	})

	eng.posMu.RLock()
	popID := eng.entryByCID[cidPopcat]
	popPos := clonePosition(eng.openPos[popID])
	_, stillPending := eng.entryPriceFallback[popID]
	eng.posMu.RUnlock()

	if !popPos.EntryPrice.Equal(decimal.RequireFromString("0.03095")) {
		t.Fatalf("expected POPCAT EntryPrice backfilled to 0.03095, got %s", popPos.EntryPrice)
	}
	if !popPos.SlippagePct.GreaterThan(decimal.RequireFromString("1.3")) {
		t.Fatalf("expected POPCAT SlippagePct > 1.3%%, got %s%%", popPos.SlippagePct.StringFixed(3))
	}
	if stillPending {
		t.Fatal("expected entryPriceFallback cleared after FILLED backfill")
	}
}

// TestPartialCloseKeepsOpenAndCrossDayPnLByFillTime 验证：
// 1) 平仓单仅部分成交时绝不误标 CLOSED，剩余数量保留 OPEN 继续守护；全部成交后才标 CLOSED；
// 2) 跨自然日持仓（昨日开仓扣费、今日分批止盈且未全平）按实际成交日精确统计今日净盈亏。
func TestPartialCloseKeepsOpenAndCrossDayPnLByFillTime(t *testing.T) {
	eng, st := newTestEngine(t)
	now := time.Now().UTC()
	yesterdayMs := now.Add(-36 * time.Hour).UnixMilli()
	todayMs := now.UnixMilli()

	pos := &domain.Position{
		ID:            "pos_cross_day",
		AccountID:     "acc_1",
		AccountName:   "主账户",
		IntentID:      "int_cd",
		StrategyID:    "s1",
		StrategyName:  "策略1",
		EventUID:      "EV_CD",
		Symbol:        "ABCUSDT",
		BaseAsset:     "ABC",
		MarketType:    "FUTURES",
		Side:          "LONG",
		MarginType:    "CROSSED",
		MarginUSDT:    decimal.NewFromInt(100),
		Leverage:      3,
		EntryPrice:    decimal.NewFromInt(10),
		EntryQty:      decimal.NewFromInt(30),
		RemainingQty:  decimal.NewFromInt(30),
		MarkPrice:     decimal.NewFromInt(12),
		OrderState:    domain.OrderFilled,
		Status:        "CLOSING",
		OpenedAtMs:    yesterdayMs,
		RealizedPnL:   decimal.Zero,
		FeeUSDT:       decimal.NewFromInt(2), // 昨日开仓手续费 2U
	}
	eng.posMu.Lock()
	eng.openPos[pos.ID] = pos
	eng.posMu.Unlock()
	if err := st.UpsertPositionSync(pos); err != nil {
		t.Fatalf("UpsertPositionSync failed: %v", err)
	}

	// 写入昨日的开仓手续费明细（2U），今日不应被重复算进今日盈亏
	_, err := st.InsertOrderFillSync(domain.OrderFill{
		ID:              "fill_yesterday_entry",
		PositionID:      pos.ID,
		ClientOrderID:   "cid_entry",
		BinanceTradeID:  "tr_y1",
		Price:           decimal.NewFromInt(10),
		Qty:             decimal.NewFromInt(30),
		RealizedPnL:     decimal.Zero,
		Commission:      decimal.NewFromInt(2),
		CommissionAsset: "USDT",
		IsExit:          false,
		FilledAtMs:      yesterdayMs,
	})
	if err != nil {
		t.Fatalf("insert yesterday fill failed: %v", err)
	}

	// 1. 模拟今日平仓单仅部分成交 10 个（成交价 8U -> 实现亏损 -20U，剩余 20 个未平）
	closed, afterPartial := eng.applyCloseOrderExecution(pos.ID, "cls_part_1", exchange.OrderResponse{
		OrderID:     "1001",
		Status:      "EXPIRED",
		ExecutedQty: decimal.NewFromInt(10),
		AvgPrice:    decimal.NewFromInt(8),
	}, decimal.NewFromInt(8))
	if closed {
		t.Fatal("partial close must NOT mark position as CLOSED")
	}
	if afterPartial.Status != "OPEN" || !afterPartial.RemainingQty.Equal(decimal.NewFromInt(20)) {
		t.Fatalf("expected status OPEN and remaining 20, got status=%s rem=%s", afterPartial.Status, afterPartial.RemainingQty.String())
	}

	// 此时仓位昨日开仓、今日仍未全平，但今日已发生 -20U 真实平仓亏损（且不应混入昨日的 2U 开仓费）
	todayPnL, err := st.CalcTodayRealizedPnL()
	if err != nil {
		t.Fatalf("CalcTodayRealizedPnL failed: %v", err)
	}
	if !todayPnL.Equal(decimal.NewFromInt(-20)) {
		t.Fatalf("expected today cross-day partial PnL -20 (excluding yesterday's 2U fee), got %s", todayPnL.String())
	}

	// 再记录今日平仓手续费 0.5U
	_, _ = st.InsertOrderFillSync(domain.OrderFill{
		ID:              "fill_today_fee",
		PositionID:      pos.ID,
		ClientOrderID:   "cls_part_1",
		BinanceTradeID:  "close_fee_1",
		Price:           decimal.NewFromInt(8),
		Qty:             decimal.NewFromInt(10),
		RealizedPnL:     decimal.Zero,
		Commission:      decimal.NewFromFloat(0.5),
		CommissionAsset: "USDT",
		IsExit:          true,
		FilledAtMs:      todayMs,
	})

	// 2. 剩余 20 个全部按 9U 成交（亏损 -20U），此时应正式归零并标为 CLOSED
	closed2, afterFull := eng.applyCloseOrderExecution(pos.ID, "cls_full_2", exchange.OrderResponse{
		OrderID:     "1002",
		Status:      "FILLED",
		ExecutedQty: decimal.NewFromInt(20),
		AvgPrice:    decimal.NewFromInt(9),
	}, decimal.NewFromInt(9))
	if !closed2 || afterFull.Status != "CLOSED" || !afterFull.RemainingQty.IsZero() {
		t.Fatalf("expected full close to mark CLOSED with 0 remaining, got closed=%v status=%s rem=%s",
			closed2, afterFull.Status, afterFull.RemainingQty.String())
	}

	todayPnL2, err := st.CalcTodayRealizedPnL()
	if err != nil {
		t.Fatalf("CalcTodayRealizedPnL after full close failed: %v", err)
	}
	// 今日合计：-20 - 20 - 0.5(今日手续费) = -40.5 U
	if !todayPnL2.Equal(decimal.NewFromFloat(-40.5)) {
		t.Fatalf("expected today total net PnL -40.5, got %s", todayPnL2.String())
	}
}

func TestCalcOrderParams_IOCAndMarket(t *testing.T) {
	eng := &Engine{}
	rule := domain.SymbolRule{
		Symbol:      "ABCUSDT",
		TickSize:    decimal.NewFromFloat(0.01),
		StepSize:    decimal.NewFromFloat(1),
		MinQty:      decimal.NewFromFloat(1),
		MinNotional: decimal.NewFromFloat(5),
		MaxLeverage: 20,
	}
	bt := domain.BookTicker{
		Symbol:   "ABCUSDT",
		BidPrice: decimal.NewFromFloat(1.00),
		AskPrice: decimal.NewFromFloat(1.00),
	}

	// 1. 缺省空值与 IOC：按 5% 滑点抬高限价至 1.05
	stIOC := domain.Strategy{
		Execution: domain.ExecutionConfig{
			MarginUSDT:     decimal.NewFromInt(50),
			Leverage:       5,
			MaxSlippagePct: decimal.NewFromFloat(5),
		},
	}
	if got := normalizeEntryOrderType(stIOC.Execution.OrderType); got != "IOC" {
		t.Fatalf("expected default order type IOC, got %s", got)
	}
	pxIOC, qtyIOC, marginIOC, levIOC, err := eng.calcOrderParams(stIOC, decimal.Zero, 0, rule, "FUTURES", "LONG", bt)
	if err != nil {
		t.Fatalf("IOC calcOrderParams failed: %v", err)
	}
	if !pxIOC.Equal(decimal.NewFromFloat(1.05)) || !qtyIOC.Equal(decimal.NewFromInt(238)) || !marginIOC.Equal(decimal.NewFromInt(50)) || levIOC != 5 {
		t.Fatalf("unexpected IOC params: px=%s qty=%s margin=%s lev=%d", pxIOC, qtyIOC, marginIOC, levIOC)
	}

	// 2. MARKET：直接按参考盘口价 1.00 估算数量 250，不加滑点
	stMkt := stIOC
	stMkt.Execution.OrderType = "MARKET"
	if got := normalizeEntryOrderType(stMkt.Execution.OrderType); got != "MARKET" {
		t.Fatalf("expected MARKET, got %s", got)
	}
	pxMkt, qtyMkt, _, _, err := eng.calcOrderParams(stMkt, decimal.Zero, 0, rule, "FUTURES", "LONG", bt)
	if err != nil {
		t.Fatalf("MARKET calcOrderParams failed: %v", err)
	}
	if !pxMkt.Equal(decimal.NewFromFloat(1.00)) || !qtyMkt.Equal(decimal.NewFromInt(250)) {
		t.Fatalf("unexpected MARKET params: px=%s qty=%s", pxMkt, qtyMkt)
	}
}

func TestExitFillAndCloseOrder_NoDoubleCounting(t *testing.T) {
	eng, st := newTestEngine(t)

	nowMs := time.Now().UTC().UnixMilli()
	pos := domain.Position{
		ID:           "pos_nodup_1",
		AccountID:    "acc_1",
		AccountName:  "主账户",
		Symbol:       "ABCUSDT",
		MarketType:   "FUTURES",
		Side:         "LONG",
		EntryPrice:   decimal.NewFromInt(10),
		EntryQty:     decimal.NewFromInt(30),
		RemainingQty: decimal.NewFromInt(30),
		Status:       "OPEN",
		OpenedAtMs:   nowMs,
		ExitOrders: []domain.ExitOrder{
			{
				ID:            "eo_1",
				PositionID:    "pos_nodup_1",
				TierIndex:     1,
				TargetPrice:   decimal.NewFromInt(12),
				OrderQty:      decimal.NewFromInt(10),
				FilledQty:     decimal.Zero,
				ClientOrderID: "tp1_nodup",
				OrderType:     "TP_LIMIT",
				Status:        "NEW",
			},
		},
	}
	if err := st.UpsertPositionSync(&pos); err != nil {
		t.Fatalf("UpsertPositionSync failed: %v", err)
	}
	eng.openPos[pos.ID] = &pos
	eng.exitByCID["tp1_nodup"] = pos.ID

	// 1. 先走 REST 对账同步 10 个止盈成交（价格 12，盈利 +20U，剩余 20）
	eng.syncExitOrderFillDelta(pos.ID, 0, exchange.OrderResponse{
		OrderID:     "2001",
		Status:      "FILLED",
		ExecutedQty: decimal.NewFromInt(10),
		AvgPrice:    decimal.NewFromInt(12),
	})
	// 2. 再收到迟到的 UserStream 同一笔 10 个止盈成交 -> 绝不能再扣一次，剩余量仍须为 20、盈利仍为 +20U
	eng.handleUserStreamEvent("acc_1", exchange.UserStreamEvent{
		MarketType:      "FUTURES",
		Symbol:          "ABCUSDT",
		ClientOrderID:   "tp1_nodup",
		TradeID:         "999001",
		OrderStatus:     "FILLED",
		ExecutedQty:     decimal.NewFromInt(10),
		LastFilledQty:   decimal.NewFromInt(10),
		LastFilledPrice: decimal.NewFromInt(12),
		EventTimeMs:     nowMs + 100,
	})
	eng.posMu.RLock()
	gotRem := eng.openPos[pos.ID].RemainingQty
	gotPnL := eng.openPos[pos.ID].RealizedPnL
	eng.posMu.RUnlock()
	if !gotRem.Equal(decimal.NewFromInt(20)) || !gotPnL.Equal(decimal.NewFromInt(20)) {
		t.Fatalf("TP double-counted! expected rem=20 pnl=20, got rem=%s pnl=%s", gotRem, gotPnL)
	}

	// 3. 部分成交的平仓单 cls_part 累计成交 10（按 11U 平，盈利 +10U -> 剩余 10，累计盈利 +30U）
	closed1, snap1 := eng.applyCloseOrderExecution(pos.ID, "cls_part", exchange.OrderResponse{
		OrderID:     "3001",
		Status:      "PARTIALLY_FILLED",
		ExecutedQty: decimal.NewFromInt(10),
		AvgPrice:    decimal.NewFromInt(11),
	}, decimal.NewFromInt(11))
	if closed1 || !snap1.RemainingQty.Equal(decimal.NewFromInt(10)) || !snap1.RealizedPnL.Equal(decimal.NewFromInt(30)) {
		t.Fatalf("unexpected first partial close: closed=%v rem=%s pnl=%s", closed1, snap1.RemainingQty, snap1.RealizedPnL)
	}

	// 4. 重试再次查询到同一笔平仓单仍为累计 10 -> 增量=0，绝不能再扣成 0！
	closed2, snap2 := eng.applyCloseOrderExecution(pos.ID, "cls_part", exchange.OrderResponse{
		OrderID:     "3001",
		Status:      "PARTIALLY_FILLED",
		ExecutedQty: decimal.NewFromInt(10),
		AvgPrice:    decimal.NewFromInt(11),
	}, decimal.NewFromInt(11))
	if closed2 || !snap2.RemainingQty.Equal(decimal.NewFromInt(10)) || !snap2.RealizedPnL.Equal(decimal.NewFromInt(30)) {
		t.Fatalf("close order double-counted! closed=%v rem=%s pnl=%s", closed2, snap2.RemainingQty, snap2.RealizedPnL)
	}

	// 5. 同一平仓单继续成交至累计 20 -> 只扣新增的 10，剩余归 0 并 CLOSED，累计盈利 +40U
	closed3, snap3 := eng.applyCloseOrderExecution(pos.ID, "cls_part", exchange.OrderResponse{
		OrderID:     "3001",
		Status:      "FILLED",
		ExecutedQty: decimal.NewFromInt(20),
		AvgPrice:    decimal.NewFromInt(11),
	}, decimal.NewFromInt(11))
	if !closed3 || !snap3.RemainingQty.IsZero() || !snap3.RealizedPnL.Equal(decimal.NewFromInt(40)) {
		t.Fatalf("expected clean full close rem=0 pnl=40, got closed=%v rem=%s pnl=%s", closed3, snap3.RemainingQty, snap3.RealizedPnL)
	}
}
