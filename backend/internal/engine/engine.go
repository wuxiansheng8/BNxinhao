package engine

import (
	"context"
	"fmt"
	"math"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/google/uuid"
	"github.com/shopspring/decimal"
	"github.com/wuxiansheng8/BNxinhao/backend/internal/config"
	"github.com/wuxiansheng8/BNxinhao/backend/internal/domain"
	"github.com/wuxiansheng8/BNxinhao/backend/internal/exchange"
	"github.com/wuxiansheng8/BNxinhao/backend/internal/logger"
	"github.com/wuxiansheng8/BNxinhao/backend/internal/market"
	"github.com/wuxiansheng8/BNxinhao/backend/internal/notify"
	"github.com/wuxiansheng8/BNxinhao/backend/internal/parser"
	"github.com/wuxiansheng8/BNxinhao/backend/internal/sources"
	"github.com/wuxiansheng8/BNxinhao/backend/internal/store"
	"github.com/wuxiansheng8/BNxinhao/backend/internal/strategy"
)

type syncedFuturesCfg struct {
	leverage   int
	marginType string
}

// accountTrader 封装单个独立币安实盘账户的 REST、下单 WS、用户流、余额与杠杆同步缓存。
type accountTrader struct {
	mu               sync.RWMutex
	cfg              domain.BinanceAccount
	activeKeySig     string
	rest             *exchange.BinanceREST
	wsTrade          *exchange.BinanceWSManager
	dualSidePosition atomic.Bool

	balMu       sync.RWMutex
	futuresUSDT decimal.Decimal
	spotUSDT    decimal.Decimal

	cfgMu         sync.RWMutex
	syncedFutures map[string]syncedFuturesCfg

	syncMu     sync.Mutex
	syncCancel context.CancelFunc
}

func (t *accountTrader) snapshotConfig() domain.BinanceAccount {
	t.mu.RLock()
	defer t.mu.RUnlock()
	return t.cfg
}

func (t *accountTrader) isFuturesConfigSynced(symbol string, targetLev int, marginType string) bool {
	if marginType == "" {
		marginType = "CROSSED"
	}
	t.cfgMu.RLock()
	cur, ok := t.syncedFutures[symbol]
	t.cfgMu.RUnlock()
	return ok && cur.leverage == targetLev && cur.marginType == marginType
}

func (t *accountTrader) markFuturesConfigSynced(symbol string, appliedLev int, marginType string) {
	if marginType == "" {
		marginType = "CROSSED"
	}
	t.cfgMu.Lock()
	t.syncedFutures[symbol] = syncedFuturesCfg{
		leverage:   appliedLev,
		marginType: marginType,
	}
	t.cfgMu.Unlock()
}

func (t *accountTrader) cancelPreSync() {
	t.syncMu.Lock()
	if t.syncCancel != nil {
		t.syncCancel()
		t.syncCancel = nil
	}
	t.syncMu.Unlock()
}

func (t *accountTrader) stop() {
	t.cancelPreSync()
	t.wsTrade.Stop()
}

// Engine 是信号狙击机器人的核心调度与多账户并发交易引擎，独立于 Web 框架运行。
type Engine struct {
	store      *store.Store
	log        *logger.Logger
	registry   *sources.Registry
	symbols    *market.SymbolCache
	tickers    *market.BookTickerHub
	matcher    *strategy.Matcher
	publicRest *exchange.BinanceREST // 用于免鉴权公共 exchangeInfo 刷新
	notifier   *notify.Notifier

	rawCh           chan domain.RawMessage
	reconciling     atomic.Bool
	reconcileFailed atomic.Bool
	reconcileErrMu  sync.RWMutex
	reconcileErr    string

	accMu       sync.RWMutex
	traders     map[string]*accountTrader // key: account.ID
	traderOrder []string                  // 保持界面展示顺序

	srcMu            sync.Mutex
	activeSourcesSig string
	krProxyPool      *sources.KRProxyPool

	posMu              sync.RWMutex
	openPos            map[string]*domain.Position           // key: positionID (仅在 posMu 锁内读写)
	openingSymbols     map[string]bool                       // key: accountID|SYMBOL (并发发单防重开锁)
	pendingEntries     map[string][]exchange.UserStreamEvent // key: 发单前预登记的 entry clientOrderID -> 提前到达的用户流事件
	entryByCID         map[string]string                     // key: entry clientOrderID -> positionID
	entryPriceFallback map[string]decimal.Decimal            // key: positionID -> 仅当开仓回退为 refPrice 时暂存，待晚到 UserStream 回填真实均价
	exitByCID          map[string]string                     // key: exit clientOrderID -> positionID
	closeByCID         map[string]string                     // key: close clientOrderID -> positionID
	closeFilled        map[string]decimal.Decimal            // key: close clientOrderID -> 已扣减的累计成交量（防重试重复扣仓）
	persistedHWM       map[string]decimal.Decimal            // key: positionID -> 最近一次落库的 HighWaterMarkPct
	staleAlertAtMs atomic.Int64
	extSyncBusy    atomic.Bool

	onUpdate func(topic string, payload any)

	rootCtx context.Context
	cancel  context.CancelFunc
	wg      sync.WaitGroup
}

func New(
	st *store.Store,
	log *logger.Logger,
	matcher *strategy.Matcher,
) *Engine {
	return &Engine{
		store:      st,
		log:        log,
		registry:   sources.NewRegistry(log),
		symbols:    market.NewSymbolCache(log),
		tickers:    market.NewBookTickerHub(log),
		matcher:    matcher,
		publicRest: exchange.NewBinanceREST("HMAC", "", ""),
		notifier:   notify.NewNotifier(st, log),
		rawCh:          make(chan domain.RawMessage, 256),
		traders:        make(map[string]*accountTrader),
		openPos:            make(map[string]*domain.Position),
		openingSymbols:     make(map[string]bool),
		pendingEntries:     make(map[string][]exchange.UserStreamEvent),
		entryByCID:         make(map[string]string),
		entryPriceFallback: make(map[string]decimal.Decimal),
		exitByCID:          make(map[string]string),
		closeByCID:         make(map[string]string),
		closeFilled:        make(map[string]decimal.Decimal),
		persistedHWM:       make(map[string]decimal.Decimal),
	}
}

// clonePosition 在持有 posMu 时生成 Position 的深拷贝值快照，严禁将共享指针带出锁外裸读。
func clonePosition(p *domain.Position) domain.Position {
	cp := *p
	if p.StrategySnapshot != nil {
		sc := *p.StrategySnapshot
		cp.StrategySnapshot = &sc
	}
	if len(p.ExitOrders) > 0 {
		cp.ExitOrders = make([]domain.ExitOrder, len(p.ExitOrders))
		copy(cp.ExitOrders, p.ExitOrders)
	}
	return cp
}

func (e *Engine) BindDashboardCallback(fn func(topic string, payload any)) {
	e.onUpdate = fn
}

func (e *Engine) emitUpdate(topic string, payload any) {
	if e.onUpdate != nil {
		e.onUpdate(topic, payload)
	}
}

func (e *Engine) Start(parent context.Context) error {
	ctx, cancel := context.WithCancel(parent)
	e.rootCtx = ctx
	e.cancel = cancel

	// 1. 无上限加载全部 OPEN 持仓到内存并先做重启对账（DEC-14）
	e.reconciling.Store(true)
	e.reconcileFailed.Store(false)
	if list, err := e.store.ListAllOpenPositions(); err == nil {
		e.posMu.Lock()
		for i := range list {
			p := list[i]
			if p.AccountID == "" {
				p.AccountID = "default"
			}
			if p.AccountName == "" {
				p.AccountName = "主账户"
			}
			e.openPos[p.ID] = &p
			e.persistedHWM[p.ID] = p.HighWaterMarkPct
			if p.CloseClientOrderID != "" {
				e.closeByCID[p.CloseClientOrderID] = p.ID
			}
			for _, ex := range p.ExitOrders {
				if ex.ClientOrderID != "" {
					e.exitByCID[ex.ClientOrderID] = p.ID
				}
			}
		}
		e.posMu.Unlock()
	} else {
		e.setReconcileFailure("启动加载本地 OPEN 持仓失败: " + err.Error())
	}

	// 2. 先同步装载多账户内存实例与信号源，网络拉取(交易对缓存/权限检查/重启对账)放到异步初始化协程，保证 Web 秒级就绪
	creds, _ := e.store.GetAPICredentials()
	e.registerAllSecrets(creds)
	e.syncTradersMemory(ctx, creds.BinanceAccounts)

	// 3. 启动通知调度器（恢复 FlashDuty 待发送的 Ok 任务）
	e.notifier.Start(ctx)

	// 4. 启动信号源
	e.startSourcesIfChanged(ctx, creds)

	// 5. 异步刷新交易对缓存、校验各账户持仓模式并完成重启对账后开放开仓
	go func() {
		defer e.recoverPanic("重启对账与缓存初始化")
		e.initSymbolsAndAccounts(ctx, false)
		e.reconcileOnStartup(ctx)
		e.reconciling.Store(false)
	}()

	// 6. 启动核心消费协程与保护监控协程
	e.wg.Add(3)
	go func() {
		defer e.wg.Done()
		e.consumeSignalsLoop(ctx)
	}()
	go func() {
		defer e.wg.Done()
		e.positionGuardLoop(ctx)
	}()
	go func() {
		defer e.wg.Done()
		e.housekeepingLoop(ctx)
	}()

	e.log.Info("系统", "", "多账户并发交易引擎已启动完成（独立于 Web 服务运行）")
	return nil
}

func (e *Engine) Stop() {
	if e.cancel != nil {
		e.cancel()
	}
	e.registry.Stop()
	e.tickers.Stop()
	e.accMu.RLock()
	trList := make([]*accountTrader, 0, len(e.traders))
	for _, tr := range e.traders {
		trList = append(trList, tr)
	}
	e.accMu.RUnlock()
	for _, tr := range trList {
		tr.stop()
	}
	e.notifier.Stop()
	e.wg.Wait()
}

func (e *Engine) recoverPanic(name string) {
	if r := recover(); r != nil {
		e.log.Error("系统", "", "模块 [%s] 发生异常已自动恢复: %v", name, r)
	}
}

func (e *Engine) registerAllSecrets(creds domain.APICredentials) {
	secrets := make([]string, 0, len(creds.BinanceAccounts)+len(creds.KRProxyPool)+2)
	for _, p := range creds.KRProxyPool {
		if strings.TrimSpace(p) != "" {
			secrets = append(secrets, p)
		}
	}
	if creds.BinanceAPISecret != "" {
		secrets = append(secrets, creds.BinanceAPISecret)
	}
	for _, acc := range creds.BinanceAccounts {
		if acc.APISecret != "" {
			secrets = append(secrets, acc.APISecret)
		}
	}
	e.log.RegisterSensitiveStrings(secrets...)
}

func keySignature(acc domain.BinanceAccount) string {
	return strings.ToUpper(strings.TrimSpace(acc.KeyType)) + "|" + strings.TrimSpace(acc.APIKey) + "|" + strings.TrimSpace(acc.APISecret)
}

// openAccountIDSet 在不持有 accMu 的前提下安全读取当前有未平仓持仓的账户集合，彻底杜绝 accMu <-> posMu 锁反转死锁。
func (e *Engine) openAccountIDSet() map[string]bool {
	e.posMu.RLock()
	defer e.posMu.RUnlock()
	set := make(map[string]bool, len(e.openPos))
	for _, p := range e.openPos {
		set[p.AccountID] = true
	}
	return set
}

// syncTradersMemory 按最新账户列表增量更新内存中的 accountTrader，绝不断开未变更账户的热连接。
func (e *Engine) syncTradersMemory(ctx context.Context, accounts []domain.BinanceAccount) []*accountTrader {
	// 严格锁序：先独立读取 posMu 快照，再获取 accMu，禁止嵌套持有两把业务锁
	openAccSet := e.openAccountIDSet()

	e.accMu.Lock()
	incomingIDs := make(map[string]bool, len(accounts))
	newOrder := make([]string, 0, len(accounts))
	needInitCheck := make([]*accountTrader, 0)

	for _, acc := range accounts {
		if acc.ID == "" {
			continue
		}
		incomingIDs[acc.ID] = true
		newOrder = append(newOrder, acc.ID)
		sig := keySignature(acc)
		shouldRunWS := (acc.Enabled || openAccSet[acc.ID]) && acc.APIKey != "" && acc.APISecret != ""

		existing, ok := e.traders[acc.ID]
		if !ok {
			accID := acc.ID
			tr := &accountTrader{
				cfg:           acc,
				activeKeySig:  sig,
				rest:          exchange.NewBinanceREST(acc.KeyType, acc.APIKey, acc.APISecret),
				syncedFutures: make(map[string]syncedFuturesCfg),
			}
			tr.dualSidePosition.Store(acc.DualSidePosition)
			tr.wsTrade = exchange.NewBinanceWSManagerForAccount(accID, acc.Name, e.log, func(ev exchange.UserStreamEvent) {
				e.handleUserStreamEvent(accID, ev)
			})
			tr.wsTrade.UpdateKeys(acc.KeyType, acc.APIKey, acc.APISecret)
			e.traders[accID] = tr
			if shouldRunWS {
				tr.wsTrade.Start(ctx)
				needInitCheck = append(needInitCheck, tr)
			}
			continue
		}

		// 已存在账户：检查密钥或开关是否变化
		existing.mu.Lock()
		keyChanged := existing.activeKeySig != sig
		existing.cfg = acc
		existing.activeKeySig = sig
		existing.mu.Unlock()

		existing.wsTrade.SetAccountName(acc.Name)
		if keyChanged {
			existing.dualSidePosition.Store(acc.DualSidePosition)
			existing.rest.UpdateKeys(acc.KeyType, acc.APIKey, acc.APISecret)
			existing.wsTrade.UpdateKeys(acc.KeyType, acc.APIKey, acc.APISecret)
			existing.cfgMu.Lock()
			existing.syncedFutures = make(map[string]syncedFuturesCfg)
			existing.cfgMu.Unlock()
		}

		if shouldRunWS {
			if keyChanged || !existing.wsTrade.IsRunning() {
				existing.wsTrade.Start(ctx)
				needInitCheck = append(needInitCheck, existing)
			}
		} else {
			existing.stop()
		}
	}

	// 停止并移除已被删除的账户
	removed := make([]*accountTrader, 0)
	for id, tr := range e.traders {
		if !incomingIDs[id] {
			removed = append(removed, tr)
			delete(e.traders, id)
		}
	}
	e.traderOrder = newOrder
	e.accMu.Unlock()

	for _, tr := range removed {
		tr.stop()
	}
	return needInitCheck
}

func pickAnnouncementBinanceAccount(accounts []domain.BinanceAccount) (keyType, apiKey, apiSecret string) {
	for _, acc := range accounts {
		if acc.Enabled && acc.APIKey != "" && acc.APISecret != "" {
			return acc.KeyType, acc.APIKey, acc.APISecret
		}
	}
	for _, acc := range accounts {
		if acc.APIKey != "" && acc.APISecret != "" {
			return acc.KeyType, acc.APIKey, acc.APISecret
		}
	}
	return "HMAC", "", ""
}

func (e *Engine) startSourcesIfChanged(ctx context.Context, creds domain.APICredentials) {
	kt, ak, as := pickAnnouncementBinanceAccount(creds.BinanceAccounts)
	sig := fmt.Sprintf("%v|%v|%v|%.2f|%s|%s|%s|%s",
		creds.EnableBinanceNotice, creds.EnableUpbitNotice, creds.EnableBithumbNotice,
		creds.UpbitPerIPInterval, strings.Join(creds.KRProxyPool, "\n"), kt, ak, as)

	e.srcMu.Lock()
	if e.activeSourcesSig == sig {
		e.srcMu.Unlock()
		return
	}
	e.activeSourcesSig = sig
	oldPool := e.krProxyPool
	newPool := sources.NewKRProxyPool(creds.KRProxyPool, 4*time.Second)
	e.krProxyPool = newPool
	e.srcMu.Unlock()

	srcs := []domain.SignalSource{
		sources.NewBinanceAnnouncementWS(creds.EnableBinanceNotice, kt, ak, as, e.log),
		sources.NewUpbitREST(creds.EnableUpbitNotice, newPool, creds.UpbitPerIPInterval, e.log),
		sources.NewBithumbREST(creds.EnableBithumbNotice, newPool, e.log),
	}
	e.registry.ReplaceAll(srcs)
	e.registry.Start(ctx, e.rawCh)
	if oldPool != nil {
		oldPool.Close()
	}
}

// ApplyNewCredentials 热更新多账户 API 密钥与信号源，仅重启发生变化的账户连接。
func (e *Engine) ApplyNewCredentials(_ context.Context, creds domain.APICredentials) {
	runCtx := e.rootCtx
	if runCtx == nil {
		runCtx = context.Background()
	}
	e.registerAllSecrets(creds)
	changedTraders := e.syncTradersMemory(runCtx, creds.BinanceAccounts)
	e.startSourcesIfChanged(runCtx, creds)

	if len(e.symbols.AllFuturesSymbols()) == 0 {
		go e.initSymbolsAndAccounts(runCtx, true)
		e.emitUpdate("accounts", e.AccountStatuses())
		return
	}
	for _, tr := range changedTraders {
		go e.checkAndPreSyncAccount(runCtx, tr)
	}
	e.emitUpdate("accounts", e.AccountStatuses())
}

func (e *Engine) initSymbolsAndAccounts(ctx context.Context, isHotReload bool) {
	needSymbolInit := !isHotReload || len(e.symbols.AllFuturesSymbols()) == 0
	if needSymbolInit {
		if err := e.symbols.Refresh(ctx, e.publicRest); err != nil {
			e.log.Warn("系统", "", "加载币安交易对缓存失败: %v", err)
		} else {
			e.tickers.Start(ctx, e.symbols)
			e.emitUpdate("symbols", nil)
		}
	}

	for _, tr := range e.allTradersOrdered() {
		cfg := tr.snapshotConfig()
		if (cfg.Enabled || e.AccountHasOpenPosition(cfg.ID)) && cfg.APIKey != "" && cfg.APISecret != "" {
			e.checkAccountPermissionsAndBalance(ctx, tr)
			if len(e.symbols.AllFuturesSymbols()) > 0 {
				go e.preSyncAccountLeverage(ctx, tr)
			}
		}
	}
	e.emitUpdate("accounts", e.AccountStatuses())
}

func (e *Engine) checkAndPreSyncAccount(ctx context.Context, tr *accountTrader) {
	defer e.recoverPanic("账户初始化检测")
	e.checkAccountPermissionsAndBalance(ctx, tr)
	if len(e.symbols.AllFuturesSymbols()) > 0 {
		e.preSyncAccountLeverage(ctx, tr)
	}
	e.emitUpdate("accounts", e.AccountStatuses())
}

func (e *Engine) checkAccountPermissionsAndBalance(ctx context.Context, tr *accountTrader) {
	cfg := tr.snapshotConfig()
	if rep, err := tr.rest.CheckPermissionsAndPositionMode(ctx); err == nil {
		tr.dualSidePosition.Store(rep.DualSidePosition)
		tr.mu.Lock()
		tr.cfg.DualSidePosition = rep.DualSidePosition
		tr.cfg.EnableFutures = rep.EnableFutures
		tr.cfg.EnableSpot = rep.EnableSpot
		tr.cfg.IPRestrict = rep.IPRestrict
		tr.mu.Unlock()

		modeStr := "单向持仓"
		if rep.DualSidePosition {
			modeStr = "双向持仓"
		}
		e.log.Info("系统", "", "账户 [%s] API 检测完成：%s | 合约=%v 现货=%v IP白名单=%v",
			cfg.Name, modeStr, rep.EnableFutures, rep.EnableSpot, rep.IPRestrict)
	}
	e.refreshAccountBalance(ctx, tr)
}

func (e *Engine) pickTargetLeverageAndMarginType() (int, string) {
	// 按负责人确认：优先采用优先级最高（数字最小）的已启用策略的杠杆与保证金模式（默认全仓 CROSSED）
	lev := 3
	marginType := "CROSSED"
	strats := e.matcher.Strategies()
	picked := false
	for _, st := range strats {
		if st.Enabled && st.Execution.Leverage > 0 {
			lev = st.Execution.Leverage
			if st.Execution.MarginType != "" {
				marginType = st.Execution.MarginType
			}
			picked = true
			break
		}
	}
	if !picked {
		for _, st := range strats {
			if st.Execution.Leverage > 0 {
				lev = st.Execution.Leverage
				if st.Execution.MarginType != "" {
					marginType = st.Execution.MarginType
				}
				break
			}
		}
	}
	return lev, marginType
}

func (e *Engine) preSyncAllAccountsLeverage(ctx context.Context) {
	for _, tr := range e.allTradersOrdered() {
		cfg := tr.snapshotConfig()
		if cfg.Enabled && cfg.APIKey != "" && cfg.APISecret != "" {
			go e.preSyncAccountLeverage(ctx, tr)
		}
	}
}

func (e *Engine) preSyncAccountLeverage(parent context.Context, tr *accountTrader) {
	defer e.recoverPanic("预同步账户杠杆")
	cfg := tr.snapshotConfig()
	if cfg.APIKey == "" || cfg.APISecret == "" {
		return
	}

	tr.cancelPreSync()
	ctx, cancel := context.WithCancel(parent)
	tr.syncMu.Lock()
	tr.syncCancel = cancel
	tr.syncMu.Unlock()

	targetLev, marginType := e.pickTargetLeverageAndMarginType()
	syms := e.symbols.AllFuturesSymbols()
	syncedCount := 0

	for _, sym := range syms {
		if ctx.Err() != nil {
			return
		}
		effTarget := targetLev
		if maxL := e.symbols.MaxLeverageOf(sym); maxL > 0 && effTarget > maxL {
			effTarget = maxL
		}
		if tr.isFuturesConfigSynced(sym, effTarget, marginType) {
			continue
		}
		appliedLev, maxAllowedLev, err := tr.rest.SyncSymbolLeverageAndMargin(ctx, sym, effTarget, marginType)
		if err == nil {
			tr.markFuturesConfigSynced(sym, appliedLev, marginType)
			e.symbols.RecordSyncedConfig(sym, appliedLev, maxAllowedLev, marginType)
			syncedCount++
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(120 * time.Millisecond):
		}
	}
	if syncedCount > 0 {
		e.log.Info("系统", "", "账户 [%s] TradingConfigCache 预同步完成：已更新 %d 个 USDT 永续合约杠杆(%dx)/模式(%s)",
			cfg.Name, syncedCount, targetLev, marginType)
		e.emitUpdate("symbols", nil)
	}
}

func (e *Engine) refreshAccountBalance(ctx context.Context, tr *accountTrader) {
	if tr == nil || tr.rest == nil {
		return
	}
	f, s, err := tr.rest.FetchBalances(ctx)
	if err == nil {
		tr.balMu.Lock()
		tr.futuresUSDT = f
		tr.spotUSDT = s
		tr.balMu.Unlock()
	}
}

func (e *Engine) refreshAllBalances(ctx context.Context) {
	for _, tr := range e.allTradersOrdered() {
		cfg := tr.snapshotConfig()
		if (cfg.Enabled || e.AccountHasOpenPosition(cfg.ID)) && cfg.APIKey != "" && cfg.APISecret != "" {
			e.refreshAccountBalance(ctx, tr)
		}
	}
	e.emitUpdate("accounts", e.AccountStatuses())
}

func (e *Engine) allTradersOrdered() []*accountTrader {
	e.accMu.RLock()
	defer e.accMu.RUnlock()
	out := make([]*accountTrader, 0, len(e.traderOrder))
	for _, id := range e.traderOrder {
		if tr, ok := e.traders[id]; ok {
			out = append(out, tr)
		}
	}
	return out
}

func (e *Engine) enabledTraders() []*accountTrader {
	e.accMu.RLock()
	defer e.accMu.RUnlock()
	out := make([]*accountTrader, 0, len(e.traderOrder))
	for _, id := range e.traderOrder {
		if tr, ok := e.traders[id]; ok {
			cfg := tr.snapshotConfig()
			if cfg.Enabled && cfg.APIKey != "" && cfg.APISecret != "" {
				out = append(out, tr)
			}
		}
	}
	return out
}

func (e *Engine) getTrader(accountID string) *accountTrader {
	e.accMu.RLock()
	defer e.accMu.RUnlock()
	if tr, ok := e.traders[accountID]; ok {
		return tr
	}
	// 兼容旧库 'default' 持仓自动匹配唯一账户
	if len(e.traders) == 1 {
		for _, tr := range e.traders {
			return tr
		}
	}
	return nil
}

// AccountHasOpenPosition 检查指定币安账户是否存在未平仓持仓（删除账户前安全拦截使用）。
func (e *Engine) AccountHasOpenPosition(accountID string) bool {
	return e.countAccountOpenPositions(accountID) > 0
}

func (e *Engine) countAccountOpenPositions(accountID string) int {
	e.posMu.RLock()
	defer e.posMu.RUnlock()
	cnt := 0
	for _, p := range e.openPos {
		if p.AccountID == accountID {
			cnt++
		}
	}
	return cnt
}

func openingSymbolKey(accountID, symbol string) string {
	return accountID + "|" + strings.ToUpper(strings.TrimSpace(symbol))
}

// accountHasOpenOrOpeningSymbol 检查指定账户是否已持有该交易对的在途持仓或正在发单开仓中。
func (e *Engine) accountHasOpenOrOpeningSymbol(accountID, symbol string) (bool, string) {
	sym := strings.ToUpper(strings.TrimSpace(symbol))
	e.posMu.RLock()
	defer e.posMu.RUnlock()
	for _, p := range e.openPos {
		if p.AccountID == accountID && strings.EqualFold(p.Symbol, sym) {
			return true, "已有在途仓位"
		}
	}
	if e.openingSymbols[openingSymbolKey(accountID, sym)] {
		return true, "正在发单开仓中"
	}
	return false, ""
}

// tryAcquireOpeningSymbol 原子占位，防止两家交易所同毫秒推送同一币种时并发重复开仓。
func (e *Engine) tryAcquireOpeningSymbol(accountID, symbol string) (bool, string) {
	sym := strings.ToUpper(strings.TrimSpace(symbol))
	key := openingSymbolKey(accountID, sym)
	e.posMu.Lock()
	defer e.posMu.Unlock()
	for _, p := range e.openPos {
		if p.AccountID == accountID && strings.EqualFold(p.Symbol, sym) {
			return false, "已有在途仓位"
		}
	}
	if e.openingSymbols[key] {
		return false, "正在发单开仓中"
	}
	e.openingSymbols[key] = true
	return true, ""
}

func (e *Engine) releaseOpeningSymbol(accountID, symbol string) {
	e.posMu.Lock()
	delete(e.openingSymbols, openingSymbolKey(accountID, symbol))
	e.posMu.Unlock()
}

func (e *Engine) ForceRefreshSymbols(ctx context.Context) error {
	if err := e.symbols.Refresh(ctx, e.publicRest); err != nil {
		return err
	}
	runCtx := e.rootCtx
	if runCtx == nil {
		runCtx = ctx
	}
	e.tickers.Start(runCtx, e.symbols)
	e.emitUpdate("symbols", nil)
	e.preSyncAllAccountsLeverage(runCtx)
	return nil
}

func (e *Engine) ReloadStrategies() {
	if list, err := e.store.ListStrategies(); err == nil {
		e.matcher.SetStrategies(list)
		e.log.Info("策略", "", "策略配置已热更新到内存，共 %d 条策略", len(list))
		e.emitUpdate("strategies", list)
		if e.rootCtx != nil {
			e.preSyncAllAccountsLeverage(e.rootCtx)
		}
	}
}

func (e *Engine) ReloadGlobalRisk(r domain.GlobalRiskSettings) {
	e.matcher.SetGlobalRisk(r)
	e.emitUpdate("risk", r)
}

func (e *Engine) ReloadNotifier() {
	e.notifier.Reload()
}

// ========== 第 2/3/4 层信号主循环（共享前 3 层，第 4 层多账户并发扇出） ==========

func (e *Engine) consumeSignalsLoop(ctx context.Context) {
	defer e.recoverPanic("信号主循环")
	for {
		select {
		case <-ctx.Done():
			return
		case raw := <-e.rawCh:
			e.handleRawMessage(ctx, raw)
		}
	}
}

func (e *Engine) handleRawMessage(ctx context.Context, raw domain.RawMessage) {
	traceID := uuid.NewString()[:8]
	t1Mono := raw.ReceivedAt
	t1Ms := t1Mono.UTC().UnixMilli()
	t0Ms := raw.PublishedAt.UTC().UnixMilli()
	if t0Ms <= 0 {
		t0Ms = t1Ms
	}

	e.log.Info("公告", traceID, "收到 [%s] 消息：%s", raw.Source, raw.Title)

	events := parser.Normalize(raw)
	if len(events) == 0 {
		e.store.InsertAnnouncementAsync(domain.AnnouncementRecord{
			SourceMsgID: raw.SourceMessageID, EventUID: "UNPARSED:" + traceID,
			Source: raw.Source, EventStatus: raw.EventStatus, Title: raw.Title, URL: raw.URL,
			T0PublishedMs: t0Ms, T1ReceivedMs: t1Ms, Decision: "IGNORED", DecisionReason: "无法识别交易所或公告类型",
		})
		e.emitUpdate("announcement", nil)
		return
	}

	for _, ev := range events {
		parseUs := time.Since(t1Mono).Microseconds()
		t2Mono := time.Now()

		// 非上新/下架/警告事件直接入忽略流
		if ev.EventType == domain.EventOther || ev.EventType == domain.EventMaintenance || ev.EventType == domain.EventDelistPair {
			reason := fmt.Sprintf("事件类型为 %s（非目标上新/下架信号，自动忽略）", ev.EventType)
			e.recordAnnouncement(ev, "IGNORED", reason)
			continue
		}

		// 若有对应 USDT 合约或现货，立即启动 1s~300s 复盘行情采样（不阻塞交易）
		e.scheduleReplayIfKnown(ev)

		if e.reconciling.Load() {
			e.recordAnnouncement(ev, "BLOCKED", "启动对账尚未完成，暂不开新仓")
			continue
		}
		if e.reconcileFailed.Load() {
			_, _, recErr := e.HealthStatus()
			e.recordAnnouncement(ev, "BLOCKED", "启动对账存在失败项已锁定新开仓（"+recErr+"）")
			continue
		}

		// 策略匹配（T3）
		mr := e.matcher.Match(ev)
		matchUs := time.Since(t2Mono).Microseconds()
		t3Mono := time.Now()

		if mr.Winner == nil {
			e.log.Info("策略", traceID, "[%s|%s] 未触发下单：%s (解析%.2fms)", ev.Venue, ev.Asset, mr.RejectReason, float64(parseUs)/1000.0)
			e.recordAnnouncement(ev, "IGNORED", mr.RejectReason)
			continue
		}

		st := *mr.Winner
		if len(mr.AllMatchedNames) > 1 {
			e.log.Info("策略", traceID, "多策略同时命中 %v，按优先级选择 [%s] 执行", mr.AllMatchedNames, st.Name)
		}

		activeTraders := e.enabledTraders()
		if len(activeTraders) == 0 {
			reason := fmt.Sprintf("命中策略 [%s]，但尚未配置或未启用任何币安实盘账户", st.Name)
			e.log.Warn("风控", traceID, "%s", reason)
			e.recordAnnouncement(ev, "BLOCKED", reason)
			continue
		}

		// 解析方向并确定目标币安市场/交易对
		side := strategy.ResolveDirection(st, ev)
		rule, marketType, skipReason := e.resolveBinanceTarget(st, ev, side)
		if skipReason != "" {
			e.log.Warn("风控", traceID, "命中策略 [%s] 但跳过：%s", st.Name, skipReason)
			e.recordAnnouncement(ev, "IGNORED", skipReason)
			continue
		}

		// 全局每日最大亏损停机线校验
		risk := e.matcher.GetGlobalRisk()
		if reason := e.checkGlobalDailyLossRisk(risk); reason != "" {
			e.log.Warn("风控", traceID, "全局风控拦截：%s", reason)
			e.recordAnnouncement(ev, "BLOCKED", reason)
			continue
		}

		// 筛选出尚未执行过该 (account_id, event_uid, strategy_id) 且未达单账户持仓上限的账户
		eligible := make([]*accountTrader, 0, len(activeTraders))
		dupCount := 0
		posLimitReasons := make([]string, 0)
		for _, tr := range activeTraders {
			accCfg := tr.snapshotConfig()
			if e.store.HasExecutedAccountEventStrategy(accCfg.ID, ev.EventUID, st.ID) {
				dupCount++
				continue
			}
			if hasPos, stateDesc := e.accountHasOpenOrOpeningSymbol(accCfg.ID, rule.Symbol); hasPos {
				msg := fmt.Sprintf("[%s] %s %s，拦截重复开仓", accCfg.Name, rule.Symbol, stateDesc)
				e.log.Warn("风控", traceID, "账户 %s", msg)
				posLimitReasons = append(posLimitReasons, msg)
				continue
			}
			if risk.MaxConcurrentPos > 0 {
				openCnt := e.countAccountOpenPositions(accCfg.ID)
				if openCnt >= risk.MaxConcurrentPos {
					msg := fmt.Sprintf("[%s] 持仓数已达上限(%d/%d)", accCfg.Name, openCnt, risk.MaxConcurrentPos)
					e.log.Warn("风控", traceID, "账户 %s，跳过本次开仓", msg)
					posLimitReasons = append(posLimitReasons, msg)
					continue
				}
			}
			eligible = append(eligible, tr)
		}

		if len(eligible) == 0 {
			if dupCount > 0 && len(posLimitReasons) == 0 {
				e.recordAnnouncement(ev, "DUPLICATE", fmt.Sprintf("同一事件已由更快信号源命中策略 [%s]，自动去重跳过", st.Name))
			} else {
				e.recordAnnouncement(ev, "BLOCKED", strings.Join(posLimitReasons, "；"))
			}
			continue
		}

		// 行情新鲜度 + 防追涨追跌（T4，全局共享盘口校验一次）
		bt, fresh := e.tickers.GetFresh(marketType, rule.Symbol, risk.MaxBookTickerAgeMs)
		if !fresh {
			reason := fmt.Sprintf("%s 实时盘口数据缺失或已过期(>%dms)，禁止盲目开仓", rule.Symbol, risk.MaxBookTickerAgeMs)
			e.log.Warn("风控", traceID, "%s", reason)
			e.recordAnnouncement(ev, "BLOCKED", reason)
			continue
		}
		refPrice := bt.AskPrice
		if side == "SHORT" {
			refPrice = bt.BidPrice
		}
		if agoPrice, ok := e.tickers.GetPriceAgo(marketType, rule.Symbol, st.Execution.ChaseWindowSec); ok {
			allowed, movePct := strategy.CheckChaseLimit(side, refPrice, agoPrice, st.Execution.MaxChasePct)
			if !allowed {
				reason := fmt.Sprintf("防追涨/追跌拦截：%s 在 %d 秒内已波动 %s%%，超过阈值 %s%%",
					rule.Symbol, st.Execution.ChaseWindowSec, movePct.StringFixed(2), st.Execution.MaxChasePct.String())
				e.log.Warn("风控", traceID, "%s", reason)
				e.recordAnnouncement(ev, "BLOCKED", reason)
				continue
			}
		}

		riskUs := time.Since(t3Mono).Microseconds()
		t4Mono := time.Now()

		// 先标记策略币种冷却，随后向所有符合条件的币安账户并发扇出发单（同一事件内部多账户互不误伤冷却）
		e.matcher.MarkCooldown(st.ID, ev.Asset)

		accNames := make([]string, 0, len(eligible))
		for _, tr := range eligible {
			accNames = append(accNames, tr.snapshotConfig().Name)
		}
		e.recordAnnouncement(ev, "ORDERED", fmt.Sprintf("命中 [%s]，并发下发 %d 个账户 [%s] 执行 %s %s (%s)",
			st.Name, len(eligible), strings.Join(accNames, ", "), marketType, rule.Symbol, side))

		baseTrace := domain.TimingTrace{
			T0PublishedMs:   t0Ms,
			T1ReceivedMs:    t1Ms,
			T2ParsedMs:      t2Mono.UTC().UnixMilli(),
			T3MatchedMs:     t3Mono.UTC().UnixMilli(),
			T4RiskCheckedMs: t4Mono.UTC().UnixMilli(),
			ParseUs:         parseUs,
			MatchUs:         matchUs,
			RiskUs:          riskUs,
		}

		// 同一信号多账户并发成交时，电话告警只触发 1 次（防同毫秒多通电话轰炸），Telegram 逐账户推送明细
		var phoneOnce sync.Once
		for _, tr := range eligible {
			accCfg := tr.snapshotConfig()
			if ok, stateDesc := e.tryAcquireOpeningSymbol(accCfg.ID, rule.Symbol); !ok {
				e.log.Warn("风控", traceID, "账户 [%s] %s %s，拦截重复开仓", accCfg.Name, rule.Symbol, stateDesc)
				continue
			}
			go e.executeAccountEntry(ctx, traceID, tr, st, ev, rule, marketType, side, bt, refPrice, t1Mono, t4Mono, baseTrace, &phoneOnce)
		}
	}
}

func (e *Engine) resolveBinanceTarget(st domain.Strategy, ev domain.NormalizedEvent, side string) (domain.SymbolRule, string, string) {
	if side != "LONG" && side != "SHORT" {
		return domain.SymbolRule{}, "", "未能确定有效交易方向"
	}
	// 1. 优先查币安 USDT 永续合约
	if futRule, ok := e.symbols.ResolveFutures(ev.Asset); ok {
		return futRule, "FUTURES", ""
	}
	// 2. 无合约时判断降级
	if side == "SHORT" {
		return domain.SymbolRule{}, "", fmt.Sprintf("币安无 %sUSDT 永续合约，且做空不允许降级普通现货，已跳过", ev.Asset)
	}
	if !st.Execution.FallbackToSpot {
		return domain.SymbolRule{}, "", fmt.Sprintf("币安无 %sUSDT 永续合约，且策略未开启现货降级，已跳过", ev.Asset)
	}
	if spotRule, ok := e.symbols.ResolveSpot(ev.Asset); ok {
		return spotRule, "SPOT", ""
	}
	return domain.SymbolRule{}, "", fmt.Sprintf("币安既无 %sUSDT 合约也无 USDT 现货，已自动跳过", ev.Asset)
}

func (e *Engine) checkGlobalDailyLossRisk(risk domain.GlobalRiskSettings) string {
	if risk.MaxDailyLossUSDT.IsPositive() {
		pnl, err := e.store.CalcTodayRealizedPnL()
		if err != nil {
			// 失败关闭：读取今日盈亏失败时禁止继续开新仓，防止每日亏损停机线失效
			return fmt.Sprintf("查询今日已实现盈亏失败，风控保护拦截新开仓: %v", err)
		}
		if pnl.LessThanOrEqual(risk.MaxDailyLossUSDT.Neg()) {
			return fmt.Sprintf("今日已实现总亏损 (%s U) 已触发每日最大亏损停机线 (%s U)", pnl.StringFixed(2), risk.MaxDailyLossUSDT.String())
		}
	}
	return ""
}

func normalizeEntryOrderType(raw string) string {
	if strings.EqualFold(strings.TrimSpace(raw), "MARKET") {
		return "MARKET"
	}
	return "IOC"
}

func (e *Engine) calcOrderParams(
	st domain.Strategy,
	customMarginUSDT decimal.Decimal,
	overrideMaxLev int,
	rule domain.SymbolRule,
	marketType, side string,
	bt domain.BookTicker,
) (limitPrice, qty, marginUsed decimal.Decimal, lev int, err error) {
	orderType := normalizeEntryOrderType(st.Execution.OrderType)
	if orderType == "MARKET" {
		if side == "LONG" {
			limitPrice = bt.AskPrice
		} else {
			limitPrice = bt.BidPrice
		}
		if !limitPrice.IsPositive() {
			return decimal.Zero, decimal.Zero, decimal.Zero, 1, fmt.Errorf("市价参考盘口价无效")
		}
	} else {
		slipRatio := st.Execution.MaxSlippagePct.Div(decimal.NewFromInt(100))
		if !slipRatio.IsPositive() {
			slipRatio = decimal.NewFromFloat(0.02)
		}
		if side == "LONG" {
			limitPrice = market.CeilStep(bt.AskPrice.Mul(decimal.NewFromInt(1).Add(slipRatio)), rule.TickSize)
		} else {
			limitPrice = market.FloorStep(bt.BidPrice.Mul(decimal.NewFromInt(1).Sub(slipRatio)), rule.TickSize)
		}
		if !limitPrice.IsPositive() {
			return decimal.Zero, decimal.Zero, decimal.Zero, 1, fmt.Errorf("限价计算结果无效")
		}
	}

	var notional decimal.Decimal
	if marketType == "FUTURES" {
		lev = st.Execution.Leverage
		if lev <= 0 {
			lev = 1
		}
		if rule.MaxLeverage > 0 && lev > rule.MaxLeverage {
			lev = rule.MaxLeverage
		}
		if overrideMaxLev > 0 && lev > overrideMaxLev {
			lev = overrideMaxLev
		}
		marginUsed = st.Execution.MarginUSDT
		if customMarginUSDT.IsPositive() {
			marginUsed = customMarginUSDT
		}
		notional = marginUsed.Mul(decimal.NewFromInt(int64(lev)))
	} else {
		lev = 1
		marginUsed = st.Execution.SpotAmountUSDT
		if !marginUsed.IsPositive() {
			marginUsed = st.Execution.MarginUSDT
		}
		if customMarginUSDT.IsPositive() {
			marginUsed = customMarginUSDT
		}
		notional = marginUsed
	}

	qty = market.FloorStep(notional.Div(limitPrice), rule.StepSize)
	if !qty.IsPositive() || (rule.MinQty.IsPositive() && qty.LessThan(rule.MinQty)) {
		return decimal.Zero, decimal.Zero, decimal.Zero, lev, fmt.Errorf("计算下单数量 %s 低于最小下单量 %s", qty.String(), rule.MinQty.String())
	}
	if rule.MinNotional.IsPositive() && qty.Mul(limitPrice).LessThan(rule.MinNotional) {
		return decimal.Zero, decimal.Zero, decimal.Zero, lev, fmt.Errorf("下单名义价值低于币安最小名义限制 %s USDT", rule.MinNotional.String())
	}
	return limitPrice, qty, marginUsed, lev, nil
}

func (e *Engine) executeAccountEntry(
	ctx context.Context,
	traceID string,
	tr *accountTrader,
	st domain.Strategy,
	ev domain.NormalizedEvent,
	rule domain.SymbolRule,
	marketType, side string,
	bt domain.BookTicker,
	refPrice decimal.Decimal,
	t1Mono, t4Mono time.Time,
	trace domain.TimingTrace,
	phoneOnce *sync.Once,
) {
	defer e.recoverPanic("单账户开仓执行")
	accCfg := tr.snapshotConfig()
	defer e.releaseOpeningSymbol(accCfg.ID, rule.Symbol)

	// 若刚添加新账户或新上合约尚未完成该交易对的后台杠杆预同步，即时补齐一次同步（稳态命中内存仅 ~20ns 零网络开销）
	overrideMaxLev := 0
	if marketType == "FUTURES" {
		targetLev := st.Execution.Leverage
		if targetLev <= 0 {
			targetLev = 1
		}
		if rule.MaxLeverage > 0 && targetLev > rule.MaxLeverage {
			targetLev = rule.MaxLeverage
		}
		mType := st.Execution.MarginType
		if mType == "" {
			mType = "CROSSED"
		}
		if !tr.isFuturesConfigSynced(rule.Symbol, targetLev, mType) {
			sCtx, sCancel := context.WithTimeout(ctx, 1800*time.Millisecond)
			appliedLev, maxAllowedLev, err := tr.rest.SyncSymbolLeverageAndMargin(sCtx, rule.Symbol, targetLev, mType)
			sCancel()
			if err != nil || appliedLev <= 0 {
				// 失败关闭：杠杆/全仓模式同步未确认时绝不盲目发单，防止以币安默认 20x 误开仓
				e.log.Error("风控", traceID, "[账户:%s] %s 合约杠杆(%dx)/模式(%s)同步失败，风控拦截禁止发单: %v",
					accCfg.Name, rule.Symbol, targetLev, mType, err)
				e.notifier.SendTelegramAsync("ALERT", fmt.Sprintf("🚫 [账户:%s] [%s] 合约杠杆/模式同步失败，已拦截发单防默认高杠杆开仓：%v",
					accCfg.Name, rule.Symbol, err))
				return
			}
			tr.markFuturesConfigSynced(rule.Symbol, appliedLev, mType)
			e.symbols.RecordSyncedConfig(rule.Symbol, appliedLev, maxAllowedLev, mType)
			overrideMaxLev = appliedLev
		}
	}

	limitPrice, qty, marginUsed, lev, calcErr := e.calcOrderParams(st, accCfg.CustomMarginUSDT, overrideMaxLev, rule, marketType, side, bt)
	if calcErr != nil {
		e.log.Warn("风控", traceID, "[账户:%s] 计算下单参数失败：%v", accCfg.Name, calcErr)
		return
	}

	// 唯一同步写：按 (account_id, event_uid, strategy_id) 落库 order_intents 防崩溃重开 (T5, DEC-11)
	tSaveStart := time.Now()
	intentID := uuid.NewString()
	clientOrderID := "bnx_" + strings.ReplaceAll(intentID[:18], "-", "")
	intent := domain.OrderIntent{
		IntentID:          intentID,
		AccountID:         accCfg.ID,
		AccountName:       accCfg.Name,
		ClientOrderID:     clientOrderID,
		EventUID:          ev.EventUID,
		StrategyID:        st.ID,
		Symbol:            rule.Symbol,
		MarketType:        marketType,
		Side:              side,
		PlannedMarginUSDT: marginUsed,
		Leverage:          lev,
		State:             domain.OrderCreated,
		CreatedAtMs:       time.Now().UTC().UnixMilli(),
	}
	if err := e.store.SaveOrderIntentSync(ctx, intent); err != nil {
		e.log.Warn("风控", traceID, "[账户:%s] 并发幂等锁拦截重复开仓", accCfg.Name)
		return
	}
	t5Mono := time.Now()
	trace.T5IntentSavedMs = t5Mono.UTC().UnixMilli()
	trace.IntentSaveUs = t5Mono.Sub(tSaveStart).Microseconds()
	_ = t4Mono

	orderSide := "BUY"
	if intent.Side == "SHORT" {
		orderSide = "SELL"
	}
	entryOrderType := normalizeEntryOrderType(st.Execution.OrderType)
	params := map[string]any{
		"symbol":           rule.Symbol,
		"side":             orderSide,
		"quantity":         qty.String(),
		"newClientOrderId": intent.ClientOrderID,
		"newOrderRespType": "RESULT",
	}
	if entryOrderType == "MARKET" {
		params["type"] = "MARKET"
	} else {
		params["type"] = "LIMIT"
		params["timeInForce"] = "IOC"
		params["price"] = limitPrice.String()
	}
	if intent.MarketType == "FUTURES" {
		if tr.dualSidePosition.Load() {
			params["positionSide"] = intent.Side
		} else {
			params["positionSide"] = "BOTH"
		}
	}

	// 发单前先预登记 ClientOrderID，防止极速撮合时 UserStream 成交/手续费推送早于下单响应到达而丢失
	e.posMu.Lock()
	e.pendingEntries[intent.ClientOrderID] = nil
	e.posMu.Unlock()

	e.store.UpdateOrderIntentState(intent.IntentID, domain.OrderSubmitted)
	t6Mono := time.Now()
	trace.T6OrderSentMs = t6Mono.UTC().UnixMilli()
	trace.OrderPrepSendUs = t6Mono.Sub(t5Mono).Microseconds()
	trace.InternalTotalMs = float64(t6Mono.Sub(t1Mono).Microseconds()) / 1000.0

	if entryOrderType == "MARKET" {
		e.log.Info("下单", traceID, "[账户:%s] [%s] 发送 %s %s 市价单(MARKET)：方向=%s 保证金=%sU 杠杆=%dx 参考价=%s 数量=%s (内部总耗时 %.2fms)",
			accCfg.Name, st.Name, intent.MarketType, rule.Symbol, intent.Side, intent.PlannedMarginUSDT.String(), intent.Leverage,
			limitPrice.String(), qty.String(), trace.InternalTotalMs)
	} else {
		e.log.Info("下单", traceID, "[账户:%s] [%s] 发送 %s %s IOC 限价单：方向=%s 保证金=%sU 杠杆=%dx 限价=%s 数量=%s (内部总耗时 %.2fms)",
			accCfg.Name, st.Name, intent.MarketType, rule.Symbol, intent.Side, intent.PlannedMarginUSDT.String(), intent.Leverage,
			limitPrice.String(), qty.String(), trace.InternalTotalMs)
	}

	callCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	resp, err := tr.wsTrade.PlaceOrder(callCtx, intent.MarketType, params)
	cancel()

	t7Mono := time.Now()
	trace.T7OrderAckMs = t7Mono.UTC().UnixMilli()
	trace.ExchangeAckMs = float64(t7Mono.Sub(t6Mono).Microseconds()) / 1000.0

	if err != nil {
		if exchange.IsExplicitReject(err) {
			e.posMu.Lock()
			delete(e.pendingEntries, intent.ClientOrderID)
			e.posMu.Unlock()
			e.store.UpdateOrderIntentState(intent.IntentID, domain.OrderRejected)
			e.log.Error("下单", traceID, "[账户:%s] %s 开仓单被币安明确拒绝（未成交）: %v", accCfg.Name, rule.Symbol, err)
			e.notifier.SendTelegramAsync("ALERT", fmt.Sprintf("❌ [账户:%s] [%s] 开仓单被交易所拒绝：%v", accCfg.Name, rule.Symbol, err))
			return
		}
		// 若为网络/超时未知状态，进入 UNKNOWN 并对账，绝不盲目重发或切现货
		e.store.UpdateOrderIntentState(intent.IntentID, domain.OrderUnknown)
		e.log.Error("下单", traceID, "[账户:%s] %s 下单响应异常或超时，进入 UNKNOWN 状态等待对账 (%v)", accCfg.Name, rule.Symbol, err)
		e.reconcileUnknownEntry(ctx, traceID, tr, st, ev, rule, intent, refPrice, trace, phoneOnce)
		return
	}

	e.finalizeEntryResponse(ctx, traceID, tr, st, ev, rule, intent, resp, refPrice, trace, phoneOnce)
}

func (e *Engine) reconcileUnknownEntry(
	ctx context.Context,
	traceID string,
	tr *accountTrader,
	st domain.Strategy,
	ev domain.NormalizedEvent,
	rule domain.SymbolRule,
	intent domain.OrderIntent,
	refPrice decimal.Decimal,
	trace domain.TimingTrace,
	phoneOnce *sync.Once,
) {
	accName := tr.snapshotConfig().Name
	time.Sleep(800 * time.Millisecond)
	qCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	resp, err := tr.rest.QueryOrder(qCtx, intent.MarketType, rule.Symbol, intent.ClientOrderID)
	if err != nil {
		if exchange.IsOrderNotFound(err) {
			e.posMu.Lock()
			delete(e.pendingEntries, intent.ClientOrderID)
			e.posMu.Unlock()
			e.store.UpdateOrderIntentState(intent.IntentID, domain.OrderRejected)
			e.log.Warn("下单", traceID, "[账户:%s] %s 对账确认交易所查无此单（未送达），标记 REJECTED", accName, rule.Symbol)
			return
		}
		// 若 REST 对账也暂时失败，检查预缓存的 UserStream 是否已经收到真实成交事件，若有则直接救回托管！
		if synth, ok := e.synthesizeEntryFromBufferedStream(intent); ok {
			e.log.Info("下单", traceID, "[账户:%s] %s REST 对账超时，但已由预缓存用户数据流确认成交(数量=%s)，立即恢复托管",
				accName, rule.Symbol, synth.ExecutedQty.String())
			e.finalizeEntryResponse(ctx, traceID, tr, st, ev, rule, intent, synth, refPrice, trace, phoneOnce)
			return
		}
		e.posMu.Lock()
		delete(e.pendingEntries, intent.ClientOrderID)
		e.posMu.Unlock()
		e.log.Error("下单", traceID, "[账户:%s] %s UNKNOWN 订单对账查询失败（保留 UNKNOWN 待重启/人工核对）: %v", accName, rule.Symbol, err)
		e.notifier.SendTelegramAsync("ALERT", fmt.Sprintf("⚠️ [账户:%s] [%s] 订单状态未知且对账失败：%v，请立即检查币安账户！", accName, rule.Symbol, err))
		return
	}
	e.log.Info("下单", traceID, "[账户:%s] %s 对账成功：真实状态=%s 已成交=%s", accName, rule.Symbol, resp.Status, resp.ExecutedQty.String())
	e.finalizeEntryResponse(ctx, traceID, tr, st, ev, rule, intent, resp, refPrice, trace, phoneOnce)
}

func (e *Engine) synthesizeEntryFromBufferedStream(intent domain.OrderIntent) (exchange.OrderResponse, bool) {
	e.posMu.RLock()
	events := append([]exchange.UserStreamEvent(nil), e.pendingEntries[intent.ClientOrderID]...)
	e.posMu.RUnlock()
	if len(events) == 0 {
		return exchange.OrderResponse{}, false
	}
	var best exchange.OrderResponse
	best.ClientOrderID = intent.ClientOrderID
	best.Symbol = intent.Symbol
	totalNotional := decimal.Zero
	totalFilled := decimal.Zero
	for _, uev := range events {
		if uev.OrderID != "" {
			best.OrderID = uev.OrderID
		}
		if uev.OrderStatus != "" {
			best.Status = uev.OrderStatus
		}
		if uev.ExecutedQty.GreaterThan(best.ExecutedQty) {
			best.ExecutedQty = uev.ExecutedQty
		}
		if uev.AvgPrice.IsPositive() {
			best.AvgPrice = uev.AvgPrice
		}
		if uev.LastFilledQty.IsPositive() && uev.LastFilledPrice.IsPositive() {
			totalFilled = totalFilled.Add(uev.LastFilledQty)
			totalNotional = totalNotional.Add(uev.LastFilledQty.Mul(uev.LastFilledPrice))
		}
	}
	if !best.AvgPrice.IsPositive() && totalFilled.IsPositive() {
		best.AvgPrice = totalNotional.Div(totalFilled)
	}
	if best.Status == "" {
		best.Status = string(domain.OrderFilled)
	}
	return best, best.ExecutedQty.IsPositive()
}

// resolveEntryAvgPriceFromBuffered 从已缓冲的开仓 UserStream 成交事件中提取币安真实成交均价：
// 优先取累计成交量最大的事件所带 AvgPrice (o.ap)，其次按唯一 TradeID 计算加权成交均价；
// complete 表示缓冲事件累计成交量是否已覆盖 expectedQty（未覆盖完时仍允许后续 FILLED 事件校准最终均价）。
func resolveEntryAvgPriceFromBuffered(buffered []exchange.UserStreamEvent, expectedQty decimal.Decimal) (decimal.Decimal, bool) {
	bestAvg := decimal.Zero
	bestCumQty := decimal.Zero
	totalNotional := decimal.Zero
	totalQty := decimal.Zero
	hasFilledStatus := false
	seenTrade := make(map[string]bool, len(buffered))

	for _, bev := range buffered {
		if bev.OrderStatus == "FILLED" {
			hasFilledStatus = true
		}
		if bev.AvgPrice.IsPositive() {
			if !bestAvg.IsPositive() || bev.ExecutedQty.GreaterThanOrEqual(bestCumQty) {
				bestAvg = bev.AvgPrice
				bestCumQty = bev.ExecutedQty
			}
		}
		if !bev.LastFilledQty.IsPositive() || !bev.LastFilledPrice.IsPositive() {
			continue
		}
		if bev.TradeID != "" {
			if seenTrade[bev.TradeID] {
				continue
			}
			seenTrade[bev.TradeID] = true
		}
		totalQty = totalQty.Add(bev.LastFilledQty)
		totalNotional = totalNotional.Add(bev.LastFilledQty.Mul(bev.LastFilledPrice))
	}
	if bestAvg.IsPositive() {
		complete := hasFilledStatus || (expectedQty.IsPositive() && bestCumQty.GreaterThanOrEqual(expectedQty))
		return bestAvg, complete
	}
	if totalQty.IsPositive() {
		complete := hasFilledStatus || (expectedQty.IsPositive() && totalQty.GreaterThanOrEqual(expectedQty))
		return totalNotional.Div(totalQty).Round(10), complete
	}
	return decimal.Zero, false
}

func (e *Engine) finalizeEntryResponse(
	ctx context.Context,
	traceID string,
	tr *accountTrader,
	st domain.Strategy,
	ev domain.NormalizedEvent,
	rule domain.SymbolRule,
	intent domain.OrderIntent,
	resp exchange.OrderResponse,
	refPrice decimal.Decimal,
	trace domain.TimingTrace,
	phoneOnce *sync.Once,
) {
	accCfg := tr.snapshotConfig()
	finalState := domain.OrderState(resp.Status)
	e.store.UpdateOrderIntentState(intent.IntentID, finalState)

	// 4.4 终态铁律：无论 FILLED / EXPIRED / EXPIRED_IN_MATCH / CANCELED，只要 executedQty > 0 就必须托管仓位
	if !resp.ExecutedQty.IsPositive() {
		e.posMu.Lock()
		delete(e.pendingEntries, intent.ClientOrderID)
		e.posMu.Unlock()
		e.log.Warn("成交", traceID, "[账户:%s] %s 开仓单终态=%s，实际成交为 0（未接盘或滑点保护拦截），未建仓", accCfg.Name, rule.Symbol, resp.Status)
		return
	}

	var posRiskEntry, posRiskLiq decimal.Decimal
	if intent.MarketType == "FUTURES" && tr != nil && tr.rest != nil {
		if _, ep, liq, _, err := tr.rest.FetchFuturesPositionRisk(ctx, rule.Symbol, intent.Side); err == nil {
			if ep.IsPositive() {
				posRiskEntry = ep
			}
			if liq.IsPositive() {
				posRiskLiq = liq
			}
		}
	}

	nowMs := time.Now().UTC().UnixMilli()
	trace.T8FirstFillMs = nowMs
	trace.T9ConfirmedMs = nowMs

	marginType := st.Execution.MarginType
	if intent.MarketType == "SPOT" {
		marginType = "SPOT"
	}
	snapCopy := st
	pos := &domain.Position{
		ID:               uuid.NewString(),
		AccountID:        accCfg.ID,
		AccountName:      accCfg.Name,
		IntentID:         intent.IntentID,
		BinanceOrderID:   resp.OrderID,
		StrategyID:       st.ID,
		StrategyName:     st.Name,
		StrategySnapshot: &snapCopy,
		EventUID:         ev.EventUID,
		Symbol:           rule.Symbol,
		BaseAsset:        rule.BaseAsset,
		MarketType:       intent.MarketType,
		Side:             intent.Side,
		MarginType:       marginType,
		MarginUSDT:       intent.PlannedMarginUSDT,
		Leverage:         intent.Leverage,
		EntryQty:         resp.ExecutedQty,
		RemainingQty:     resp.ExecutedQty,
		LiquidationPrice: posRiskLiq,
		OrderState:       finalState,
		Status:           "OPEN",
		OpenedAtMs:       nowMs,
		Timing:           trace,
	}

	e.posMu.Lock()
	buffered := e.pendingEntries[intent.ClientOrderID]
	delete(e.pendingEntries, intent.ClientOrderID)
	seenBufferedTrade := make(map[string]bool, len(buffered))
	for _, bev := range buffered {
		if !bev.LastFilledQty.IsPositive() {
			continue
		}
		tid := bev.TradeID
		if tid != "" && seenBufferedTrade[tid] {
			continue
		}
		if tid != "" {
			seenBufferedTrade[tid] = true
		}
		if bev.Commission.IsPositive() && strings.EqualFold(bev.CommissionAsset, "USDT") {
			pos.FeeUSDT = pos.FeeUSDT.Add(bev.Commission)
		}
	}

	// 真实成交均价优先级（修复币安合约 MARKET 同步回包 avgPrice="0" 导致滑点=0%、止盈价偏低与盈亏虚高）：
	// 1) 下单响应自带 resp.AvgPrice；
	// 2) 同毫秒已完整到达的本单 UserStream 成交均价（精确单笔隔离）；
	// 3) 刚才同步查到的 /fapi/v2/positionRisk entryPrice（0 额外延迟）；
	// 4) 部分到达的缓冲均价或 refPrice 兜底，并标记 needLateBackfill 待最终 FILLED 用户流回报校准。
	avgPrice := resp.AvgPrice
	needLateBackfill := false
	if !avgPrice.IsPositive() {
		bufAvg, bufComplete := resolveEntryAvgPriceFromBuffered(buffered, resp.ExecutedQty)
		if bufAvg.IsPositive() && bufComplete {
			avgPrice = bufAvg
		} else if posRiskEntry.IsPositive() {
			avgPrice = posRiskEntry
		} else if bufAvg.IsPositive() {
			avgPrice = bufAvg
			needLateBackfill = true
		} else {
			avgPrice = refPrice
			needLateBackfill = true
		}
	}
	slipPct := decimal.Zero
	if refPrice.IsPositive() && avgPrice.IsPositive() {
		slipPct = avgPrice.Sub(refPrice).Abs().Div(refPrice).Mul(decimal.NewFromInt(100))
	}
	pos.EntryPrice = avgPrice
	pos.MarkPrice = avgPrice
	pos.SlippagePct = slipPct

	e.openPos[pos.ID] = pos
	if intent.ClientOrderID != "" {
		e.entryByCID[intent.ClientOrderID] = pos.ID
	}
	if needLateBackfill {
		e.entryPriceFallback[pos.ID] = refPrice
	}
	e.persistedHWM[pos.ID] = decimal.Zero
	posSnap := clonePosition(pos)
	e.posMu.Unlock()

	_ = e.store.UpsertPositionSync(&posSnap)
	// 将提前到达的开仓成交明细归并落库
	for _, bev := range buffered {
		if !bev.LastFilledQty.IsPositive() {
			continue
		}
		fillTs := bev.EventTimeMs
		if fillTs <= 0 {
			fillTs = nowMs
		}
		_, _ = e.store.InsertOrderFillSync(domain.OrderFill{
			ID:              uuid.NewString(),
			PositionID:      posSnap.ID,
			ClientOrderID:   bev.ClientOrderID,
			BinanceTradeID:  bev.TradeID,
			Price:           bev.LastFilledPrice,
			Qty:             bev.LastFilledQty,
			RealizedPnL:     decimal.Zero,
			Commission:      bev.Commission,
			CommissionAsset: bev.CommissionAsset,
			IsExit:          false,
			FilledAtMs:      fillTs,
		})
	}

	e.log.Info("成交", traceID, "[账户:%s] %s %s 开仓成功！终态=%s 均价=%s 数量=%s 滑点=%s%% 交易所响应=%.2fms",
		accCfg.Name, rule.Symbol, intent.Side, resp.Status, avgPrice.String(), resp.ExecutedQty.String(), slipPct.StringFixed(3), trace.ExchangeAckMs)

	// 并行挂出该账户独立的方案一分批止盈单
	e.placeTakeProfitTiers(ctx, traceID, tr, posSnap.ID, rule)

	// 异步触发 Telegram + FlashDuty 电话告警（25秒自动 Ok，同一信号多账户只拨打一次电话）
	e.notifier.SendTelegramAsync("OPEN", fmt.Sprintf("🚀 [账户:%s] [%s] 已开%s %s (%s)\n策略: %s\n均价: %s | 数量: %s | 杠杆: %dx\n内部耗时: %.2fms | 交易所响应: %.2fms",
		accCfg.Name, ev.Venue, intent.Side, rule.Symbol, intent.MarketType, st.Name, avgPrice.String(), resp.ExecutedQty.String(), intent.Leverage, trace.InternalTotalMs, trace.ExchangeAckMs))

	if phoneOnce != nil {
		phoneOnce.Do(func() {
			e.notifier.TriggerFlashDutyCallAsync(traceID,
				fmt.Sprintf("%s %s %s 已开仓", rule.Symbol, intent.Side, intent.MarketType),
				fmt.Sprintf("账户:%s 策略:%s 均价:%s 数量:%s 保证金:%sU", accCfg.Name, st.Name, avgPrice.String(), resp.ExecutedQty.String(), intent.PlannedMarginUSDT.String()))
		})
	}

	go func() {
		e.refreshAccountBalance(context.Background(), tr)
		e.emitUpdate("accounts", e.AccountStatuses())
	}()
	e.posMu.RLock()
	if cur := e.openPos[posSnap.ID]; cur != nil {
		latest := clonePosition(cur)
		e.posMu.RUnlock()
		e.emitUpdate("position", &latest)
	} else {
		e.posMu.RUnlock()
		e.emitUpdate("position", &posSnap)
	}
}

// placeTakeProfitTiers 按方案一（价格变动比例）在所属账户并行挂出交易所原生 LIMIT 分批止盈单（全链路仅通过锁内值快照访问持仓，零共享指针裸读）。
func (e *Engine) placeTakeProfitTiers(ctx context.Context, traceID string, tr *accountTrader, posID string, rule domain.SymbolRule) {
	e.posMu.RLock()
	live := e.openPos[posID]
	if live == nil {
		e.posMu.RUnlock()
		return
	}
	posSnap := clonePosition(live)
	e.posMu.RUnlock()

	if posSnap.StrategySnapshot == nil || len(posSnap.StrategySnapshot.TakeProfitTiers) == 0 {
		return
	}
	tiers := posSnap.StrategySnapshot.TakeProfitTiers
	totalQty := posSnap.EntryQty
	// 现货买入预留 0.15% 手续费余量防因扣币手续费导致最后卖单余额不足
	if posSnap.MarketType == "SPOT" {
		totalQty = market.FloorStep(totalQty.Mul(decimal.NewFromFloat(0.9985)), rule.StepSize)
	}
	if !totalQty.IsPositive() {
		return
	}

	hundred := decimal.NewFromInt(100)
	allocated := decimal.Zero
	exitOrders := make([]domain.ExitOrder, 0, len(tiers))

	for i, tier := range tiers {
		var tierQty decimal.Decimal
		if i == len(tiers)-1 {
			tierQty = market.FloorStep(totalQty.Sub(allocated), rule.StepSize)
		} else {
			tierQty = market.FloorStep(totalQty.Mul(tier.ClosePct).Div(hundred), rule.StepSize)
			allocated = allocated.Add(tierQty)
		}
		if !tierQty.IsPositive() || (rule.MinQty.IsPositive() && tierQty.LessThan(rule.MinQty)) {
			continue
		}

		// 方案一：价格变动比例公式（多空对称）
		ratio := tier.ProfitPct.Div(hundred)
		var targetPrice decimal.Decimal
		if posSnap.Side == "LONG" {
			targetPrice = market.CeilStep(posSnap.EntryPrice.Mul(decimal.NewFromInt(1).Add(ratio)), rule.TickSize)
		} else {
			targetPrice = market.FloorStep(posSnap.EntryPrice.Mul(decimal.NewFromInt(1).Sub(ratio)), rule.TickSize)
		}

		if rule.MinNotional.IsPositive() && tierQty.Mul(targetPrice).LessThan(rule.MinNotional) {
			e.log.Warn("成交", traceID, "[账户:%s] %s 第%d档止盈单名义价值不足最小限制(%sU)，跳过该档", posSnap.AccountName, posSnap.Symbol, i+1, rule.MinNotional.String())
			continue
		}

		cid := fmt.Sprintf("tp%d_%s", i+1, strings.ReplaceAll(uuid.NewString()[:16], "-", ""))
		eo := domain.ExitOrder{
			ID:               uuid.NewString(),
			PositionID:       posSnap.ID,
			TierIndex:        i + 1,
			TriggerProfitPct: tier.ProfitPct,
			CloseRatioPct:    tier.ClosePct,
			TargetPrice:      targetPrice,
			OrderQty:         tierQty,
			FilledQty:        decimal.Zero,
			ClientOrderID:    cid,
			OrderType:        "TP_LIMIT",
			Status:           "PENDING",
			UpdatedAtMs:      time.Now().UTC().UnixMilli(),
		}
		exitOrders = append(exitOrders, eo)
	}

	// 先在发单前挂载 ExitOrders 并注册 exitByCID，防止极速插针瞬间 UserStream 早于 RPC 返回导致漏算止盈
	e.posMu.Lock()
	if cur := e.openPos[posID]; cur != nil {
		cur.ExitOrders = make([]domain.ExitOrder, len(exitOrders))
		copy(cur.ExitOrders, exitOrders)
		for _, eo := range exitOrders {
			e.exitByCID[eo.ClientOrderID] = posID
		}
	}
	e.posMu.Unlock()

	var wg sync.WaitGroup
	closeSide := "SELL"
	if posSnap.Side == "SHORT" {
		closeSide = "BUY"
	}

	for idx := range exitOrders {
		wg.Add(1)
		go func(i int, reqOrder domain.ExitOrder) {
			defer wg.Done()

			p := map[string]any{
				"symbol":           posSnap.Symbol,
				"side":             closeSide,
				"type":             "LIMIT",
				"timeInForce":      "GTC",
				"quantity":         reqOrder.OrderQty.String(),
				"price":            reqOrder.TargetPrice.String(),
				"newClientOrderId": reqOrder.ClientOrderID,
			}
			if posSnap.MarketType == "FUTURES" {
				if tr.dualSidePosition.Load() {
					p["positionSide"] = posSnap.Side
				} else {
					p["positionSide"] = "BOTH"
					p["reduceOnly"] = true
				}
			}

			cCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
			resp, err := tr.wsTrade.PlaceOrder(cCtx, posSnap.MarketType, p)
			cancel()

			nowUpdate := time.Now().UTC().UnixMilli()
			var eoCopy domain.ExitOrder
			hasCopy := false
			e.posMu.Lock()
			if cur := e.openPos[posID]; cur != nil && i < len(cur.ExitOrders) {
				eo := &cur.ExitOrders[i]
				eo.UpdatedAtMs = nowUpdate
				if err != nil {
					if eo.Status == "PENDING" {
						eo.Status = "FAILED"
					}
					eo.ErrorMsg = err.Error()
				} else {
					eo.BinanceOrderID = resp.OrderID
				}
				eoCopy = *eo
				hasCopy = true
			}
			e.posMu.Unlock()

			if err != nil {
				e.log.Error("成交", traceID, "[账户:%s] %s 第%d档止盈(+%s%%)挂单失败: %v", posSnap.AccountName, posSnap.Symbol, reqOrder.TierIndex, reqOrder.TriggerProfitPct.String(), err)
			} else {
				e.log.Info("成交", traceID, "[账户:%s] %s 第%d档止盈(+%s%%)挂单成功：价格=%s 数量=%s", posSnap.AccountName, posSnap.Symbol, reqOrder.TierIndex, reqOrder.TriggerProfitPct.String(), reqOrder.TargetPrice.String(), reqOrder.OrderQty.String())
			}
			if hasCopy {
				_ = e.store.UpsertExitOrderSync(&eoCopy)
			}
		}(idx, exitOrders[idx])
	}
	wg.Wait()

	var finalCopy *domain.Position
	e.posMu.Lock()
	if cur := e.openPos[posID]; cur != nil {
		cur.Timing.T10ExitPlacedMs = time.Now().UTC().UnixMilli()
		cp := clonePosition(cur)
		finalCopy = &cp
	}
	e.posMu.Unlock()
	if finalCopy != nil {
		_ = e.store.UpsertPositionSync(finalCopy)
		e.emitUpdate("position", finalCopy)
	}
}

// ========== 用户数据流实时成交同步 ==========

func (e *Engine) handleUserStreamEvent(accountID string, ev exchange.UserStreamEvent) {
	fillTs := ev.EventTimeMs
	if fillTs <= 0 {
		fillTs = time.Now().UTC().UnixMilli()
	}

	e.posMu.Lock()
	// 1. 若开仓响应尚未返回，先缓冲到预登记的 pendingEntries 中，待建仓或超时对账时无损归并
	if buf, waiting := e.pendingEntries[ev.ClientOrderID]; waiting {
		e.pendingEntries[ev.ClientOrderID] = append(buf, ev)
		e.posMu.Unlock()
		return
	}

	posID, isExit := e.exitByCID[ev.ClientOrderID]
	isEntry := false
	isClose := false
	if !isExit {
		if entryPosID, ok := e.entryByCID[ev.ClientOrderID]; ok {
			posID = entryPosID
			isEntry = true
		} else if closePosID, ok := e.closeByCID[ev.ClientOrderID]; ok {
			posID = closePosID
			isClose = true
		}
	}
	e.posMu.Unlock()

	if !isExit && !isEntry && !isClose {
		return
	}

	// 2. 市价强平单的用户流事件：仅幂等记录平仓手续费（数量与盈亏由 ForceClosePosition 统一扣减防双算）
	if isClose {
		if ev.LastFilledQty.IsPositive() && ev.Commission.IsPositive() {
			inserted, _ := e.store.InsertOrderFillSync(domain.OrderFill{
				ID:              uuid.NewString(),
				PositionID:      posID,
				ClientOrderID:   ev.ClientOrderID,
				BinanceTradeID:  "close_fee_" + ev.TradeID,
				Price:           ev.LastFilledPrice,
				Qty:             ev.LastFilledQty,
				RealizedPnL:     decimal.Zero,
				Commission:      ev.Commission,
				CommissionAsset: ev.CommissionAsset,
				IsExit:          true,
				FilledAtMs:      fillTs,
			})
			if inserted && strings.EqualFold(ev.CommissionAsset, "USDT") {
				var snap *domain.Position
				e.posMu.Lock()
				if cur := e.openPos[posID]; cur != nil {
					cur.FeeUSDT = cur.FeeUSDT.Add(ev.Commission)
					cp := clonePosition(cur)
					snap = &cp
				}
				e.posMu.Unlock()
				if snap != nil {
					_ = e.store.UpsertPositionSync(snap)
				}
			}
		}
		return
	}

	// 3. 开仓成交回报：幂等落库成交明细、累计开仓 USDT 手续费，并在开仓价曾回退为 refPrice 时补填真实成交均价
	if isEntry {
		if ev.LastFilledQty.IsPositive() {
			inserted, _ := e.store.InsertOrderFillSync(domain.OrderFill{
				ID:              uuid.NewString(),
				PositionID:      posID,
				ClientOrderID:   ev.ClientOrderID,
				BinanceTradeID:  ev.TradeID,
				Price:           ev.LastFilledPrice,
				Qty:             ev.LastFilledQty,
				RealizedPnL:     decimal.Zero,
				Commission:      ev.Commission,
				CommissionAsset: ev.CommissionAsset,
				IsExit:          false,
				FilledAtMs:      fillTs,
			})
			var snap *domain.Position
			e.posMu.Lock()
			if cur := e.openPos[posID]; cur != nil {
				changed := false
				if inserted && ev.Commission.IsPositive() && strings.EqualFold(ev.CommissionAsset, "USDT") {
					cur.FeeUSDT = cur.FeeUSDT.Add(ev.Commission)
					changed = true
				}
				if fallbackRef, pending := e.entryPriceFallback[posID]; pending && cur.RemainingQty.Equal(cur.EntryQty) {
					realAvg := ev.AvgPrice
					if !realAvg.IsPositive() {
						realAvg = ev.LastFilledPrice
					}
					if realAvg.IsPositive() {
						cur.EntryPrice = realAvg
						if fallbackRef.IsPositive() {
							cur.SlippagePct = realAvg.Sub(fallbackRef).Abs().Div(fallbackRef).Mul(decimal.NewFromInt(100))
						}
						if ev.OrderStatus == "FILLED" || (cur.EntryQty.IsPositive() && ev.ExecutedQty.GreaterThanOrEqual(cur.EntryQty)) {
							delete(e.entryPriceFallback, posID)
						}
						changed = true
					}
				}
				if changed {
					cp := clonePosition(cur)
					snap = &cp
				}
			}
			e.posMu.Unlock()
			if snap != nil {
				_ = e.store.UpsertPositionSync(snap)
				e.emitUpdate("position", snap)
			}
		}
		return
	}

	// 4. 分批止盈单成交回报：统一按累计成交量差额 (ev.ExecutedQty - eo.FilledQty) 扣减，与 REST 对账完全幂等不重复记账
	var eoToSave *domain.ExitOrder
	var fillToSave *domain.OrderFill
	var tpTierFilled int
	closedNow := false

	e.posMu.Lock()
	cur := e.openPos[posID]
	if cur == nil {
		e.posMu.Unlock()
		return
	}
	for i := range cur.ExitOrders {
		eo := &cur.ExitOrders[i]
		if eo.ClientOrderID != ev.ClientOrderID {
			continue
		}
		prevFilled := eo.FilledQty
		newCum := ev.ExecutedQty
		if !newCum.IsPositive() && ev.LastFilledQty.IsPositive() {
			newCum = prevFilled.Add(ev.LastFilledQty)
		}
		delta := newCum.Sub(prevFilled)
		if delta.IsPositive() {
			eo.FilledQty = newCum
			fillPrice := ev.LastFilledPrice
			if !fillPrice.IsPositive() {
				fillPrice = ev.AvgPrice
			}
			if !fillPrice.IsPositive() {
				fillPrice = eo.TargetPrice
			}
			pnlDelta := decimal.Zero
			if fillPrice.IsPositive() && cur.EntryPrice.IsPositive() {
				if cur.Side == "LONG" {
					pnlDelta = fillPrice.Sub(cur.EntryPrice).Mul(delta)
				} else {
					pnlDelta = cur.EntryPrice.Sub(fillPrice).Mul(delta)
				}
			}
			cur.RemainingQty = cur.RemainingQty.Sub(delta)
			if cur.RemainingQty.IsNegative() {
				cur.RemainingQty = decimal.Zero
			}
			cur.RealizedPnL = cur.RealizedPnL.Add(pnlDelta)
			if strings.EqualFold(ev.CommissionAsset, "USDT") {
				cur.FeeUSDT = cur.FeeUSDT.Add(ev.Commission)
			}
			tradeID := ev.TradeID
			if tradeID == "" {
				tradeID = "ws_tp_" + ev.ClientOrderID + "_" + newCum.String()
			}
			fillToSave = &domain.OrderFill{
				ID:              uuid.NewString(),
				PositionID:      posID,
				ClientOrderID:   ev.ClientOrderID,
				BinanceTradeID:  tradeID,
				Price:           fillPrice,
				Qty:             delta,
				RealizedPnL:     pnlDelta,
				Commission:      ev.Commission,
				CommissionAsset: ev.CommissionAsset,
				IsExit:          true,
				FilledAtMs:      fillTs,
			}
		}
		eo.Status = ev.OrderStatus
		eo.UpdatedAtMs = time.Now().UTC().UnixMilli()
		eoCopy := *eo
		eoToSave = &eoCopy
		if ev.OrderStatus == "FILLED" && delta.IsPositive() {
			tpTierFilled = eo.TierIndex
		}
		break
	}

	if !cur.RemainingQty.IsPositive() {
		cur.RemainingQty = decimal.Zero
		cur.Status = "CLOSED"
		cur.ClosedAtMs = time.Now().UTC().UnixMilli()
		e.cleanupClosedPositionMapsLocked(cur)
		delete(e.openPos, cur.ID)
		closedNow = true
	}
	posCopy := clonePosition(cur)
	e.posMu.Unlock()

	if fillToSave != nil {
		_, _ = e.store.InsertOrderFillSync(*fillToSave)
	}
	if eoToSave != nil {
		_ = e.store.UpsertExitOrderSync(eoToSave)
	}
	if tpTierFilled > 0 {
		e.log.Info("成交", "", "[账户:%s] %s 第%d档止盈已完全成交！成交量=%s 当前已实现盈亏=%s U",
			posCopy.AccountName, posCopy.Symbol, tpTierFilled, ev.ExecutedQty.String(), posCopy.RealizedPnL.StringFixed(2))
		e.notifier.SendTelegramAsync("TP", fmt.Sprintf("✅ [账户:%s] [%s] 第%d档止盈成交！\n数量: %s | 累计已实现盈亏: %s U",
			posCopy.AccountName, posCopy.Symbol, tpTierFilled, ev.ExecutedQty.String(), posCopy.RealizedPnL.StringFixed(2)))
	}
	_ = e.store.UpsertPositionSync(&posCopy)
	if closedNow {
		e.notifier.SendTelegramAsync("CLOSE", fmt.Sprintf("🏁 [账户:%s] [%s] 仓位已全部平仓\n净已实现盈亏: %s U",
			posCopy.AccountName, posCopy.Symbol, posCopy.RealizedPnL.Sub(posCopy.FeeUSDT).StringFixed(2)))
		if tr := e.getTrader(accountID); tr != nil {
			go func() {
				e.refreshAccountBalance(context.Background(), tr)
				e.emitUpdate("accounts", e.AccountStatuses())
			}()
		}
	}
	e.emitUpdate("position", &posCopy)
}

// ========== 止损 / 移动止盈 / 超时强平 监控守护循环 ==========

func (e *Engine) positionGuardLoop(ctx context.Context) {
	defer e.recoverPanic("持仓守护")
	ticker := time.NewTicker(250 * time.Millisecond)
	defer ticker.Stop()
	// 仅在存在在途持仓时每 15 秒轻对账币安真实仓位，自动归档在币安 App/网页手动平掉的仓位（无持仓时 0 请求）
	syncTicker := time.NewTicker(15 * time.Second)
	defer syncTicker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			e.checkAllOpenPositions(ctx)
		case <-syncTicker.C:
			if e.extSyncBusy.CompareAndSwap(false, true) {
				go func() {
					defer e.extSyncBusy.Store(false)
					defer e.recoverPanic("在途持仓外部平仓同步")
					e.syncExternalClosedPositions(ctx)
				}()
			}
		}
	}
}

// cleanupClosedPositionMapsLocked 在持仓进入 CLOSED 并从 openPos 移除时，顺带回收关联索引防止长期运行内存累积（调用方须持有 posMu 写锁）。
func (e *Engine) cleanupClosedPositionMapsLocked(pos *domain.Position) {
	if pos == nil {
		return
	}
	delete(e.persistedHWM, pos.ID)
	delete(e.entryPriceFallback, pos.ID)
	for cid, pid := range e.entryByCID {
		if pid == pos.ID {
			delete(e.entryByCID, cid)
		}
	}
	if pos.CloseClientOrderID != "" {
		delete(e.closeByCID, pos.CloseClientOrderID)
		delete(e.closeFilled, pos.CloseClientOrderID)
	}
	for _, eo := range pos.ExitOrders {
		if eo.ClientOrderID != "" {
			delete(e.exitByCID, eo.ClientOrderID)
		}
	}
}

// syncExternalClosedPositions 定期核对在途 OPEN 持仓与币安真实持仓/余额，
// 若操作员在币安 App/网页手动平仓或减仓（或 WS 闪断漏收止盈回报），自动核实止盈单、同步状态并归档。
func (e *Engine) syncExternalClosedPositions(ctx context.Context) {
	nowMs := time.Now().UTC().UnixMilli()
	e.posMu.RLock()
	snaps := make([]domain.Position, 0, len(e.openPos))
	needFutAccs := make(map[string]bool)
	needSpotAccs := make(map[string]bool)
	for _, p := range e.openPos {
		// 仅核对已开仓超过 10 秒的 OPEN 持仓，避免与刚开仓或正在强平的订单竞态
		if p.Status != "OPEN" || nowMs-p.OpenedAtMs < 10_000 {
			continue
		}
		cp := clonePosition(p)
		snaps = append(snaps, cp)
		if cp.MarketType == "SPOT" {
			needSpotAccs[cp.AccountID] = true
		} else {
			needFutAccs[cp.AccountID] = true
		}
	}
	e.posMu.RUnlock()

	if len(snaps) == 0 {
		return
	}

	futByAcc := make(map[string][]exchange.FuturesPositionItem, len(needFutAccs))
	for accID := range needFutAccs {
		tr := e.getTrader(accID)
		if tr == nil {
			continue
		}
		qCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
		items, err := tr.rest.FetchAllActiveFuturesPositions(qCtx)
		cancel()
		if err != nil {
			continue
		}
		futByAcc[accID] = items
	}

	spotByAcc := make(map[string]map[string]exchange.SpotAssetBalance, len(needSpotAccs))
	for accID := range needSpotAccs {
		tr := e.getTrader(accID)
		if tr == nil {
			continue
		}
		qCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
		bals, err := tr.rest.FetchSpotAssetBalances(qCtx)
		cancel()
		if err != nil {
			continue
		}
		spotByAcc[accID] = bals
	}

	for _, ps := range snaps {
		tr := e.getTrader(ps.AccountID)
		if tr == nil {
			continue
		}
		var actualQty decimal.Decimal
		checked := false

		if ps.MarketType == "FUTURES" {
			items, ok := futByAcc[ps.AccountID]
			if !ok {
				continue
			}
			checked = true
			for _, fp := range items {
				if !strings.EqualFold(fp.Symbol, ps.Symbol) {
					continue
				}
				if fp.PositionSide == "LONG" || fp.PositionSide == "SHORT" {
					if fp.PositionSide == ps.Side {
						actualQty = actualQty.Add(fp.PositionAmt.Abs())
					}
				} else {
					if (ps.Side == "LONG" && fp.PositionAmt.IsPositive()) ||
						(ps.Side == "SHORT" && fp.PositionAmt.IsNegative()) {
						actualQty = actualQty.Add(fp.PositionAmt.Abs())
					}
				}
			}
		} else {
			bals, ok := spotByAcc[ps.AccountID]
			if !ok {
				continue
			}
			checked = true
			baseAsset := strings.ToUpper(strings.TrimSpace(ps.BaseAsset))
			if baseAsset == "" {
				baseAsset = strings.TrimSuffix(strings.ToUpper(ps.Symbol), "USDT")
			}
			if bal, exists := bals[baseAsset]; exists {
				actualQty = bal.Total
			}
			if r, hasRule := e.symbols.ResolveSpot(baseAsset); hasRule && r.StepSize.IsPositive() {
				actualQty = market.FloorStep(actualQty, r.StepSize)
			}
		}

		if !checked {
			continue
		}

		minThreshold := decimal.Zero
		if ps.MarketType == "SPOT" {
			baseAsset := strings.ToUpper(strings.TrimSpace(ps.BaseAsset))
			if baseAsset == "" {
				baseAsset = strings.TrimSuffix(strings.ToUpper(ps.Symbol), "USDT")
			}
			if r, ok := e.symbols.ResolveSpot(baseAsset); ok && r.MinQty.IsPositive() {
				minThreshold = r.MinQty
			}
		}

		isGone := !actualQty.IsPositive() || (minThreshold.IsPositive() && actualQty.LessThan(minThreshold))
		if isGone {
			// 先安全撤销并核实所有未完结止盈单：若其实是 WS 闪断期间止盈单成交，cancelAndReconcileExitOrders 会自动查单补齐真实盈亏！
			if err := e.cancelAndReconcileExitOrders(ctx, tr, ps.ID); err != nil {
				continue
			}

			var closedSnap *domain.Position
			wasTPFilled := false
			e.posMu.Lock()
			if live := e.openPos[ps.ID]; live != nil && live.Status == "OPEN" {
				if !live.RemainingQty.IsPositive() {
					wasTPFilled = true
				}
				live.RemainingQty = decimal.Zero
				live.Status = "CLOSED"
				live.CloseClientOrderID = ""
				live.ClosedAtMs = time.Now().UTC().UnixMilli()
				cp := clonePosition(live)
				closedSnap = &cp
				e.cleanupClosedPositionMapsLocked(live)
				delete(e.openPos, ps.ID)
			}
			e.posMu.Unlock()

			if closedSnap == nil {
				continue
			}
			_ = e.store.UpsertPositionSync(closedSnap)
			if wasTPFilled {
				e.log.Info("成交", "", "[账户:%s] 对账确认 %s %s 止盈单已全部成交完结，累计已实现盈亏=%s U",
					closedSnap.AccountName, closedSnap.Symbol, closedSnap.Side, closedSnap.RealizedPnL.StringFixed(2))
			} else {
				e.log.Info("成交", "", "[账户:%s] 检测到 %s %s 已在币安手动平仓，自动清理挂单并同步归档",
					closedSnap.AccountName, closedSnap.Symbol, closedSnap.Side)
			}
			go func(t *accountTrader) {
				e.refreshAccountBalance(context.Background(), t)
				e.emitUpdate("accounts", e.AccountStatuses())
			}(tr)
			e.emitUpdate("position", closedSnap)
			e.emitUpdate("positions_tick", e.OpenPositionsSnapshot())
		} else if actualQty.LessThan(ps.RemainingQty) {
			// 若仓位减少，先查一遍未完结止盈单看是否由某档止盈成交引起，再将剩余差额对齐
			for i, eo := range ps.ExitOrders {
				if eo.ClientOrderID == "" || (eo.Status != "PENDING" && eo.Status != "NEW" && eo.Status != "PARTIALLY_FILLED") {
					continue
				}
				qCtx, cancel := context.WithTimeout(ctx, 4*time.Second)
				qResp, qErr := tr.rest.QueryOrder(qCtx, ps.MarketType, ps.Symbol, eo.ClientOrderID)
				cancel()
				if qErr == nil {
					e.syncExitOrderFillDelta(ps.ID, i, qResp)
				}
			}
			var updatedSnap *domain.Position
			e.posMu.Lock()
			if live := e.openPos[ps.ID]; live != nil && live.Status == "OPEN" && actualQty.LessThan(live.RemainingQty) {
				live.RemainingQty = actualQty
				cp := clonePosition(live)
				updatedSnap = &cp
			}
			e.posMu.Unlock()
			if updatedSnap != nil {
				_ = e.store.UpsertPositionSync(updatedSnap)
				e.log.Info("成交", "", "[账户:%s] 检测到 %s %s 在币安被手动部分减仓，剩余数量同步为 %s",
					updatedSnap.AccountName, updatedSnap.Symbol, updatedSnap.Side, actualQty.String())
				e.emitUpdate("position", updatedSnap)
			}
		}
	}
}

func (e *Engine) checkAllOpenPositions(ctx context.Context) {
	_ = ctx
	// 严格在锁内复制值快照，绝不把 *domain.Position 指针带出锁外读取
	e.posMu.RLock()
	snaps := make([]domain.Position, 0, len(e.openPos))
	for _, p := range e.openPos {
		snaps = append(snaps, clonePosition(p))
	}
	e.posMu.RUnlock()

	if len(snaps) == 0 {
		return
	}

	nowMs := time.Now().UTC().UnixMilli()
	hundred := decimal.NewFromInt(100)

	for _, pos := range snaps {
		snap := pos.StrategySnapshot

		// 优先检查超时强平：不依赖实时盘口，即便行情 WS 断线也照常触发超时平仓保护（已在 CLOSING 中则不重复下发）
		if pos.Status == "OPEN" && snap != nil && snap.Exit.MaxHoldSeconds > 0 && nowMs-pos.OpenedAtMs >= int64(snap.Exit.MaxHoldSeconds)*1000 {
			reason := fmt.Sprintf("触发最长持仓超时平仓 (%d 秒)", snap.Exit.MaxHoldSeconds)
			go e.ForceClosePosition(context.Background(), pos.ID, "TIMEOUT", reason)
			continue
		}

		bt, ok := e.tickers.GetFresh(pos.MarketType, pos.Symbol, 60_000)
		if !ok {
			lastAlert := e.staleAlertAtMs.Load()
			if nowMs-lastAlert >= 60_000 && e.staleAlertAtMs.CompareAndSwap(lastAlert, nowMs) {
				e.log.Error("风控", "", "[账户:%s] %s 实时盘口已超过 60 秒无更新，本地止损/移动止盈暂无法触发，请立即检查网络或人工接管！", pos.AccountName, pos.Symbol)
				e.notifier.SendTelegramAsync("ALERT", fmt.Sprintf("🚨 行情断线告警：[%s] %s 盘口超过 60 秒未更新，本地止损/移动止盈受阻，请立即查看！", pos.AccountName, pos.Symbol))
			}
			continue
		}
		mark := bt.BidPrice
		if pos.Side == "SHORT" {
			mark = bt.AskPrice
		}
		if !mark.IsPositive() || !pos.EntryPrice.IsPositive() {
			continue
		}

		var pct decimal.Decimal
		if pos.Side == "LONG" {
			pct = mark.Sub(pos.EntryPrice).Div(pos.EntryPrice).Mul(hundred)
		} else {
			pct = pos.EntryPrice.Sub(mark).Div(pos.EntryPrice).Mul(hundred)
		}

		var needPersistHWM *domain.Position
		var hwm decimal.Decimal
		var curStatus string

		e.posMu.Lock()
		if live := e.openPos[pos.ID]; live != nil {
			live.MarkPrice = mark
			live.UnrealizedPct = pct
			if live.Side == "LONG" {
				live.UnrealizedPnL = mark.Sub(live.EntryPrice).Mul(live.RemainingQty)
			} else {
				live.UnrealizedPnL = live.EntryPrice.Sub(mark).Mul(live.RemainingQty)
			}
			if pct.GreaterThan(live.HighWaterMarkPct) {
				live.HighWaterMarkPct = pct
				lastSaved := e.persistedHWM[live.ID]
				if !lastSaved.IsPositive() || pct.Sub(lastSaved).GreaterThanOrEqual(decimal.NewFromFloat(0.5)) {
					e.persistedHWM[live.ID] = pct
					cp := clonePosition(live)
					needPersistHWM = &cp
				}
			}
			hwm = live.HighWaterMarkPct
			curStatus = live.Status
		}
		e.posMu.Unlock()

		if needPersistHWM != nil {
			pSave := needPersistHWM
			e.store.Enqueue(func() {
				_ = e.store.UpsertPositionSync(pSave)
			})
		}

		if snap == nil || curStatus != "OPEN" {
			continue
		}
		// 1. 固定止损
		if snap.Exit.StopLossPct.IsPositive() && pct.LessThanOrEqual(snap.Exit.StopLossPct.Neg()) {
			reason := fmt.Sprintf("触发固定止损 (%s%% <= -%s%%)", pct.StringFixed(2), snap.Exit.StopLossPct.String())
			go e.ForceClosePosition(context.Background(), pos.ID, "SL_MARKET", reason)
			continue
		}
		// 2. 移动止盈（至少已有盈利后回撤超过回调幅度）
		if snap.Exit.TrailingCallbackPct.IsPositive() && hwm.IsPositive() && hwm.Sub(pct).GreaterThanOrEqual(snap.Exit.TrailingCallbackPct) {
			reason := fmt.Sprintf("触发移动止盈（最高+%s%%，当前%s%%，回撤>=%s%%）", hwm.StringFixed(2), pct.StringFixed(2), snap.Exit.TrailingCallbackPct.String())
			go e.ForceClosePosition(context.Background(), pos.ID, "TRAILING", reason)
			continue
		}
	}
	e.emitUpdate("positions_tick", e.OpenPositionsSnapshot())
}

// cancelAndReconcileExitOrders 逐笔撤销并核实未完成止盈单：仅在撤单成功或查单确认已成交/不存在时才更新终态，绝不盲目写 CANCELED。
func (e *Engine) cancelAndReconcileExitOrders(ctx context.Context, tr *accountTrader, posID string) error {
	e.posMu.RLock()
	live := e.openPos[posID]
	if live == nil {
		e.posMu.RUnlock()
		return nil
	}
	posSnap := clonePosition(live)
	e.posMu.RUnlock()

	var errs []string
	for i, eo := range posSnap.ExitOrders {
		if eo.Status != "PENDING" && eo.Status != "NEW" && eo.Status != "PARTIALLY_FILLED" {
			continue
		}
		if eo.ClientOrderID == "" {
			var toSave *domain.ExitOrder
			e.posMu.Lock()
			if cur := e.openPos[posID]; cur != nil && i < len(cur.ExitOrders) {
				cur.ExitOrders[i].Status = "CANCELED"
				cur.ExitOrders[i].UpdatedAtMs = time.Now().UTC().UnixMilli()
				cp := cur.ExitOrders[i]
				toSave = &cp
			}
			e.posMu.Unlock()
			if toSave != nil {
				_ = e.store.UpsertExitOrderSync(toSave)
			}
			continue
		}

		cCtx, cancel := context.WithTimeout(ctx, 4*time.Second)
		cErr := tr.wsTrade.CancelOrder(cCtx, posSnap.MarketType, posSnap.Symbol, eo.ClientOrderID)
		cancel()

		if cErr == nil {
			var toSave *domain.ExitOrder
			e.posMu.Lock()
			if cur := e.openPos[posID]; cur != nil && i < len(cur.ExitOrders) {
				cur.ExitOrders[i].Status = "CANCELED"
				cur.ExitOrders[i].UpdatedAtMs = time.Now().UTC().UnixMilli()
				cp := cur.ExitOrders[i]
				toSave = &cp
			}
			e.posMu.Unlock()
			if toSave != nil {
				_ = e.store.UpsertExitOrderSync(toSave)
			}
			continue
		}

		// 撤单返回错误（包括 -2011 已不在活动挂单簿）：必须通过 QueryOrder 核实是“已成交”、“已撤销”还是“仍挂单但撤单失败”
		qCtx, qCancel := context.WithTimeout(ctx, 4*time.Second)
		qResp, qErr := tr.rest.QueryOrder(qCtx, posSnap.MarketType, posSnap.Symbol, eo.ClientOrderID)
		qCancel()

		if qErr != nil {
			if exchange.IsOrderNotFound(qErr) {
				// -2013 确认交易所从未存在该挂单，安全标为 CANCELED
				var toSave *domain.ExitOrder
				e.posMu.Lock()
				if cur := e.openPos[posID]; cur != nil && i < len(cur.ExitOrders) {
					cur.ExitOrders[i].Status = "CANCELED"
					cur.ExitOrders[i].UpdatedAtMs = time.Now().UTC().UnixMilli()
					cp := cur.ExitOrders[i]
					toSave = &cp
				}
				e.posMu.Unlock()
				if toSave != nil {
					_ = e.store.UpsertExitOrderSync(toSave)
				}
				continue
			}
			// 撤单与查单均失败：保留原挂单状态不伪造 CANCELED，返回错误阻止误判
			var toSave *domain.ExitOrder
			e.posMu.Lock()
			if cur := e.openPos[posID]; cur != nil && i < len(cur.ExitOrders) {
				cur.ExitOrders[i].ErrorMsg = cErr.Error()
				cur.ExitOrders[i].UpdatedAtMs = time.Now().UTC().UnixMilli()
				cp := cur.ExitOrders[i]
				toSave = &cp
			}
			e.posMu.Unlock()
			if toSave != nil {
				_ = e.store.UpsertExitOrderSync(toSave)
			}
			errs = append(errs, fmt.Sprintf("止盈单 %s 撤单及核实失败: %v", eo.ClientOrderID, cErr))
			continue
		}

		// 查单成功：按交易所真实状态与累计成交量对齐
		e.syncExitOrderFillDelta(posID, i, qResp)
		if qResp.Status == "NEW" || qResp.Status == "PARTIALLY_FILLED" {
			errs = append(errs, fmt.Sprintf("止盈单 %s 仍处于 %s 未成功撤销: %v", eo.ClientOrderID, qResp.Status, cErr))
		}
	}

	if len(errs) > 0 {
		return fmt.Errorf("%s", strings.Join(errs, "；"))
	}
	return nil
}

// syncExitOrderFillDelta 将查单发现的未计入止盈成交差额同步到持仓与 order_fills。
func (e *Engine) syncExitOrderFillDelta(posID string, exitIdx int, qResp exchange.OrderResponse) {
	var eoSave *domain.ExitOrder
	var posSave *domain.Position
	var fillRecord *domain.OrderFill
	nowMs := time.Now().UTC().UnixMilli()

	e.posMu.Lock()
	cur := e.openPos[posID]
	if cur != nil && exitIdx < len(cur.ExitOrders) {
		eo := &cur.ExitOrders[exitIdx]
		delta := qResp.ExecutedQty.Sub(eo.FilledQty)
		eo.FilledQty = qResp.ExecutedQty
		eo.Status = qResp.Status
		eo.UpdatedAtMs = nowMs
		cpEO := *eo
		eoSave = &cpEO

		if delta.IsPositive() {
			fillPrice := qResp.AvgPrice
			if !fillPrice.IsPositive() {
				fillPrice = eo.TargetPrice
			}
			pnlDelta := decimal.Zero
			if fillPrice.IsPositive() && cur.EntryPrice.IsPositive() {
				if cur.Side == "LONG" {
					pnlDelta = fillPrice.Sub(cur.EntryPrice).Mul(delta)
				} else {
					pnlDelta = cur.EntryPrice.Sub(fillPrice).Mul(delta)
				}
			}
			cur.RemainingQty = cur.RemainingQty.Sub(delta)
			if cur.RemainingQty.IsNegative() {
				cur.RemainingQty = decimal.Zero
			}
			cur.RealizedPnL = cur.RealizedPnL.Add(pnlDelta)
			cpPos := clonePosition(cur)
			posSave = &cpPos
			fillRecord = &domain.OrderFill{
				ID:              uuid.NewString(),
				PositionID:      cur.ID,
				ClientOrderID:   eo.ClientOrderID,
				BinanceTradeID:  "reconcile_tp_" + eo.ClientOrderID + "_" + qResp.ExecutedQty.String(),
				Price:           fillPrice,
				Qty:             delta,
				RealizedPnL:     pnlDelta,
				Commission:      decimal.Zero,
				CommissionAsset: "USDT",
				IsExit:          true,
				FilledAtMs:      nowMs,
			}
		}
	}
	e.posMu.Unlock()

	if fillRecord != nil {
		_, _ = e.store.InsertOrderFillSync(*fillRecord)
	}
	if eoSave != nil {
		_ = e.store.UpsertExitOrderSync(eoSave)
	}
	if posSave != nil {
		_ = e.store.UpsertPositionSync(posSave)
	}
}

// CancelRemainingExitOrders 撤销指定持仓所属账户的所有未成交止盈单并确认真实结果。
func (e *Engine) CancelRemainingExitOrders(ctx context.Context, posID string) error {
	e.posMu.RLock()
	live := e.openPos[posID]
	if live == nil {
		e.posMu.RUnlock()
		return fmt.Errorf("持仓不存在或已平仓")
	}
	posSnap := clonePosition(live)
	e.posMu.RUnlock()

	tr := e.getTrader(posSnap.AccountID)
	if tr == nil {
		return fmt.Errorf("未找到持仓所属币安账户 [%s]，无法撤单", posSnap.AccountName)
	}
	if err := e.cancelAndReconcileExitOrders(ctx, tr, posID); err != nil {
		return err
	}

	e.posMu.RLock()
	var updatedSnap *domain.Position
	if cur := e.openPos[posID]; cur != nil {
		cp := clonePosition(cur)
		updatedSnap = &cp
	}
	e.posMu.RUnlock()

	e.log.Info("交易", "", "[账户:%s] %s 已确认撤销全部未成交止盈挂单", posSnap.AccountName, posSnap.Symbol)
	if updatedSnap != nil {
		e.emitUpdate("position", updatedSnap)
	}
	return nil
}

// applyCloseOrderExecution 将市价平仓单的实际成交量精确扣减至 RemainingQty 并写入 order_fills；仅当剩余数量归零时才标记 CLOSED。
func (e *Engine) applyCloseOrderExecution(posID, cid string, resp exchange.OrderResponse, fallbackPrice decimal.Decimal) (closed bool, updated domain.Position) {
	nowMs := time.Now().UTC().UnixMilli()
	var fillRec *domain.OrderFill

	e.posMu.Lock()
	live := e.openPos[posID]
	if live == nil {
		e.posMu.Unlock()
		return true, domain.Position{}
	}

	if e.closeFilled == nil {
		e.closeFilled = make(map[string]decimal.Decimal)
	}
	prevCloseFilled := decimal.Zero
	if cid != "" {
		prevCloseFilled = e.closeFilled[cid]
	}
	closeDelta := resp.ExecutedQty.Sub(prevCloseFilled)
	if closeDelta.IsPositive() {
		if cid != "" {
			e.closeFilled[cid] = resp.ExecutedQty
		}
		exitPrice := resp.AvgPrice
		if !exitPrice.IsPositive() {
			exitPrice = live.MarkPrice
		}
		if !exitPrice.IsPositive() {
			exitPrice = fallbackPrice
		}
		pnl := decimal.Zero
		if exitPrice.IsPositive() && live.EntryPrice.IsPositive() {
			if live.Side == "LONG" {
				pnl = exitPrice.Sub(live.EntryPrice).Mul(closeDelta)
			} else {
				pnl = live.EntryPrice.Sub(exitPrice).Mul(closeDelta)
			}
		}
		live.RealizedPnL = live.RealizedPnL.Add(pnl)
		live.RemainingQty = live.RemainingQty.Sub(closeDelta)
		if live.RemainingQty.IsNegative() {
			live.RemainingQty = decimal.Zero
		}
		fillRec = &domain.OrderFill{
			ID:              uuid.NewString(),
			PositionID:      live.ID,
			ClientOrderID:   cid,
			BinanceTradeID:  "close_agg_" + cid + "_" + resp.ExecutedQty.String(),
			Price:           exitPrice,
			Qty:             closeDelta,
			RealizedPnL:     pnl,
			Commission:      decimal.Zero,
			CommissionAsset: "USDT",
			IsExit:          true,
			FilledAtMs:      nowMs,
		}
	}

	if resp.Status != "NEW" && resp.Status != "PARTIALLY_FILLED" {
		live.CloseClientOrderID = ""
	}
	if !live.RemainingQty.IsPositive() {
		live.RemainingQty = decimal.Zero
		live.Status = "CLOSED"
		live.CloseClientOrderID = ""
		live.ClosedAtMs = nowMs
		e.cleanupClosedPositionMapsLocked(live)
		delete(e.openPos, posID)
		closed = true
	} else {
		live.Status = "OPEN"
		closed = false
	}
	updated = clonePosition(live)
	e.posMu.Unlock()

	if fillRec != nil {
		_, _ = e.store.InsertOrderFillSync(*fillRec)
	}
	_ = e.store.UpsertPositionSync(&updated)
	return closed, updated
}

// archiveIfAlreadyClosedOnExchange 在市价平仓单遇到交易所明确业务拒单（如 -2022 ReduceOnly 拒单 / -2010 现货余额不足）时，
// 立即核查该账户在币安的真实持仓/余额；若确已归零（说明用户已在币安手动平掉），直接平滑归档 CLOSED 并返回 true。
func (e *Engine) archiveIfAlreadyClosedOnExchange(ctx context.Context, tr *accountTrader, posID string, posSnap domain.Position) bool {
	qCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()

	actualQty := decimal.Zero
	if posSnap.MarketType == "FUTURES" {
		items, err := tr.rest.FetchAllActiveFuturesPositions(qCtx)
		if err != nil {
			return false
		}
		for _, fp := range items {
			if !strings.EqualFold(fp.Symbol, posSnap.Symbol) {
				continue
			}
			if fp.PositionSide == "LONG" || fp.PositionSide == "SHORT" {
				if fp.PositionSide == posSnap.Side {
					actualQty = actualQty.Add(fp.PositionAmt.Abs())
				}
			} else if (posSnap.Side == "LONG" && fp.PositionAmt.IsPositive()) ||
				(posSnap.Side == "SHORT" && fp.PositionAmt.IsNegative()) {
				actualQty = actualQty.Add(fp.PositionAmt.Abs())
			}
		}
		if actualQty.IsPositive() {
			return false
		}
	} else {
		bals, err := tr.rest.FetchSpotAssetBalances(qCtx)
		if err != nil {
			return false
		}
		baseAsset := strings.ToUpper(strings.TrimSpace(posSnap.BaseAsset))
		if baseAsset == "" {
			baseAsset = strings.TrimSuffix(strings.ToUpper(posSnap.Symbol), "USDT")
		}
		if bal, ok := bals[baseAsset]; ok {
			actualQty = bal.Total
		}
		minQty := decimal.Zero
		if r, ok := e.symbols.ResolveSpot(baseAsset); ok {
			if r.StepSize.IsPositive() {
				actualQty = market.FloorStep(actualQty, r.StepSize)
			}
			minQty = r.MinQty
		}
		if actualQty.IsPositive() && (!minQty.IsPositive() || actualQty.GreaterThanOrEqual(minQty)) {
			return false
		}
	}

	var closedSnap *domain.Position
	e.posMu.Lock()
	if cur := e.openPos[posID]; cur != nil {
		cur.RemainingQty = decimal.Zero
		cur.Status = "CLOSED"
		cur.CloseClientOrderID = ""
		cur.ClosedAtMs = time.Now().UTC().UnixMilli()
		cp := clonePosition(cur)
		closedSnap = &cp
		e.cleanupClosedPositionMapsLocked(cur)
		delete(e.openPos, posID)
	}
	e.posMu.Unlock()

	if closedSnap == nil {
		return true
	}
	_ = e.store.UpsertPositionSync(closedSnap)
	e.log.Info("成交", "", "[账户:%s] 核实 %s %s 在币安已无实际持仓（已在外部手动平仓），自动同步归档",
		closedSnap.AccountName, closedSnap.Symbol, closedSnap.Side)
	go func(t *accountTrader) {
		e.refreshAccountBalance(context.Background(), t)
		e.emitUpdate("accounts", e.AccountStatuses())
	}(tr)
	e.emitUpdate("position", closedSnap)
	e.emitUpdate("positions_tick", e.OpenPositionsSnapshot())
	return true
}

// ForceClosePosition 采用可恢复 CLOSING 状态机：保留监控表内 -> 确认撤止盈单 -> 校验历史超时平仓单防重平 -> 按实际成交量归零后标 CLOSED。
func (e *Engine) ForceClosePosition(ctx context.Context, posID, reasonType, reasonDesc string) error {
	e.posMu.Lock()
	live := e.openPos[posID]
	if live == nil || live.Status == "CLOSED" || live.Status == "CLOSING" {
		e.posMu.Unlock()
		return nil
	}
	// 标记 CLOSING 但仍保留在 openPos 监控表内，绝不提前脱管
	live.Status = "CLOSING"
	posSnap := clonePosition(live)
	e.posMu.Unlock()

	_ = e.store.UpsertPositionSync(&posSnap)
	e.emitUpdate("position", &posSnap)

	revertOpen := func() {
		var rev *domain.Position
		e.posMu.Lock()
		if cur := e.openPos[posID]; cur != nil && cur.Status == "CLOSING" {
			if !cur.RemainingQty.IsPositive() {
				cur.RemainingQty = decimal.Zero
				cur.Status = "CLOSED"
				cur.CloseClientOrderID = ""
				cur.ClosedAtMs = time.Now().UTC().UnixMilli()
				delete(e.openPos, posID)
			} else {
				cur.Status = "OPEN"
			}
			cp := clonePosition(cur)
			rev = &cp
		}
		e.posMu.Unlock()
		if rev != nil {
			_ = e.store.UpsertPositionSync(rev)
			e.emitUpdate("position", rev)
		}
	}

	tr := e.getTrader(posSnap.AccountID)
	if tr == nil {
		revertOpen()
		return fmt.Errorf("未找到持仓所属币安账户 [%s]，请检查账户配置", posSnap.AccountName)
	}

	e.log.Warn("交易", "", "[账户:%s] %s 开始执行平仓 [%s]：%s", posSnap.AccountName, posSnap.Symbol, reasonType, reasonDesc)

	// 1. 先撤销并确认所有尚未成交的止盈限价单（若撤单失败则回退 OPEN 等待下一轮重试，绝不盲目写 CANCELED）
	if err := e.cancelAndReconcileExitOrders(ctx, tr, posID); err != nil {
		e.log.Error("交易", "", "[账户:%s] %s 撤销止盈单未全部确认，暂缓市价平仓等待重试: %v", posSnap.AccountName, posSnap.Symbol, err)
		revertOpen()
		return err
	}

	// 重新获取撤单/查单对齐后的最新快照
	e.posMu.RLock()
	curLive := e.openPos[posID]
	if curLive == nil {
		e.posMu.RUnlock()
		return nil
	}
	posSnap = clonePosition(curLive)
	e.posMu.RUnlock()

	// 若在撤单核实期间止盈单其实已经全部成交完毕，直接完结 CLOSED
	if !posSnap.RemainingQty.IsPositive() {
		_, closedPos := e.applyCloseOrderExecution(posID, "", exchange.OrderResponse{Status: "FILLED"}, posSnap.MarkPrice)
		e.emitUpdate("position", &closedPos)
		return nil
	}

	// 2. 若存在上一次平仓超时遗留的 CloseClientOrderID，必须先用原单号对账，严禁盲目换新单号造成重复平仓
	if posSnap.CloseClientOrderID != "" {
		prevCID := posSnap.CloseClientOrderID
		qCtx, qCancel := context.WithTimeout(ctx, 5*time.Second)
		prevResp, qErr := tr.rest.QueryOrder(qCtx, posSnap.MarketType, posSnap.Symbol, prevCID)
		qCancel()
		if qErr == nil {
			if prevResp.Status == "NEW" || prevResp.Status == "PARTIALLY_FILLED" {
				cCtx, cCancel := context.WithTimeout(ctx, 4*time.Second)
				cErr := tr.wsTrade.CancelOrder(cCtx, posSnap.MarketType, posSnap.Symbol, prevCID)
				cCancel()
				if cErr != nil && !exchange.IsOrderNotFound(cErr) {
					revertOpen()
					return fmt.Errorf("前序在途平仓单 %s 仍在挂单且撤销失败: %v", prevCID, cErr)
				}
				// 再次查询确认最终累计成交量
				qCtx2, qCancel2 := context.WithTimeout(ctx, 4*time.Second)
				if r2, e2 := tr.rest.QueryOrder(qCtx2, posSnap.MarketType, posSnap.Symbol, prevCID); e2 == nil {
					prevResp = r2
				}
				qCancel2()
			}
			closed, afterPrev := e.applyCloseOrderExecution(posID, prevCID, prevResp, posSnap.MarkPrice)
			if closed {
				e.log.Info("成交", "", "[账户:%s] %s 对账确认前序平仓单 %s 已全部成交，已实现盈亏=%s U",
					afterPrev.AccountName, afterPrev.Symbol, prevCID, afterPrev.RealizedPnL.StringFixed(2))
				e.emitUpdate("position", &afterPrev)
				return nil
			}
			posSnap = afterPrev
		} else if exchange.IsOrderNotFound(qErr) {
			// -2013 明确前序平仓单从未到达交易所，安全清空原单号继续发新平仓单
			e.posMu.Lock()
			if cur := e.openPos[posID]; cur != nil {
				cur.CloseClientOrderID = ""
			}
			e.posMu.Unlock()
		} else {
			// 前序平仓单状态依然未知：保留原 CloseClientOrderID 回退 OPEN，下次继续查同一单号绝不重发
			e.log.Error("交易", "", "[账户:%s] %s 前序平仓单 %s 对账失败，保留原单号防重复平仓: %v",
				posSnap.AccountName, posSnap.Symbol, prevCID, qErr)
			revertOpen()
			return qErr
		}
	}

	// 3. 生成并先持久化新的平仓单号 CloseClientOrderID，随后发送市价平仓单
	closeSide := "SELL"
	if posSnap.Side == "SHORT" {
		closeSide = "BUY"
	}
	cid := "cls_" + strings.ReplaceAll(uuid.NewString()[:16], "-", "")
	e.posMu.Lock()
	if cur := e.openPos[posID]; cur != nil {
		cur.CloseClientOrderID = cid
		e.closeByCID[cid] = posID
		posSnap = clonePosition(cur)
	}
	e.posMu.Unlock()
	_ = e.store.UpsertPositionSync(&posSnap)

	p := map[string]any{
		"symbol":           posSnap.Symbol,
		"side":             closeSide,
		"type":             "MARKET",
		"quantity":         posSnap.RemainingQty.String(),
		"newClientOrderId": cid,
		"newOrderRespType": "RESULT",
	}
	if posSnap.MarketType == "FUTURES" {
		if tr.dualSidePosition.Load() {
			p["positionSide"] = posSnap.Side
		} else {
			p["positionSide"] = "BOTH"
			p["reduceOnly"] = true
		}
	}

	cCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	resp, err := tr.wsTrade.PlaceOrder(cCtx, posSnap.MarketType, p)
	cancel()
	if err != nil {
		if exchange.IsExplicitReject(err) {
			// 若用户在网页点击“市价全平”前其实已在币安 App 手动平掉了仓位，币安会返回 -2022 ReduceOnly 拒单（或现货 -2010 余额不足）；
			// 立即核查一次交易所真实持仓，若确已归零则直接平滑归档 CLOSED，不弹错误告警！
			if e.archiveIfAlreadyClosedOnExchange(ctx, tr, posID, posSnap) {
				return nil
			}
			// 交易所其他明确业务拒单（0成交）：清空 CloseClientOrderID 并回退 OPEN
			e.posMu.Lock()
			if cur := e.openPos[posID]; cur != nil {
				delete(e.closeByCID, cid)
				cur.CloseClientOrderID = ""
			}
			e.posMu.Unlock()
			revertOpen()
			e.log.Error("交易", "", "[账户:%s] %s 市价平仓被交易所拒绝: %v", posSnap.AccountName, posSnap.Symbol, err)
			e.notifier.SendTelegramAsync("ALERT", fmt.Sprintf("🚨 [账户:%s] [%s] 自动/手动平仓被拒绝：%v，请立即处理！", posSnap.AccountName, posSnap.Symbol, err))
			return err
		}

		// 网络/超时未知状态：立即用同一 cid 进行一次 REST 对账
		time.Sleep(400 * time.Millisecond)
		qCtx, qCancel := context.WithTimeout(ctx, 5*time.Second)
		qResp, qErr := tr.rest.QueryOrder(qCtx, posSnap.MarketType, posSnap.Symbol, cid)
		qCancel()
		if qErr != nil {
			if exchange.IsOrderNotFound(qErr) {
				e.posMu.Lock()
				if cur := e.openPos[posID]; cur != nil {
					cur.CloseClientOrderID = ""
				}
				e.posMu.Unlock()
			}
			// 若仍未知，保留 CloseClientOrderID 在库与内存中，回退 OPEN 供下一轮用原 cid 对账
			revertOpen()
			e.log.Error("交易", "", "[账户:%s] %s 市价平仓超时且对账未决（已锁定单号 %s 防重平）: %v", posSnap.AccountName, posSnap.Symbol, cid, err)
			e.notifier.SendTelegramAsync("ALERT", fmt.Sprintf("🚨 [账户:%s] [%s] 平仓响应超时待对账(单号:%s)：%v", posSnap.AccountName, posSnap.Symbol, cid, err))
			return err
		}
		resp = qResp
	} else if resp.ExecutedQty.IsPositive() && !resp.AvgPrice.IsPositive() && tr.rest != nil {
		// 币安合约 WS 市价平仓同步响应常返回 avgPrice="0"，查一次 REST 订单补齐精确平仓成交均价用于盈亏记账
		qCtx, qCancel := context.WithTimeout(ctx, 2*time.Second)
		if qResp, qErr := tr.rest.QueryOrder(qCtx, posSnap.MarketType, posSnap.Symbol, cid); qErr == nil && qResp.AvgPrice.IsPositive() {
			resp.AvgPrice = qResp.AvgPrice
		}
		qCancel()
	}

	closed, finalPos := e.applyCloseOrderExecution(posID, cid, resp, posSnap.MarkPrice)
	if !closed {
		errPartial := fmt.Errorf("平仓单仅部分成交(已平=%s 剩余=%s)，保持 OPEN 继续守护剩余仓位",
			resp.ExecutedQty.String(), finalPos.RemainingQty.String())
		e.log.Warn("交易", "", "[账户:%s] %s %v", finalPos.AccountName, finalPos.Symbol, errPartial)
		e.emitUpdate("position", &finalPos)
		return errPartial
	}

	e.log.Info("成交", "", "[账户:%s] %s 已确认全平完成 [%s]，已实现盈亏=%s U", finalPos.AccountName, finalPos.Symbol, reasonType, finalPos.RealizedPnL.StringFixed(2))
	e.notifier.SendTelegramAsync("CLOSE", fmt.Sprintf("🏁 [账户:%s] [%s] 已平仓 (%s)\n已实现盈亏: %s U", finalPos.AccountName, finalPos.Symbol, reasonDesc, finalPos.RealizedPnL.StringFixed(2)))
	go func() {
		e.refreshAccountBalance(context.Background(), tr)
		if !tr.snapshotConfig().Enabled && !e.AccountHasOpenPosition(finalPos.AccountID) {
			tr.stop()
		}
		e.emitUpdate("accounts", e.AccountStatuses())
	}()
	e.emitUpdate("position", &finalPos)
	return nil
}

// CloseAllPositions 一键全部平仓（跨所有账户）。
func (e *Engine) CloseAllPositions(ctx context.Context) int {
	e.posMu.RLock()
	ids := make([]string, 0, len(e.openPos))
	for id := range e.openPos {
		ids = append(ids, id)
	}
	e.posMu.RUnlock()
	for _, id := range ids {
		_ = e.ForceClosePosition(ctx, id, "MANUAL", "一键全部平仓")
	}
	return len(ids)
}

// ========== 启动对账、复盘采样与辅助状态 ==========

func (e *Engine) setReconcileFailure(msg string) {
	e.reconcileFailed.Store(true)
	e.reconcileErrMu.Lock()
	e.reconcileErr = msg
	e.reconcileErrMu.Unlock()
}

// HealthStatus 返回启动对账状态，供 /api/health 与一键升级脚本严格核查。
func (e *Engine) HealthStatus() (reconciling bool, reconcileOK bool, errMsg string) {
	e.reconcileErrMu.RLock()
	errMsg = e.reconcileErr
	e.reconcileErrMu.RUnlock()
	return e.reconciling.Load(), !e.reconcileFailed.Load(), errMsg
}

func (e *Engine) reconcileOnStartup(ctx context.Context) {
	e.posMu.RLock()
	posSnaps := make([]domain.Position, 0, len(e.openPos))
	posByIntent := make(map[string]bool, len(e.openPos))
	botFutKeys := make(map[string]bool, len(e.openPos)) // accountID|SYMBOL|SIDE
	needSpotCheckAccs := make(map[string]bool)
	needFutCheckAccs := make(map[string]bool)
	for _, p := range e.openPos {
		cp := clonePosition(p)
		posSnaps = append(posSnaps, cp)
		posByIntent[cp.IntentID] = true
		if cp.MarketType == "SPOT" {
			needSpotCheckAccs[cp.AccountID] = true
		} else {
			needFutCheckAccs[cp.AccountID] = true
			botFutKeys[cp.AccountID+"|"+strings.ToUpper(cp.Symbol)+"|"+strings.ToUpper(cp.Side)] = true
		}
	}
	e.posMu.RUnlock()

	for _, tr := range e.enabledTraders() {
		cfg := tr.snapshotConfig()
		if cfg.EnableFutures {
			needFutCheckAccs[cfg.ID] = true
		}
	}

	unresolvedIntents, intentErr := e.store.ListUnresolvedOrderIntents()
	if intentErr != nil {
		e.setReconcileFailure("读取未完成 order_intents 失败: " + intentErr.Error())
		e.log.Error("系统", "", "启动对账失败：%v", intentErr)
		return
	}

	if len(posSnaps) == 0 && len(unresolvedIntents) == 0 && len(needFutCheckAccs) == 0 {
		return
	}
	e.log.Info("系统", "", "开始执行启动对账（DEC-18 兼容手动交易模式）：本地活跃持仓 %d 笔，未完成意图 %d 笔", len(posSnaps), len(unresolvedIntents))
	var errs []string

	// 1. 按账户一次性拉取全量合约非零仓位（核实机器人合约持仓 + 按 DEC-18 识别手动合约持仓仅提示不锁定）
	futPositionsByAcc := make(map[string][]exchange.FuturesPositionItem)
	for accID := range needFutCheckAccs {
		tr := e.getTrader(accID)
		if tr == nil {
			continue
		}
		accCfg := tr.snapshotConfig()
		items, err := tr.rest.FetchAllActiveFuturesPositions(ctx)
		if err != nil {
			// 若该账户确有本地记录的合约持仓，查询失败必须失败关闭；若仅是空闲启用账户无本地持仓则仅记警告
			hasLocalFut := false
			for _, ps := range posSnaps {
				if ps.AccountID == accID && ps.MarketType == "FUTURES" {
					hasLocalFut = true
					break
				}
			}
			if hasLocalFut {
				errs = append(errs, fmt.Sprintf("[%s] 拉取合约账户真实仓位失败: %v", accCfg.Name, err))
			} else {
				e.log.Warn("系统", "", "[%s] 扫描合约手动仓位失败（该账户无本地机器人持仓）: %v", accCfg.Name, err)
			}
			continue
		}
		futPositionsByAcc[accID] = items
		for _, fp := range items {
			side := "LONG"
			if fp.PositionAmt.IsNegative() {
				side = "SHORT"
			}
			if fp.PositionSide == "LONG" || fp.PositionSide == "SHORT" {
				side = fp.PositionSide
			}
			key := accID + "|" + fp.Symbol + "|" + side
			if !botFutKeys[key] {
				// DEC-18 选项 1（兼容手动交易）：检测到非机器人记录的合约仓位仅日志提示，不干预、不锁定机器人
				e.log.Info("系统", "", "启动对账提示：账户 [%s] 存在非机器人记录的手动合约仓位 %s (%s 数量=%s)，按兼容手动交易模式保持不干预",
					accCfg.Name, fp.Symbol, side, fp.PositionAmt.Abs().String())
			}
		}
	}

	// 2. 按需拉取有本地现货持仓账户的真实币种余额（free + locked）
	spotBalancesByAcc := make(map[string]map[string]exchange.SpotAssetBalance)
	for accID := range needSpotCheckAccs {
		tr := e.getTrader(accID)
		if tr == nil {
			continue
		}
		bals, err := tr.rest.FetchSpotAssetBalances(ctx)
		if err != nil {
			errs = append(errs, fmt.Sprintf("[%s] 拉取现货账户真实余额失败: %v", tr.snapshotConfig().Name, err))
			continue
		}
		spotBalancesByAcc[accID] = bals
	}

	// 3. 逐笔核对本地 OPEN / CLOSING 持仓（含未完成平仓单、分批止盈单、合约实际仓位与现货实际余额，严格校验每次写库错误）
	for _, ps := range posSnaps {
		tr := e.getTrader(ps.AccountID)
		if tr == nil {
			errs = append(errs, fmt.Sprintf("持仓 %s 缺少所属账户 %s", ps.Symbol, ps.AccountName))
			continue
		}

		// 3.1 若崩溃前处于 CLOSING 或留有 CloseClientOrderID，先核对前序平仓单
		if ps.CloseClientOrderID != "" {
			qCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
			cResp, cErr := tr.rest.QueryOrder(qCtx, ps.MarketType, ps.Symbol, ps.CloseClientOrderID)
			cancel()
			if cErr == nil {
				_, _ = e.applyCloseOrderExecution(ps.ID, ps.CloseClientOrderID, cResp, ps.MarkPrice)
			} else if exchange.IsOrderNotFound(cErr) {
				e.posMu.Lock()
				if live := e.openPos[ps.ID]; live != nil {
					live.CloseClientOrderID = ""
					if live.Status == "CLOSING" {
						live.Status = "OPEN"
					}
				}
				e.posMu.Unlock()
			} else {
				errs = append(errs, fmt.Sprintf("[%s]%s 前序平仓单 %s 对账失败: %v", ps.AccountName, ps.Symbol, ps.CloseClientOrderID, cErr))
				continue
			}
		} else if ps.Status == "CLOSING" {
			e.posMu.Lock()
			if live := e.openPos[ps.ID]; live != nil && live.Status == "CLOSING" {
				live.Status = "OPEN"
			}
			e.posMu.Unlock()
		}

		// 3.2 核对所有在途分批止盈单，补齐停机期间成交差额与盈亏明细
		e.posMu.RLock()
		curLive := e.openPos[ps.ID]
		if curLive == nil {
			e.posMu.RUnlock()
			continue
		}
		curSnap := clonePosition(curLive)
		e.posMu.RUnlock()

		for i, eo := range curSnap.ExitOrders {
			if eo.ClientOrderID == "" || (eo.Status != "PENDING" && eo.Status != "NEW" && eo.Status != "PARTIALLY_FILLED") {
				continue
			}
			qCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
			resp, err := tr.rest.QueryOrder(qCtx, curSnap.MarketType, curSnap.Symbol, eo.ClientOrderID)
			cancel()
			if err != nil {
				if exchange.IsOrderNotFound(err) {
					var eoSave *domain.ExitOrder
					e.posMu.Lock()
					if live := e.openPos[ps.ID]; live != nil && i < len(live.ExitOrders) {
						live.ExitOrders[i].Status = "CANCELED"
						live.ExitOrders[i].UpdatedAtMs = time.Now().UTC().UnixMilli()
						cp := live.ExitOrders[i]
						eoSave = &cp
					}
					e.posMu.Unlock()
					if eoSave != nil {
						if dbErr := e.store.UpsertExitOrderSync(eoSave); dbErr != nil {
							errs = append(errs, fmt.Sprintf("写入止盈单 %s 状态失败: %v", eo.ClientOrderID, dbErr))
						}
					}
				} else {
					errs = append(errs, fmt.Sprintf("[%s]%s 止盈单 %s 对账失败: %v", curSnap.AccountName, curSnap.Symbol, eo.ClientOrderID, err))
				}
				continue
			}
			e.syncExitOrderFillDelta(ps.ID, i, resp)
		}

		// 3.3 对齐币安合约实际仓位或现货实际余额（free + locked）
		var toPersist *domain.Position
		if ps.MarketType == "FUTURES" {
			futList, ok := futPositionsByAcc[ps.AccountID]
			if !ok {
				continue
			}
			matchedAmt := decimal.Zero
			matchedLiq := decimal.Zero
			matchedMark := decimal.Zero
			for _, fp := range futList {
				if fp.Symbol != strings.ToUpper(ps.Symbol) {
					continue
				}
				if fp.PositionSide != "BOTH" && !strings.EqualFold(fp.PositionSide, ps.Side) {
					continue
				}
				if fp.PositionSide == "BOTH" {
					if (ps.Side == "LONG" && fp.PositionAmt.IsNegative()) || (ps.Side == "SHORT" && fp.PositionAmt.IsPositive()) {
						continue
					}
				}
				matchedAmt = fp.PositionAmt.Abs()
				matchedLiq = fp.LiquidationPrice
				matchedMark = fp.MarkPrice
				break
			}

			e.posMu.Lock()
			if live := e.openPos[ps.ID]; live != nil {
				if matchedAmt.IsZero() {
					live.RemainingQty = decimal.Zero
					live.Status = "CLOSED"
					live.CloseClientOrderID = ""
					live.ClosedAtMs = time.Now().UTC().UnixMilli()
					delete(e.openPos, ps.ID)
				} else {
					// 若实际仓位小于机器人记录（用户停机期间手动减仓），下调对齐；若大于（用户手动加仓），按 DEC-18 不篡改机器人托管份额
					if matchedAmt.LessThan(live.RemainingQty) {
						live.RemainingQty = matchedAmt
					}
					live.LiquidationPrice = matchedLiq
					live.MarkPrice = matchedMark
					if live.Status == "CLOSING" && live.CloseClientOrderID == "" {
						live.Status = "OPEN"
					}
				}
				cp := clonePosition(live)
				toPersist = &cp
			}
			e.posMu.Unlock()
		} else if ps.MarketType == "SPOT" {
			spotMap, ok := spotBalancesByAcc[ps.AccountID]
			if !ok {
				continue
			}
			actualTotal := spotMap[strings.ToUpper(ps.BaseAsset)].Total
			spotRule, hasRule := e.symbols.ResolveSpot(ps.BaseAsset)

			e.posMu.Lock()
			if live := e.openPos[ps.ID]; live != nil {
				if actualTotal.LessThan(live.RemainingQty) {
					adj := actualTotal
					if hasRule && spotRule.StepSize.IsPositive() {
						adj = market.FloorStep(adj, spotRule.StepSize)
					}
					if !adj.IsPositive() || (hasRule && spotRule.MinQty.IsPositive() && adj.LessThan(spotRule.MinQty)) {
						e.log.Info("系统", "", "[%s] 现货 %s 实际总余额(%s)已不足最小交易量，标记该持仓已平仓", live.AccountName, live.Symbol, actualTotal.String())
						live.RemainingQty = decimal.Zero
						live.Status = "CLOSED"
						live.CloseClientOrderID = ""
						live.ClosedAtMs = time.Now().UTC().UnixMilli()
						delete(e.openPos, ps.ID)
					} else {
						e.log.Info("系统", "", "[%s] 现货 %s 实际总余额(%s)小于本地记录(%s)，已按实际余额下调对齐", live.AccountName, live.Symbol, adj.String(), live.RemainingQty.String())
						live.RemainingQty = adj
					}
				}
				if live.Status == "CLOSING" && live.CloseClientOrderID == "" && live.RemainingQty.IsPositive() {
					live.Status = "OPEN"
				}
				if !live.RemainingQty.IsPositive() && live.Status != "CLOSED" {
					live.Status = "CLOSED"
					live.ClosedAtMs = time.Now().UTC().UnixMilli()
					delete(e.openPos, ps.ID)
				}
				cp := clonePosition(live)
				toPersist = &cp
			}
			e.posMu.Unlock()
		}

		if toPersist != nil {
			if dbErr := e.store.UpsertPositionSync(toPersist); dbErr != nil {
				errs = append(errs, fmt.Sprintf("持久化对账持仓 %s 失败: %v", toPersist.Symbol, dbErr))
			}
		}
	}

	// 4. 扫描并核实 SUBMITTED / UNKNOWN 的在途开仓意图（同步落库并校验错误）
	for _, it := range unresolvedIntents {
		tr := e.getTrader(it.AccountID)
		if tr == nil {
			errs = append(errs, fmt.Sprintf("未知意图 %s 缺少所属账户 %s", it.ClientOrderID, it.AccountID))
			continue
		}
		qCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
		resp, err := tr.rest.QueryOrder(qCtx, it.MarketType, it.Symbol, it.ClientOrderID)
		cancel()
		if err != nil {
			if exchange.IsOrderNotFound(err) || exchange.IsExplicitReject(err) {
				if dbErr := e.store.UpdateOrderIntentStateSync(it.IntentID, domain.OrderRejected); dbErr != nil {
					errs = append(errs, fmt.Sprintf("更新未知意图 %s 状态失败: %v", it.ClientOrderID, dbErr))
				}
			} else {
				errs = append(errs, fmt.Sprintf("未知意图 %s(%s) 对账失败: %v", it.ClientOrderID, it.Symbol, err))
			}
			continue
		}
		if dbErr := e.store.UpdateOrderIntentStateSync(it.IntentID, domain.OrderState(resp.Status)); dbErr != nil {
			errs = append(errs, fmt.Sprintf("更新意图 %s 状态失败: %v", it.ClientOrderID, dbErr))
		}
		if resp.ExecutedQty.IsPositive() && !posByIntent[it.IntentID] {
			msg := fmt.Sprintf("发现未托管已成交订单 %s (%s 成交=%s)，请人工核对币安账户", it.Symbol, it.ClientOrderID, resp.ExecutedQty.String())
			errs = append(errs, msg)
			e.notifier.SendTelegramAsync("ALERT", "🚨 启动对账告警："+msg)
		}
	}

	if len(errs) > 0 {
		summary := strings.Join(errs, "；")
		e.setReconcileFailure(summary)
		e.log.Error("系统", "", "启动对账存在未通过项，已保持暂停新开仓防止风险扩大：%s", summary)
		e.notifier.SendTelegramAsync("ALERT", "🚨 启动对账未完全通过，已自动锁定新开仓："+summary)
		return
	}
	e.log.Info("系统", "", "启动对账全部通过（机器人合约/现货余额、在途止盈/平仓单与未知意图均已核实），恢复新信号接收")
}

func (e *Engine) scheduleReplayIfKnown(ev domain.NormalizedEvent) {
	if ev.Asset == "" || (ev.EventType != domain.EventListing && ev.EventType != domain.EventDelisting) {
		return
	}
	var sym, mType string
	if r, ok := e.symbols.ResolveFutures(ev.Asset); ok {
		sym, mType = r.Symbol, "FUTURES"
	} else if r, ok := e.symbols.ResolveSpot(ev.Asset); ok {
		sym, mType = r.Symbol, "SPOT"
	} else {
		return
	}
	bt, ok := e.tickers.GetFresh(mType, sym, 30_000)
	if !ok || !bt.AskPrice.IsPositive() {
		return
	}
	base := bt.BidPrice.Add(bt.AskPrice).Div(decimal.NewFromInt(2))
	go func() {
		defer e.recoverPanic("复盘采样")
		delays := []int{1, 3, 5, 10, 30, 60, 300}
		prices := make([]decimal.Decimal, len(delays))
		maxGain := decimal.Zero
		maxDD := decimal.Zero
		hundred := decimal.NewFromInt(100)
		start := time.Now()

		for i, sec := range delays {
			wait := time.Until(start.Add(time.Duration(sec) * time.Second))
			if wait > 0 {
				time.Sleep(wait)
			}
			curBt, ok := e.tickers.GetFresh(mType, sym, 60_000)
			if !ok {
				prices[i] = base
				continue
			}
			mid := curBt.BidPrice.Add(curBt.AskPrice).Div(decimal.NewFromInt(2))
			prices[i] = mid
			chg := mid.Sub(base).Div(base).Mul(hundred)
			if chg.GreaterThan(maxGain) {
				maxGain = chg
			}
			if chg.LessThan(maxDD) {
				maxDD = chg
			}
		}
		e.store.SaveReplayAsync(domain.SignalReplay{
			EventUID:       ev.EventUID,
			Symbol:         sym,
			BasePrice:      base,
			P1s:            prices[0],
			P3s:            prices[1],
			P5s:            prices[2],
			P10s:           prices[3],
			P30s:           prices[4],
			P60s:           prices[5],
			P300s:          prices[6],
			MaxGainPct:     maxGain,
			MaxDrawdownPct: maxDD,
			CreatedAtMs:    time.Now().UTC().UnixMilli(),
		})
		e.emitUpdate("replay", nil)
	}()
}

func (e *Engine) housekeepingLoop(ctx context.Context) {
	defer e.recoverPanic("后台维护")
	balTicker := time.NewTicker(30 * time.Second)
	symTicker := time.NewTicker(10 * time.Minute)
	purgeTicker := time.NewTicker(12 * time.Hour)
	defer balTicker.Stop()
	defer symTicker.Stop()
	defer purgeTicker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-balTicker.C:
			e.refreshAllBalances(ctx)
		case <-symTicker.C:
			_ = e.symbols.Refresh(ctx, e.publicRest)
		case <-purgeTicker.C:
			e.store.PurgeOldLogs(30)
		}
	}
}

func (e *Engine) recordAnnouncement(ev domain.NormalizedEvent, decision, reason string) {
	e.store.InsertAnnouncementAsync(domain.AnnouncementRecord{
		SourceMsgID:    ev.SourceMessageID,
		EventUID:       ev.EventUID,
		Source:         ev.Source,
		Venue:          ev.Venue,
		EventType:      string(ev.EventType),
		MarketScope:    ev.MarketScope,
		TargetType:     ev.TargetType,
		QuoteMarkets:   ev.QuoteMarkets,
		Asset:          ev.Asset,
		EventStatus:    ev.EventStatus,
		Title:          ev.Title,
		URL:            ev.URL,
		T0PublishedMs:  ev.PublishedAt.UTC().UnixMilli(),
		T1ReceivedMs:   ev.ReceivedAt.UTC().UnixMilli(),
		Decision:       decision,
		DecisionReason: reason,
	})
	e.emitUpdate("announcement", nil)
}

// ========== 对外供管理界面查询的状态快照 ==========

func (e *Engine) SourceHealthList() []domain.SourceHealth {
	list := e.registry.HealthList()
	list = append(list, e.tickers.Statuses()...)

	traders := e.allTradersOrdered()
	openAccSet := e.openAccountIDSet()
	if len(traders) == 0 {
		list = append(list, domain.SourceHealth{
			Name:      "binance_trade_ws_none",
			Label:     "币安实盘下单 WS（未添加账户）",
			Enabled:   false,
			Connected: false,
			LastError: "请在《全局设置》点击 + 添加币安实盘账户",
		})
		return list
	}

	for _, tr := range traders {
		cfg := tr.snapshotConfig()
		stList := tr.wsTrade.Statuses()
		if !cfg.Enabled && !openAccSet[cfg.ID] {
			for i := range stList {
				stList[i].Enabled = false
				stList[i].Connected = false
				stList[i].LastError = "该账户已手动停用"
			}
		}
		list = append(list, stList...)
	}
	return list
}

func (e *Engine) AccountStatuses() []domain.BinanceAccountStatus {
	traders := e.allTradersOrdered()
	out := make([]domain.BinanceAccountStatus, 0, len(traders))
	for _, tr := range traders {
		cfg := tr.snapshotConfig()
		tr.balMu.RLock()
		futU := tr.futuresUSDT.StringFixed(2)
		spotU := tr.spotUSDT.StringFixed(2)
		tr.balMu.RUnlock()
		futOK, spotOK := tr.wsTrade.IsConnected()
		out = append(out, domain.BinanceAccountStatus{
			ID:                 cfg.ID,
			Name:               cfg.Name,
			Enabled:            cfg.Enabled,
			KeyType:            cfg.KeyType,
			APIKeyMask:         config.MaskSecret(cfg.APIKey),
			HasSecret:          cfg.APISecret != "",
			CustomMarginUSDT:   cfg.CustomMarginUSDT,
			DualSidePosition:   tr.dualSidePosition.Load(),
			EnableFutures:      cfg.EnableFutures,
			EnableSpot:         cfg.EnableSpot,
			IPRestrict:         cfg.IPRestrict,
			FuturesUSDT:        futU,
			SpotUSDT:           spotU,
			FuturesWSConnected: futOK,
			SpotWSConnected:    spotOK,
			OpenPositionsCount: e.countAccountOpenPositions(cfg.ID),
			CreatedAtMs:        cfg.CreatedAtMs,
		})
	}
	return out
}

func (e *Engine) OpenPositionsSnapshot() []domain.Position {
	e.posMu.RLock()
	defer e.posMu.RUnlock()
	out := make([]domain.Position, 0, len(e.openPos))
	for _, p := range e.openPos {
		out = append(out, clonePosition(p))
	}
	sort.Slice(out, func(i, j int) bool {
		return out[i].OpenedAtMs > out[j].OpenedAtMs
	})
	return out
}

// Balances 返回所有已启用币安账户（若均未启用则汇总全部账户）的合约与现货可用 USDT 总和。
func (e *Engine) Balances() (futuresUSDT, spotUSDT string) {
	traders := e.enabledTraders()
	if len(traders) == 0 {
		traders = e.allTradersOrdered()
	}
	totalFut := decimal.Zero
	totalSpot := decimal.Zero
	for _, tr := range traders {
		tr.balMu.RLock()
		totalFut = totalFut.Add(tr.futuresUSDT)
		totalSpot = totalSpot.Add(tr.spotUSDT)
		tr.balMu.RUnlock()
	}
	return totalFut.StringFixed(2), totalSpot.StringFixed(2)
}

func (e *Engine) SymbolCacheSnapshot() ([]domain.SymbolRule, int64, string) {
	return e.symbols.Snapshot()
}

func (e *Engine) TestBinanceKeys(ctx context.Context, keyType, key, secret string) (domain.BinancePermissionReport, error) {
	tmp := exchange.NewBinanceREST(keyType, key, secret)
	return tmp.CheckPermissionsAndPositionMode(ctx)
}

func (e *Engine) TestTelegram(token, chatID string) error {
	return e.notifier.TestTelegram(token, chatID)
}

func (e *Engine) TestFlashDuty(fd domain.FlashDutySettings) error {
	return e.notifier.TestFlashDuty(fd)
}

// DashboardSummary 返回监控总览核心指标。
func (e *Engine) DashboardSummary() map[string]any {
	all, _ := e.store.ListPositions("", 500)
	now := time.Now().UTC()
	dayStart := time.Date(now.Year(), now.Month(), now.Day(), 0, 0, 0, 0, time.UTC).UnixMilli()
	weekStart := now.Add(-7 * 24 * time.Hour).UnixMilli()

	todayPnL, err := e.store.CalcTodayRealizedPnL()
	if err != nil {
		todayPnL = decimal.Zero
	}
	todayTriggers := 0
	weekClosed := 0
	weekWins := 0

	latencies := make([]float64, 0)
	for _, p := range all {
		if p.OpenedAtMs >= dayStart {
			todayTriggers++
		}
		if p.Status == "CLOSED" && p.ClosedAtMs >= weekStart {
			weekClosed++
			if p.RealizedPnL.Sub(p.FeeUSDT).IsPositive() {
				weekWins++
			}
		}
		if p.Timing.InternalTotalMs > 0 {
			latencies = append(latencies, p.Timing.InternalTotalMs)
		}
	}
	winRate := 0.0
	if weekClosed > 0 {
		winRate = math.Round(float64(weekWins)/float64(weekClosed)*1000) / 10
	}

	futU, spotU := e.Balances()
	openCount := len(e.OpenPositionsSnapshot())
	allAccs := e.allTradersOrdered()
	enabledAccs := e.enabledTraders()
	recBusy, recOK, recErr := e.HealthStatus()
	return map[string]any{
		"today_pnl":              todayPnL.StringFixed(2),
		"today_triggers":         todayTriggers,
		"open_positions":         openCount,
		"win_rate_7d":            winRate,
		"futures_usdt":           futU,
		"spot_usdt":              spotU,
		"enabled_accounts_count": len(enabledAccs),
		"total_accounts_count":   len(allAccs),
		"reconciling":            recBusy,
		"reconcile_ok":           recOK,
		"reconcile_error":        recErr,
		"risk":                   e.matcher.GetGlobalRisk(),
		"latency_p50_ms":         percentile(latencies, 0.50),
		"latency_p95_ms":         percentile(latencies, 0.95),
		"latency_p99_ms":         percentile(latencies, 0.99),
	}
}

func percentile(vals []float64, p float64) float64 {
	if len(vals) == 0 {
		return 0
	}
	cp := append([]float64(nil), vals...)
	sort.Float64s(cp)
	idx := int(math.Ceil(p*float64(len(cp)))) - 1
	if idx < 0 {
		idx = 0
	}
	if idx >= len(cp) {
		idx = len(cp) - 1
	}
	return math.Round(cp[idx]*100) / 100
}
