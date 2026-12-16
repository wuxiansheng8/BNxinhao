package market

import (
	"context"
	"strings"
	"sync"
	"time"

	"github.com/shopspring/decimal"
	"github.com/wuxiansheng8/BNxinhao/backend/internal/domain"
	"github.com/wuxiansheng8/BNxinhao/backend/internal/logger"
)

// ExchangeInfoProvider 定义与交易所拉取规则及预同步杠杆的解耦接口。
type ExchangeInfoProvider interface {
	FetchUSDTFuturesRules(ctx context.Context) ([]domain.SymbolRule, error)
	FetchUSDTSpotRules(ctx context.Context) ([]domain.SymbolRule, error)
	SyncSymbolLeverageAndMargin(ctx context.Context, symbol string, leverage int, marginType string) (appliedLev int, maxAllowedLev int, err error)
}

// SymbolCache 维护符合 DEC-04 严格过滤的币安 USDT 合约/现货映射与 TradingConfigCache。
type SymbolCache struct {
	mu            sync.RWMutex
	futuresByBase map[string]*domain.SymbolRule
	spotByBase    map[string]*domain.SymbolRule
	futuresBySym  map[string]*domain.SymbolRule
	spotBySym     map[string]*domain.SymbolRule
	lastUpdatedMs int64
	lastErr       string
	log           *logger.Logger
}

func NewSymbolCache(log *logger.Logger) *SymbolCache {
	return &SymbolCache{
		futuresByBase: make(map[string]*domain.SymbolRule),
		spotByBase:    make(map[string]*domain.SymbolRule),
		futuresBySym:  make(map[string]*domain.SymbolRule),
		spotBySym:     make(map[string]*domain.SymbolRule),
		log:           log,
	}
}

// Refresh 从币安拉取全量合约与现货交易对，并严格按 DEC-04 过滤保留 USDT 交易对。
func (c *SymbolCache) Refresh(ctx context.Context, provider ExchangeInfoProvider) error {
	futRules, err := provider.FetchUSDTFuturesRules(ctx)
	if err != nil {
		c.mu.Lock()
		c.lastErr = "刷新合约交易对失败: " + err.Error()
		c.mu.Unlock()
		return err
	}
	spotRules, err := provider.FetchUSDTSpotRules(ctx)
	if err != nil {
		c.mu.Lock()
		c.lastErr = "刷新现货交易对失败: " + err.Error()
		c.mu.Unlock()
		return err
	}

	c.mu.Lock()
	oldFut := c.futuresBySym
	newFutByBase := make(map[string]*domain.SymbolRule, len(futRules))
	newFutBySym := make(map[string]*domain.SymbolRule, len(futRules))
	for i := range futRules {
		r := futRules[i]
		if old, ok := oldFut[r.Symbol]; ok {
			r.CurrentLeverage = old.CurrentLeverage
			r.CurrentMarginType = old.CurrentMarginType
			r.ConfigSynced = old.ConfigSynced
			if old.MaxLeverage > 0 {
				r.MaxLeverage = old.MaxLeverage
			}
		}
		ptr := &r
		newFutBySym[r.Symbol] = ptr
		// 统一映射 PEPE -> 1000PEPEUSDT 以及标准 ABC -> ABCUSDT
		base := strings.ToUpper(r.BaseAsset)
		newFutByBase[base] = ptr
		for _, prefix := range []string{"1000000", "10000", "1000"} {
			if strings.HasPrefix(base, prefix) && len(base) > len(prefix) {
				stripped := strings.TrimPrefix(base, prefix)
				if _, exists := newFutByBase[stripped]; !exists {
					newFutByBase[stripped] = ptr
				}
			}
		}
	}

	newSpotByBase := make(map[string]*domain.SymbolRule, len(spotRules))
	newSpotBySym := make(map[string]*domain.SymbolRule, len(spotRules))
	for i := range spotRules {
		r := spotRules[i]
		ptr := &r
		newSpotBySym[r.Symbol] = ptr
		newSpotByBase[strings.ToUpper(r.BaseAsset)] = ptr
	}

	c.futuresByBase = newFutByBase
	c.futuresBySym = newFutBySym
	c.spotByBase = newSpotByBase
	c.spotBySym = newSpotBySym
	c.lastUpdatedMs = time.Now().UTC().UnixMilli()
	c.lastErr = ""
	c.mu.Unlock()

	c.log.Info("系统", "", "币安交易对缓存已刷新：USDT永续合约 %d 个，USDT现货 %d 个", len(newFutBySym), len(newSpotBySym))
	return nil
}

// ResolveFutures 根据原始币种名称（如 PEPE 或 1000PEPE）查询可用的 USDT 永续合约。
func (c *SymbolCache) ResolveFutures(asset string) (domain.SymbolRule, bool) {
	c.mu.RLock()
	defer c.mu.RUnlock()
	r, ok := c.futuresByBase[strings.ToUpper(strings.TrimSpace(asset))]
	if !ok || r.Status != "TRADING" {
		return domain.SymbolRule{}, false
	}
	return *r, true
}

// ResolveSpot 根据币种名称查询可用的 USDT 现货交易对。
func (c *SymbolCache) ResolveSpot(asset string) (domain.SymbolRule, bool) {
	c.mu.RLock()
	defer c.mu.RUnlock()
	r, ok := c.spotByBase[strings.ToUpper(strings.TrimSpace(asset))]
	if !ok || r.Status != "TRADING" {
		return domain.SymbolRule{}, false
	}
	return *r, true
}

func (c *SymbolCache) AllFuturesSymbols() []string {
	c.mu.RLock()
	defer c.mu.RUnlock()
	out := make([]string, 0, len(c.futuresBySym))
	for sym := range c.futuresBySym {
		out = append(out, sym)
	}
	return out
}

func (c *SymbolCache) AllSpotSymbols() []string {
	c.mu.RLock()
	defer c.mu.RUnlock()
	out := make([]string, 0, len(c.spotBySym))
	for sym := range c.spotBySym {
		out = append(out, sym)
	}
	return out
}

func (c *SymbolCache) Snapshot() (rules []domain.SymbolRule, updatedAtMs int64, lastErr string) {
	c.mu.RLock()
	defer c.mu.RUnlock()
	rules = make([]domain.SymbolRule, 0, len(c.futuresBySym)+len(c.spotBySym))
	for _, r := range c.futuresBySym {
		rules = append(rules, *r)
	}
	for _, r := range c.spotBySym {
		rules = append(rules, *r)
	}
	return rules, c.lastUpdatedMs, c.lastErr
}

// RecordSyncedConfig 记录某个账户预同步合约杠杆后探测到的交易所上限与摘要展示状态。
func (c *SymbolCache) RecordSyncedConfig(symbol string, appliedLev, maxAllowedLev int, marginType string) {
	c.mu.Lock()
	if r, ok := c.futuresBySym[symbol]; ok {
		r.CurrentLeverage = appliedLev
		if maxAllowedLev > 0 {
			r.MaxLeverage = maxAllowedLev
		}
		r.CurrentMarginType = marginType
		r.ConfigSynced = true
	}
	c.mu.Unlock()
}

// MaxLeverageOf 查询某个 USDT 永续合约已知的最大允许杠杆（0 表示尚未受限探测）。
func (c *SymbolCache) MaxLeverageOf(symbol string) int {
	c.mu.RLock()
	defer c.mu.RUnlock()
	if r, ok := c.futuresBySym[symbol]; ok {
		return r.MaxLeverage
	}
	return 0
}

// PreSyncFuturesConfigs 按 DEC-12 后台低频预同步合约杠杆与保证金模式至 TradingConfigCache。
func (c *SymbolCache) PreSyncFuturesConfigs(ctx context.Context, provider ExchangeInfoProvider, targetLeverage int, marginType string, onDone func()) {
	if targetLeverage <= 0 {
		targetLeverage = 3
	}
	if marginType == "" {
		marginType = "CROSSED"
	}
	syms := c.AllFuturesSymbols()
	syncedCount := 0
	for _, sym := range syms {
		if ctx.Err() != nil {
			return
		}
		c.mu.RLock()
		cur := c.futuresBySym[sym]
		already := cur != nil && cur.ConfigSynced &&
			(cur.CurrentLeverage == targetLeverage || (cur.MaxLeverage > 0 && cur.CurrentLeverage == cur.MaxLeverage && targetLeverage >= cur.MaxLeverage)) &&
			cur.CurrentMarginType == marginType
		c.mu.RUnlock()
		if already {
			continue
		}

		appliedLev, maxAllowedLev, err := provider.SyncSymbolLeverageAndMargin(ctx, sym, targetLeverage, marginType)
		if err == nil {
			c.mu.Lock()
			if r, ok := c.futuresBySym[sym]; ok {
				r.CurrentLeverage = appliedLev
				if maxAllowedLev > 0 {
					r.MaxLeverage = maxAllowedLev
				}
				r.CurrentMarginType = marginType
				r.ConfigSynced = true
			}
			c.mu.Unlock()
			syncedCount++
		}
		// 控制频次防止触发币安 REST 限流
		select {
		case <-ctx.Done():
			return
		case <-time.After(120 * time.Millisecond):
		}
	}
	if syncedCount > 0 {
		c.log.Info("系统", "", "TradingConfigCache 预同步完成：已更新 %d 个 USDT 永续合约杠杆(%dx)/模式(%s)", syncedCount, targetLeverage, marginType)
		if onDone != nil {
			onDone()
		}
	}
}

// FloorStep 按交易所步长向下精确截断数量或价格，绝不使用 float64。
func FloorStep(val, step decimal.Decimal) decimal.Decimal {
	if !step.IsPositive() {
		return val
	}
	return val.Div(step).Floor().Mul(step)
}

// CeilStep 按交易所步长向上精确进位（如保护滑点或止盈价）。
func CeilStep(val, step decimal.Decimal) decimal.Decimal {
	if !step.IsPositive() {
		return val
	}
	return val.Div(step).Ceil().Mul(step)
}
