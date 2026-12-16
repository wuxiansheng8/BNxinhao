package strategy

import (
	"fmt"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/shopspring/decimal"
	"github.com/wuxiansheng8/BNxinhao/backend/internal/domain"
)

// Matcher 负责策略规则匹配（DEC-06 最高优先级胜出）及策略/全局风控校验。
type Matcher struct {
	mu          sync.RWMutex
	strategies  []domain.Strategy
	globalRisk  domain.GlobalRiskSettings
	cooldownMap map[string]int64 // key: strategyID:asset -> unixSec
}

func NewMatcher(strats []domain.Strategy, risk domain.GlobalRiskSettings) *Matcher {
	m := &Matcher{
		globalRisk:  risk,
		cooldownMap: make(map[string]int64),
	}
	m.SetStrategies(strats)
	return m
}

func (m *Matcher) SetStrategies(strats []domain.Strategy) {
	cp := append([]domain.Strategy(nil), strats...)
	sort.Slice(cp, func(i, j int) bool {
		if cp[i].Priority == cp[j].Priority {
			return cp[i].ID < cp[j].ID
		}
		return cp[i].Priority < cp[j].Priority
	})
	m.mu.Lock()
	m.strategies = cp
	m.mu.Unlock()
}

func (m *Matcher) SetGlobalRisk(r domain.GlobalRiskSettings) {
	m.mu.Lock()
	m.globalRisk = r
	m.mu.Unlock()
}

func (m *Matcher) GetGlobalRisk() domain.GlobalRiskSettings {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.globalRisk
}

func (m *Matcher) Strategies() []domain.Strategy {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return append([]domain.Strategy(nil), m.strategies...)
}

// MatchResult 返回最高优先级命中策略、所有候选命中策略列表（供复盘）或未命中原因。
type MatchResult struct {
	Winner          *domain.Strategy
	AllMatchedNames []string
	RejectReason    string
}

// Match 对单条标准化事件执行优先级匹配。
func (m *Matcher) Match(ev domain.NormalizedEvent) MatchResult {
	m.mu.RLock()
	strats := m.strategies
	risk := m.globalRisk
	m.mu.RUnlock()

	if risk.EmergencyStop {
		return MatchResult{RejectReason: "系统处于紧急停机状态，禁止新开仓"}
	}
	if risk.PauseNewOrders {
		return MatchResult{RejectReason: "系统处于暂停新开仓状态"}
	}
	if ev.Asset == "" {
		return MatchResult{RejectReason: "未能提取明确币种"}
	}
	for _, bl := range risk.GlobalBlacklistAssets {
		if strings.EqualFold(bl, ev.Asset) {
			return MatchResult{RejectReason: fmt.Sprintf("币种 %s 在全局黑名单内", ev.Asset)}
		}
	}

	var matched []domain.Strategy
	var lastReason string
	now := time.Now().UTC()

	for _, st := range strats {
		if !st.Enabled {
			continue
		}
		ok, reason := matchOne(st, ev, now)
		if ok {
			matched = append(matched, st)
		} else if reason != "" {
			lastReason = fmt.Sprintf("[%s]%s", st.Name, reason)
		}
	}

	if len(matched) == 0 {
		if lastReason == "" {
			lastReason = "未命中任何已启用的策略规则"
		}
		return MatchResult{RejectReason: lastReason}
	}

	winner := matched[0]
	names := make([]string, 0, len(matched))
	for _, st := range matched {
		names = append(names, st.Name)
	}

	// 检查冷却期与单策略黑白名单
	if reason := m.checkStrategyRisk(winner, ev.Asset, now.Unix()); reason != "" {
		return MatchResult{AllMatchedNames: names, RejectReason: reason}
	}

	return MatchResult{
		Winner:          &winner,
		AllMatchedNames: names,
	}
}

func (m *Matcher) MarkCooldown(strategyID, asset string) {
	m.mu.Lock()
	m.cooldownMap[strategyID+":"+strings.ToUpper(asset)] = time.Now().UTC().Unix()
	m.mu.Unlock()
}

func (m *Matcher) checkStrategyRisk(st domain.Strategy, asset string, nowSec int64) string {
	upper := strings.ToUpper(asset)
	for _, bl := range st.Risk.BlacklistAssets {
		if strings.EqualFold(bl, upper) {
			return fmt.Sprintf("币种 %s 在策略 %s 黑名单内", upper, st.Name)
		}
	}
	if len(st.Risk.WhitelistAssets) > 0 {
		found := false
		for _, wl := range st.Risk.WhitelistAssets {
			if strings.EqualFold(wl, upper) {
				found = true
				break
			}
		}
		if !found {
			return fmt.Sprintf("币种 %s 不在策略 %s 白名单内", upper, st.Name)
		}
	}
	if st.Risk.CooldownSeconds > 0 {
		m.mu.RLock()
		lastTs := m.cooldownMap[st.ID+":"+upper]
		m.mu.RUnlock()
		if lastTs > 0 && nowSec-lastTs < int64(st.Risk.CooldownSeconds) {
			return fmt.Sprintf("币种 %s 处于策略冷却期内 (剩余 %d 秒)", upper, int64(st.Risk.CooldownSeconds)-(nowSec-lastTs))
		}
	}
	return ""
}

func matchOne(st domain.Strategy, ev domain.NormalizedEvent, now time.Time) (bool, string) {
	tr := st.Trigger
	if tr.Venue != "" && !strings.EqualFold(tr.Venue, ev.Venue) {
		return false, ""
	}
	if tr.EventType != "" && !strings.EqualFold(tr.EventType, string(ev.EventType)) {
		return false, ""
	}
	if len(tr.MarketScopes) > 0 && !containsFold(tr.MarketScopes, ev.MarketScope) {
		return false, "产品范围不匹配"
	}
	if len(tr.TargetTypes) > 0 && !containsFold(tr.TargetTypes, ev.TargetType) {
		return false, "目标类型不匹配"
	}
	if len(tr.AllowedEventStatus) > 0 && !containsFold(tr.AllowedEventStatus, ev.EventStatus) {
		return false, fmt.Sprintf("公告状态 %s 不在允许列表内", ev.EventStatus)
	}
	if len(tr.AllowedSources) > 0 && !containsFold(tr.AllowedSources, ev.Source) {
		return false, fmt.Sprintf("消息源 %s 未被策略允许", ev.Source)
	}
	if tr.MaxNewsAgeSeconds > 0 && !ev.PublishedAt.IsZero() {
		age := now.Sub(ev.PublishedAt).Seconds()
		if age > float64(tr.MaxNewsAgeSeconds) {
			return false, fmt.Sprintf("公告已过期 (发布于 %.1f 秒前，阈值 %d 秒)", age, tr.MaxNewsAgeSeconds)
		}
	}
	// 必含市场检查（AND 语义）
	if len(tr.RequiredMarkets) > 0 {
		if !ev.MarketComplete {
			return false, "公告未包含完整市场信息，暂不触发(保留后续官方源触发机会)"
		}
		for _, req := range tr.RequiredMarkets {
			if !containsFold(ev.QuoteMarkets, req) {
				return false, fmt.Sprintf("缺少必含市场 %s (当前仅含 %v)", req, ev.QuoteMarkets)
			}
		}
		if !tr.AllowExtraMarkets && len(ev.QuoteMarkets) > len(tr.RequiredMarkets) {
			return false, fmt.Sprintf("包含额外市场 %v 且策略禁止额外市场", ev.QuoteMarkets)
		}
	}
	return true, ""
}

func containsFold(slice []string, target string) bool {
	for _, s := range slice {
		if strings.EqualFold(strings.TrimSpace(s), strings.TrimSpace(target)) {
			return true
		}
	}
	return false
}

// ResolveDirection 解析最终交易方向（LONG / SHORT）。
func ResolveDirection(st domain.Strategy, ev domain.NormalizedEvent) string {
	dir := strings.ToUpper(strings.TrimSpace(st.Execution.Direction))
	if dir == "LONG" || dir == "SHORT" {
		return dir
	}
	// AUTO 使用事件默认方向
	switch ev.EventType {
	case domain.EventListing:
		return "LONG"
	case domain.EventDelisting, domain.EventWarning:
		return "SHORT"
	default:
		return ""
	}
}

// CheckChaseLimit 校验是否超过防追涨/追跌幅度限制。
func CheckChaseLimit(side string, curPrice, agoPrice, maxChasePct decimal.Decimal) (bool, decimal.Decimal) {
	if !maxChasePct.IsPositive() || !agoPrice.IsPositive() || !curPrice.IsPositive() {
		return true, decimal.Zero
	}
	pct := curPrice.Sub(agoPrice).Div(agoPrice).Mul(decimal.NewFromInt(100))
	if side == "LONG" {
		// 做多检查涨幅是否超出 maxChasePct
		if pct.GreaterThan(maxChasePct) {
			return false, pct
		}
	} else if side == "SHORT" {
		// 做空检查跌幅是否超出 maxChasePct (pct 为负)
		drop := pct.Neg()
		if drop.GreaterThan(maxChasePct) {
			return false, drop
		}
	}
	return true, pct
}
