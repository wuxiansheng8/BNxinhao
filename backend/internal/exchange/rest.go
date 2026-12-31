package exchange

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/shopspring/decimal"
	"github.com/wuxiansheng8/BNxinhao/backend/internal/domain"
)

const (
	binanceSpotBase    = "https://api.binance.com"
	binanceFuturesBase = "https://fapi.binance.com"
)

// BinanceREST 封装币安现货与 USDⓈ-M 合约 REST 接口（用于权限校验、缓存刷新、参数同步与状态对账）。
type BinanceREST struct {
	mu        sync.RWMutex
	keyType   string
	apiKey    string
	apiSecret string
	client    *http.Client
}

func NewBinanceREST(keyType, apiKey, apiSecret string) *BinanceREST {
	return &BinanceREST{
		keyType:   keyType,
		apiKey:    apiKey,
		apiSecret: apiSecret,
		client:    &http.Client{Timeout: 8 * time.Second},
	}
}

func (b *BinanceREST) UpdateKeys(keyType, apiKey, apiSecret string) {
	b.mu.Lock()
	b.keyType = keyType
	b.apiKey = apiKey
	b.apiSecret = apiSecret
	b.mu.Unlock()
}

func (b *BinanceREST) keys() (string, string, string) {
	b.mu.RLock()
	defer b.mu.RUnlock()
	return b.keyType, b.apiKey, b.apiSecret
}

func (b *BinanceREST) doPublic(ctx context.Context, base, path string) ([]byte, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, base+path, nil)
	if err != nil {
		return nil, err
	}
	resp, err := b.client.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(io.LimitReader(resp.Body, 64<<20))
	if resp.StatusCode >= 400 {
		return nil, fmt.Errorf("HTTP %d: %s", resp.StatusCode, string(body))
	}
	return body, nil
}

func (b *BinanceREST) doSigned(ctx context.Context, method, base, path string, params map[string]string) ([]byte, error) {
	keyType, apiKey, apiSecret := b.keys()
	if apiKey == "" || apiSecret == "" {
		return nil, fmt.Errorf("未配置币安 API 密钥")
	}
	if params == nil {
		params = make(map[string]string)
	}
	params["timestamp"] = strconv.FormatInt(time.Now().UTC().UnixMilli(), 10)
	if _, ok := params["recvWindow"]; !ok {
		params["recvWindow"] = "5000"
	}

	keys := make([]string, 0, len(params))
	for k := range params {
		keys = append(keys, k)
	}
	sort.Strings(keys)

	vals := make([]string, 0, len(keys))
	for _, k := range keys {
		vals = append(vals, url.QueryEscape(k)+"="+url.QueryEscape(params[k]))
	}
	qs := strings.Join(vals, "&")
	sig, err := SignPayload(keyType, apiSecret, qs)
	if err != nil {
		return nil, err
	}
	fullURL := fmt.Sprintf("%s%s?%s&signature=%s", base, path, qs, url.QueryEscape(sig))
	req, err := http.NewRequestWithContext(ctx, method, fullURL, nil)
	if err != nil {
		return nil, err
	}
	req.Header.Set("X-MBX-APIKEY", apiKey)
	resp, err := b.client.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(io.LimitReader(resp.Body, 4<<20))
	if resp.StatusCode >= 400 {
		var bErr struct {
			Code int    `json:"code"`
			Msg  string `json:"msg"`
		}
		if json.Unmarshal(body, &bErr) == nil && bErr.Code != 0 {
			return nil, &APIError{Code: bErr.Code, Msg: bErr.Msg}
		}
		return nil, fmt.Errorf("HTTP %d: %s", resp.StatusCode, string(body))
	}
	return body, nil
}

// CheckPermissionsAndPositionMode 按 DEC-07 检测提现权限（高危拦截）、合约/现货权限、IP 限制与单双向持仓模式。
func (b *BinanceREST) CheckPermissionsAndPositionMode(ctx context.Context) (domain.BinancePermissionReport, error) {
	var rep domain.BinancePermissionReport
	body, err := b.doSigned(ctx, http.MethodGet, binanceSpotBase, "/sapi/v1/account/apiRestrictions", nil)
	if err != nil {
		return rep, fmt.Errorf("查询币安 API 权限失败: %w", err)
	}
	var raw struct {
		IPRestrict                 bool `json:"ipRestrict"`
		EnableWithdrawals          bool `json:"enableWithdrawals"`
		EnableFutures              bool `json:"enableFutures"`
		EnableSpotAndMarginTrading bool `json:"enableSpotAndMarginTrading"`
	}
	if err := json.Unmarshal(body, &raw); err != nil {
		return rep, err
	}
	rep.IPRestrict = raw.IPRestrict
	rep.EnableWithdrawals = raw.EnableWithdrawals
	rep.EnableFutures = raw.EnableFutures
	rep.EnableSpot = raw.EnableSpotAndMarginTrading

	if rep.EnableWithdrawals {
		rep.Valid = false
		rep.Message = "高危安全拦截：检测到该 API Key 开启了「提现权限」! 请先在币安关闭提现权限后再保存。"
		return rep, nil
	}

	if rep.EnableFutures {
		posBody, err := b.doSigned(ctx, http.MethodGet, binanceFuturesBase, "/fapi/v1/positionSide/dual", nil)
		if err == nil {
			var pm struct {
				DualSidePosition bool `json:"dualSidePosition"`
			}
			if json.Unmarshal(posBody, &pm) == nil {
				rep.DualSidePosition = pm.DualSidePosition
			}
		}
	}

	rep.Valid = true
	if !rep.EnableFutures && !rep.EnableSpot {
		rep.Message = "警告：未开启任何交易权限（合约与现货均未启用），无法自动下单。"
	} else {
		rep.Message = "安全检测通过（无提现权限）"
	}
	return rep, nil
}

// FetchUSDTFuturesRules 严格按 DEC-04 过滤 USDT 本位永续合约。
func (b *BinanceREST) FetchUSDTFuturesRules(ctx context.Context) ([]domain.SymbolRule, error) {
	body, err := b.doPublic(ctx, binanceFuturesBase, "/fapi/v1/exchangeInfo")
	if err != nil {
		return nil, err
	}
	var info struct {
		Symbols []struct {
			Symbol            string   `json:"symbol"`
			BaseAsset         string   `json:"baseAsset"`
			QuoteAsset        string   `json:"quoteAsset"`
			MarginAsset       string   `json:"marginAsset"`
			ContractType      string   `json:"contractType"`
			Status            string   `json:"status"`
			UnderlyingType    string   `json:"underlyingType"`
			UnderlyingSubType []string `json:"underlyingSubType"`
			PricePrecision    int      `json:"pricePrecision"`
			QuantityPrecision int      `json:"quantityPrecision"`
			Filters           []struct {
				FilterType string `json:"filterType"`
				TickSize   string `json:"tickSize"`
				StepSize   string `json:"stepSize"`
				MinQty     string `json:"minQty"`
				Notional   string `json:"notional"`
			} `json:"filters"`
		} `json:"symbols"`
	}
	if err := json.Unmarshal(body, &info); err != nil {
		return nil, err
	}

	out := make([]domain.SymbolRule, 0, len(info.Symbols))
	for _, s := range info.Symbols {
		// DEC-04 严格过滤：仅做纯加密货币 USDT 本位永续合约，彻底排除交割、USDC 及股票/大宗商品/指数等 TradFi 合约
		if !isAllowedCryptoUSDTPerp(s.QuoteAsset, s.MarginAsset, s.ContractType, s.Status, s.UnderlyingType, s.UnderlyingSubType) {
			continue
		}
		rule := domain.SymbolRule{
			Symbol:         s.Symbol,
			BaseAsset:      s.BaseAsset,
			MarketType:     "FUTURES",
			Status:         s.Status,
			PricePrecision: s.PricePrecision,
			QtyPrecision:   s.QuantityPrecision,
			MinNotional:    decimal.NewFromInt(5),
		}
		for _, f := range s.Filters {
			switch f.FilterType {
			case "PRICE_FILTER":
				rule.TickSize, _ = decimal.NewFromString(f.TickSize)
			case "LOT_SIZE":
				rule.StepSize, _ = decimal.NewFromString(f.StepSize)
				rule.MinQty, _ = decimal.NewFromString(f.MinQty)
			case "MIN_NOTIONAL":
				if f.Notional != "" {
					rule.MinNotional, _ = decimal.NewFromString(f.Notional)
				}
			}
		}
		out = append(out, rule)
	}
	return out, nil
}

// isAllowedCryptoUSDTPerp 严格校验 DEC-04：仅放行纯加密货币(COIN) USDT 本位永续合约，排除股票(EQUITY/STOCK)、大宗商品、指数及 TradFi 合约。
func isAllowedCryptoUSDTPerp(quoteAsset, marginAsset, contractType, status, underlyingType string, subTypes []string) bool {
	if quoteAsset != "USDT" || marginAsset != "USDT" || contractType != "PERPETUAL" || status != "TRADING" {
		return false
	}
	if !strings.EqualFold(strings.TrimSpace(underlyingType), "COIN") {
		return false
	}
	for _, st := range subTypes {
		low := strings.ToLower(strings.TrimSpace(st))
		if strings.Contains(low, "stock") ||
			strings.Contains(low, "equity") ||
			strings.Contains(low, "tradfi") ||
			strings.Contains(low, "commodity") ||
			strings.Contains(low, "forex") ||
			strings.Contains(low, "etf") {
			return false
		}
	}
	return true
}

// FetchUSDTSpotRules 严格按 DEC-04 过滤 USDT 现货交易对（附带 symbolStatus=TRADING 缩小响应体积并提速）。
func (b *BinanceREST) FetchUSDTSpotRules(ctx context.Context) ([]domain.SymbolRule, error) {
	body, err := b.doPublic(ctx, binanceSpotBase, "/api/v3/exchangeInfo?permissions=SPOT&symbolStatus=TRADING")
	if err != nil {
		return nil, err
	}
	var info struct {
		Symbols []struct {
			Symbol               string `json:"symbol"`
			BaseAsset            string `json:"baseAsset"`
			QuoteAsset           string `json:"quoteAsset"`
			Status               string `json:"status"`
			IsSpotTradingAllowed bool   `json:"isSpotTradingAllowed"`
			Filters              []struct {
				FilterType  string `json:"filterType"`
				TickSize    string `json:"tickSize"`
				StepSize    string `json:"stepSize"`
				MinQty      string `json:"minQty"`
				MinNotional string `json:"minNotional"`
			} `json:"filters"`
		} `json:"symbols"`
	}
	if err := json.Unmarshal(body, &info); err != nil {
		return nil, err
	}

	out := make([]domain.SymbolRule, 0, len(info.Symbols))
	for _, s := range info.Symbols {
		// DEC-04 严格过滤
		if s.QuoteAsset != "USDT" || s.Status != "TRADING" || !s.IsSpotTradingAllowed {
			continue
		}
		rule := domain.SymbolRule{
			Symbol:      s.Symbol,
			BaseAsset:   s.BaseAsset,
			MarketType:  "SPOT",
			Status:      s.Status,
			MinNotional: decimal.NewFromInt(5),
		}
		for _, f := range s.Filters {
			switch f.FilterType {
			case "PRICE_FILTER":
				rule.TickSize, _ = decimal.NewFromString(f.TickSize)
			case "LOT_SIZE":
				rule.StepSize, _ = decimal.NewFromString(f.StepSize)
				rule.MinQty, _ = decimal.NewFromString(f.MinQty)
			case "NOTIONAL", "MIN_NOTIONAL":
				if f.MinNotional != "" {
					rule.MinNotional, _ = decimal.NewFromString(f.MinNotional)
				}
			}
		}
		out = append(out, rule)
	}
	return out, nil
}

// SyncSymbolLeverageAndMargin 设置指定合约杠杆倍数与保证金模式，超限自动降档并返回实际生效杠杆与探测到的最大允许杠杆。
func (b *BinanceREST) SyncSymbolLeverageAndMargin(ctx context.Context, symbol string, targetLeverage int, marginType string) (appliedLev int, maxAllowedLev int, err error) {
	// 1. 保证金模式（若已相同会返回 -4046，视为成功）
	_, err = b.doSigned(ctx, http.MethodPost, binanceFuturesBase, "/fapi/v1/marginType", map[string]string{
		"symbol":     symbol,
		"marginType": marginType,
	})
	if err != nil && !strings.Contains(err.Error(), "-4046") {
		// 若有持仓/挂单无法修改保证金模式(-4048/-4047)则跳过报错继续同步杠杆
		if !strings.Contains(err.Error(), "-4048") && !strings.Contains(err.Error(), "-4047") {
			return 0, 0, err
		}
	}

	// 2. 杠杆同步，若超过交易对最大杠杆(-4028)则自动向下回退尝试并记录探测上限
	clamped := false
	for lev := targetLeverage; lev >= 1; {
		_, err := b.doSigned(ctx, http.MethodPost, binanceFuturesBase, "/fapi/v1/leverage", map[string]string{
			"symbol":   symbol,
			"leverage": strconv.Itoa(lev),
		})
		if err == nil {
			if clamped {
				return lev, lev, nil
			}
			return lev, 0, nil
		}
		if strings.Contains(err.Error(), "-4028") && lev > 1 {
			clamped = true
			if lev > 20 {
				lev = 20
			} else if lev > 10 {
				lev = 10
			} else if lev > 5 {
				lev = 5
			} else {
				lev--
			}
			continue
		}
		return 0, 0, err
	}
	return 0, 0, fmt.Errorf("同步 %s 杠杆失败", symbol)
}

// FetchBalances 获取币安合约及现货 USDT 可用余额。
func (b *BinanceREST) FetchBalances(ctx context.Context) (futuresUSDT, spotUSDT decimal.Decimal, err error) {
	if fBody, e := b.doSigned(ctx, http.MethodGet, binanceFuturesBase, "/fapi/v2/balance", nil); e == nil {
		var rows []struct {
			Asset            string `json:"asset"`
			AvailableBalance string `json:"availableBalance"`
		}
		if json.Unmarshal(fBody, &rows) == nil {
			for _, r := range rows {
				if r.Asset == "USDT" {
					futuresUSDT, _ = decimal.NewFromString(r.AvailableBalance)
					break
				}
			}
		}
	}
	if sBody, e := b.doSigned(ctx, http.MethodGet, binanceSpotBase, "/api/v3/account", nil); e == nil {
		var acc struct {
			Balances []struct {
				Asset string `json:"asset"`
				Free  string `json:"free"`
			} `json:"balances"`
		}
		if json.Unmarshal(sBody, &acc) == nil {
			for _, r := range acc.Balances {
				if r.Asset == "USDT" {
					spotUSDT, _ = decimal.NewFromString(r.Free)
					break
				}
			}
		}
	}
	return futuresUSDT, spotUSDT, nil
}

// QueryOrder 用于 UNKNOWN 状态对账查询订单真实状态。
func (b *BinanceREST) QueryOrder(ctx context.Context, marketType, symbol, clientOrderID string) (OrderResponse, error) {
	var base, path string
	if marketType == "SPOT" {
		base, path = binanceSpotBase, "/api/v3/order"
	} else {
		base, path = binanceFuturesBase, "/fapi/v1/order"
	}
	body, err := b.doSigned(ctx, http.MethodGet, base, path, map[string]string{
		"symbol":            symbol,
		"origClientOrderId": clientOrderID,
	})
	if err != nil {
		return OrderResponse{}, err
	}
	return parseOrderJSON(body)
}

// FuturesPositionItem 表示币安合约账户中的单条实际持仓记录。
type FuturesPositionItem struct {
	Symbol           string
	PositionSide     string // BOTH, LONG, SHORT
	PositionAmt      decimal.Decimal
	LiquidationPrice decimal.Decimal
	MarkPrice        decimal.Decimal
}

// SpotAssetBalance 表示币安现货账户中单个币种的可用与冻结余额。
type SpotAssetBalance struct {
	Asset  string
	Free   decimal.Decimal
	Locked decimal.Decimal
	Total  decimal.Decimal
}

// FetchAllActiveFuturesPositions 一次性拉取该币安账户所有非零合约仓位（供启动对账核实机器人仓位并识别手动仓位）。
func (b *BinanceREST) FetchAllActiveFuturesPositions(ctx context.Context) ([]FuturesPositionItem, error) {
	body, err := b.doSigned(ctx, http.MethodGet, binanceFuturesBase, "/fapi/v2/positionRisk", nil)
	if err != nil {
		return nil, err
	}
	var rows []struct {
		Symbol           string `json:"symbol"`
		PositionSide     string `json:"positionSide"`
		PositionAmt      string `json:"positionAmt"`
		LiquidationPrice string `json:"liquidationPrice"`
		MarkPrice        string `json:"markPrice"`
	}
	if err := json.Unmarshal(body, &rows); err != nil {
		return nil, err
	}
	out := make([]FuturesPositionItem, 0)
	for _, r := range rows {
		a, _ := decimal.NewFromString(r.PositionAmt)
		if a.IsZero() {
			continue
		}
		lp, _ := decimal.NewFromString(r.LiquidationPrice)
		mp, _ := decimal.NewFromString(r.MarkPrice)
		out = append(out, FuturesPositionItem{
			Symbol:           strings.ToUpper(r.Symbol),
			PositionSide:     strings.ToUpper(r.PositionSide),
			PositionAmt:      a,
			LiquidationPrice: lp,
			MarkPrice:        mp,
		})
	}
	return out, nil
}

// FetchSpotAssetBalances 拉取币安现货账户所有币种的实际余额（free + locked），用于核对机器人记录的现货持仓。
func (b *BinanceREST) FetchSpotAssetBalances(ctx context.Context) (map[string]SpotAssetBalance, error) {
	body, err := b.doSigned(ctx, http.MethodGet, binanceSpotBase, "/api/v3/account", nil)
	if err != nil {
		return nil, err
	}
	var acc struct {
		Balances []struct {
			Asset  string `json:"asset"`
			Free   string `json:"free"`
			Locked string `json:"locked"`
		} `json:"balances"`
	}
	if err := json.Unmarshal(body, &acc); err != nil {
		return nil, err
	}
	out := make(map[string]SpotAssetBalance, len(acc.Balances))
	for _, r := range acc.Balances {
		f, _ := decimal.NewFromString(r.Free)
		l, _ := decimal.NewFromString(r.Locked)
		tot := f.Add(l)
		if !tot.IsPositive() {
			continue
		}
		asset := strings.ToUpper(r.Asset)
		out[asset] = SpotAssetBalance{
			Asset:  asset,
			Free:   f,
			Locked: l,
			Total:  tot,
		}
	}
	return out, nil
}

// FetchFuturesPositionRisk 获取当前合约实际持仓数量、开仓均价、强平价与标记价（兼容单向 BOTH 与双向 LONG/SHORT 精确匹配）。
func (b *BinanceREST) FetchFuturesPositionRisk(ctx context.Context, symbol, expectedSide string) (amt, entryPrice, liqPrice, markPrice decimal.Decimal, err error) {
	params := map[string]string{}
	if symbol != "" {
		params["symbol"] = symbol
	}
	body, err := b.doSigned(ctx, http.MethodGet, binanceFuturesBase, "/fapi/v2/positionRisk", params)
	if err != nil {
		return decimal.Zero, decimal.Zero, decimal.Zero, decimal.Zero, err
	}
	var rows []struct {
		Symbol           string `json:"symbol"`
		PositionSide     string `json:"positionSide"`
		PositionAmt      string `json:"positionAmt"`
		EntryPrice       string `json:"entryPrice"`
		LiquidationPrice string `json:"liquidationPrice"`
		MarkPrice        string `json:"markPrice"`
	}
	if err := json.Unmarshal(body, &rows); err != nil {
		return decimal.Zero, decimal.Zero, decimal.Zero, decimal.Zero, err
	}
	for _, r := range rows {
		if symbol != "" && r.Symbol != symbol {
			continue
		}
		if expectedSide != "" && r.PositionSide != "BOTH" && !strings.EqualFold(r.PositionSide, expectedSide) {
			continue
		}
		a, _ := decimal.NewFromString(r.PositionAmt)
		ep, _ := decimal.NewFromString(r.EntryPrice)
		lp, _ := decimal.NewFromString(r.LiquidationPrice)
		mp, _ := decimal.NewFromString(r.MarkPrice)
		if !a.IsZero() {
			return a, ep, lp, mp, nil
		}
		amt, entryPrice, liqPrice, markPrice = a, ep, lp, mp
	}
	return amt, entryPrice, liqPrice, markPrice, nil
}

// OrderResponse 统一币安下单/查单响应结构。
type OrderResponse struct {
	OrderID       string          `json:"orderId_str"`
	ClientOrderID string          `json:"clientOrderId"`
	Symbol        string          `json:"symbol"`
	Status        string          `json:"status"`
	ExecutedQty   decimal.Decimal `json:"executedQty"`
	AvgPrice      decimal.Decimal `json:"avgPrice"`
	CumQuote      decimal.Decimal `json:"cummulativeQuoteQty"`
}

func parseOrderJSON(raw []byte) (OrderResponse, error) {
	var r struct {
		OrderID             int64  `json:"orderId"`
		ClientOrderID       string `json:"clientOrderId"`
		Symbol              string `json:"symbol"`
		Status              string `json:"status"`
		ExecutedQty         string `json:"executedQty"`
		AvgPrice            string `json:"avgPrice"`
		CumQuote            string `json:"cumQuote"`
		CummulativeQuoteQty string `json:"cummulativeQuoteQty"`
		Price               string `json:"price"`
	}
	if err := json.Unmarshal(raw, &r); err != nil {
		return OrderResponse{}, err
	}
	eq, _ := decimal.NewFromString(r.ExecutedQty)
	avg, _ := decimal.NewFromString(r.AvgPrice)
	cqStr := r.CumQuote
	if cqStr == "" {
		cqStr = r.CummulativeQuoteQty
	}
	cq, _ := decimal.NewFromString(cqStr)
	if !avg.IsPositive() && eq.IsPositive() && cq.IsPositive() {
		avg = cq.Div(eq)
	}
	if !avg.IsPositive() && eq.IsPositive() {
		avg, _ = decimal.NewFromString(r.Price)
	}
	return OrderResponse{
		OrderID:       strconv.FormatInt(r.OrderID, 10),
		ClientOrderID: r.ClientOrderID,
		Symbol:        r.Symbol,
		Status:        r.Status,
		ExecutedQty:   eq,
		AvgPrice:      avg,
		CumQuote:      cq,
	}, nil
}
