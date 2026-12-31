package exchange

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/google/uuid"
	"github.com/gorilla/websocket"
	"github.com/shopspring/decimal"
	"github.com/wuxiansheng8/BNxinhao/backend/internal/domain"
	"github.com/wuxiansheng8/BNxinhao/backend/internal/logger"
)

// UserStreamEvent 统一合约 ORDER_TRADE_UPDATE 与现货 executionReport 成交回报。
type UserStreamEvent struct {
	MarketType      string
	Symbol          string
	ClientOrderID   string
	OrderID         string
	TradeID         string
	OrderStatus     string
	ExecutedQty     decimal.Decimal // 累计成交数量
	LastFilledQty   decimal.Decimal
	LastFilledPrice decimal.Decimal
	AvgPrice        decimal.Decimal
	Commission      decimal.Decimal
	CommissionAsset string
	EventTimeMs     int64
}

// APIError 表示币安明确返回的业务拒绝错误（订单确定未成交，区别于网络超时 UNKNOWN）。
type APIError struct {
	Code int
	Msg  string
}

func (e *APIError) Error() string {
	return fmt.Sprintf("code=%d msg=%s", e.Code, e.Msg)
}

// IsOrderNotFound 判断是否为币安明确返回的“查无此单 / 订单已不在挂单簿”(-2013 / -2011)。
func IsOrderNotFound(err error) bool {
	var apiErr *APIError
	if errors.As(err, &apiErr) {
		return apiErr.Code == -2013 || apiErr.Code == -2011
	}
	return false
}

// IsExplicitReject 判断错误是否为交易所明确拒绝（非网络/超时未知状态）。
func IsExplicitReject(err error) bool {
	var apiErr *APIError
	if errors.As(err, &apiErr) {
		// -1001/-1003/-1007 等内部未知超时仍需对账，其余业务错误码(如 -2010/-2019/-4164/-1100/-1111)明确未成交
		switch apiErr.Code {
		case -1001, -1007, 503:
			return false
		default:
			return true
		}
	}
	return false
}

type wsAPIResponse struct {
	ID     string          `json:"id"`
	Status int             `json:"status"`
	Result json.RawMessage `json:"result"`
	Error  *struct {
		Code int    `json:"code"`
		Msg  string `json:"msg"`
	} `json:"error"`
	Event json.RawMessage `json:"event"` // 现货 ws-api/v3 userDataStream 推送事件
}

type wsClient struct {
	name        string
	accountTag  string
	marketType  string
	endpoint    string
	log         *logger.Logger

	keyMu     sync.RWMutex
	keyType   string
	apiKey    string
	apiSecret string

	connMu       sync.Mutex
	conn         *websocket.Conn
	authedEd25519 bool

	pendMu  sync.Mutex
	pending map[string]chan wsAPIResponse

	stateMu   sync.RWMutex
	connected bool
	latencyMs int64
	lastMsgAt int64
	lastErr   string

	onUserEvent func(UserStreamEvent)
}

func newWSClient(name, accountTag, marketType, endpoint string, log *logger.Logger, onUserEvent func(UserStreamEvent)) *wsClient {
	return &wsClient{
		name:        name,
		accountTag:  accountTag,
		marketType:  marketType,
		endpoint:    endpoint,
		log:         log,
		pending:     make(map[string]chan wsAPIResponse),
		onUserEvent: onUserEvent,
	}
}

func (w *wsClient) setKeys(keyType, apiKey, apiSecret string) {
	w.keyMu.Lock()
	w.keyType = strings.ToUpper(strings.TrimSpace(keyType))
	w.apiKey = strings.TrimSpace(apiKey)
	w.apiSecret = strings.TrimSpace(apiSecret)
	w.keyMu.Unlock()
}

func (w *wsClient) getKeys() (string, string, string) {
	w.keyMu.RLock()
	defer w.keyMu.RUnlock()
	return w.keyType, w.apiKey, w.apiSecret
}

func (w *wsClient) status(label string) domain.SourceHealth {
	w.stateMu.RLock()
	defer w.stateMu.RUnlock()
	_, key, sec := w.getKeys()
	enabled := key != "" && sec != ""
	errMsg := w.lastErr
	if !enabled {
		errMsg = "未配置币安 API 密钥"
	}
	return domain.SourceHealth{
		Name:          w.name,
		Label:         label,
		Enabled:       enabled,
		Connected:     w.connected,
		LatencyMs:     w.latencyMs,
		LastMessageAt: w.lastMsgAt,
		LastError:     errMsg,
	}
}

const minStableWSSession = 10 * time.Second

func (w *wsClient) runLoop(ctx context.Context) {
	backoff := time.Second
	for {
		if ctx.Err() != nil {
			return
		}
		_, key, sec := w.getKeys()
		if key == "" || sec == "" {
			w.stateMu.Lock()
			w.connected = false
			w.stateMu.Unlock()
			select {
			case <-ctx.Done():
				return
			case <-time.After(3 * time.Second):
			}
			continue
		}

		wasStable, err := w.runSession(ctx)
		w.stateMu.Lock()
		w.connected = false
		if err != nil && ctx.Err() == nil {
			w.lastErr = err.Error()
		}
		w.stateMu.Unlock()
		if ctx.Err() != nil {
			return
		}
		if wasStable {
			// 仅当本次会话曾稳定在线 >=10s（如 23 小时例行轮换）时重置退避为 1s；握手后 <10s 闪断则走指数退避防重连风暴
			backoff = time.Second
		}
		w.log.Warn("交易", "", "%s%s WS 连接断开 (%v)，%s 后重连", w.accountPrefix(), w.marketType, err, backoff)
		select {
		case <-ctx.Done():
			return
		case <-time.After(backoff):
		}
		if backoff < 15*time.Second {
			backoff *= 2
			if backoff > 15*time.Second {
				backoff = 15 * time.Second
			}
		}
	}
}

func (w *wsClient) runSession(ctx context.Context) (bool, error) {
	dialer := websocket.Dialer{HandshakeTimeout: 10 * time.Second}
	conn, _, err := dialer.DialContext(ctx, w.endpoint, nil)
	if err != nil {
		return false, err
	}
	defer func() {
		w.connMu.Lock()
		if w.conn == conn {
			w.conn = nil
			w.authedEd25519 = false
		}
		w.connMu.Unlock()
		_ = conn.Close()
		// 唤醒所有在途等待响应的协程
		w.pendMu.Lock()
		for id, ch := range w.pending {
			close(ch)
			delete(w.pending, id)
		}
		w.pendMu.Unlock()
	}()

	w.connMu.Lock()
	w.conn = conn
	w.authedEd25519 = false
	w.connMu.Unlock()

	var pongMu sync.Mutex
	var lastPingAt time.Time
	conn.SetPongHandler(func(string) error {
		pongMu.Lock()
		if !lastPingAt.IsZero() {
			rtt := time.Since(lastPingAt).Milliseconds()
			w.stateMu.Lock()
			w.latencyMs = rtt
			w.stateMu.Unlock()
		}
		pongMu.Unlock()
		return nil
	})

	sCtx, sCancel := context.WithTimeout(ctx, 23*time.Hour)
	defer sCancel()

	readErrCh := make(chan error, 1)
	go func() {
		for {
			_, data, err := conn.ReadMessage()
			if err != nil {
				readErrCh <- err
				return
			}
			w.stateMu.Lock()
			w.lastMsgAt = time.Now().UTC().UnixMilli()
			w.stateMu.Unlock()

			var resp wsAPIResponse
			if json.Unmarshal(data, &resp) != nil {
				continue
			}
			if resp.ID != "" {
				w.pendMu.Lock()
				ch, ok := w.pending[resp.ID]
				if ok {
					delete(w.pending, resp.ID)
				}
				w.pendMu.Unlock()
				if ok {
					ch <- resp
					close(ch)
				}
			} else if len(resp.Event) > 0 && w.marketType == "SPOT" {
				w.handleSpotUserEvent(resp.Event)
			}
		}
	}()

	// 如果是 Ed25519 密钥，官方支持 session.logon 预认证（HMAC 不支持 session.logon）
	kt, _, _ := w.getKeys()
	if kt == "ED25519" {
		if err := w.sessionLogon(sCtx); err != nil {
			return false, fmt.Errorf("Ed25519 session.logon 失败: %w", err)
		}
		w.connMu.Lock()
		w.authedEd25519 = true
		w.connMu.Unlock()
	}

	// 现货 WS API v3 直接在此连接订阅用户数据流
	if w.marketType == "SPOT" {
		if err := w.subscribeSpotUserStream(sCtx); err != nil {
			w.log.Warn("交易", "", "%s订阅币安现货用户数据流失败: %v", w.accountPrefix(), err)
		}
	}

	connectedAt := time.Now()
	w.stateMu.Lock()
	w.connected = true
	w.lastErr = ""
	w.stateMu.Unlock()
	w.log.Info("交易", "", "%s币安 %s 下单 WS API 已连接 (%s 鉴权)", w.accountPrefix(), w.marketType, kt)

	pingTicker := time.NewTicker(25 * time.Second)
	defer pingTicker.Stop()

	for {
		select {
		case <-sCtx.Done():
			return time.Since(connectedAt) >= minStableWSSession, sCtx.Err()
		case err := <-readErrCh:
			return time.Since(connectedAt) >= minStableWSSession, err
		case <-pingTicker.C:
			w.connMu.Lock()
			pongMu.Lock()
			lastPingAt = time.Now()
			err := conn.WriteControl(websocket.PingMessage, nil, time.Now().Add(5*time.Second))
			pongMu.Unlock()
			w.connMu.Unlock()
			if err != nil {
				return time.Since(connectedAt) >= minStableWSSession, err
			}
		}
	}
}

func (w *wsClient) call(ctx context.Context, method string, params map[string]any, needSign bool) (wsAPIResponse, error) {
	reqID := uuid.NewString()
	ch := make(chan wsAPIResponse, 1)

	p := make(map[string]any, len(params)+3)
	for k, v := range params {
		p[k] = v
	}

	kt, apiKey, apiSecret := w.getKeys()
	w.connMu.Lock()
	conn := w.conn
	authed := w.authedEd25519
	w.connMu.Unlock()
	if conn == nil {
		return wsAPIResponse{}, errors.New("下单 WebSocket 尚未连接")
	}

	if needSign {
		if !authed || kt != "ED25519" {
			p["apiKey"] = apiKey
			p["timestamp"] = time.Now().UTC().UnixMilli()
			sig, err := signWSParams(kt, apiSecret, p)
			if err != nil {
				return wsAPIResponse{}, err
			}
			p["signature"] = sig
		}
	}

	payload := map[string]any{
		"id":     reqID,
		"method": method,
		"params": p,
	}

	w.pendMu.Lock()
	w.pending[reqID] = ch
	w.pendMu.Unlock()

	w.connMu.Lock()
	err := conn.WriteJSON(payload)
	w.connMu.Unlock()
	if err != nil {
		w.pendMu.Lock()
		delete(w.pending, reqID)
		w.pendMu.Unlock()
		return wsAPIResponse{}, err
	}

	select {
	case resp, ok := <-ch:
		if !ok {
			return wsAPIResponse{}, errors.New("等待响应期间连接断开")
		}
		if resp.Status != 200 || resp.Error != nil {
			if resp.Error != nil {
				return resp, &APIError{Code: resp.Error.Code, Msg: resp.Error.Msg}
			}
			return resp, fmt.Errorf("status=%d", resp.Status)
		}
		return resp, nil
	case <-ctx.Done():
		w.pendMu.Lock()
		delete(w.pending, reqID)
		w.pendMu.Unlock()
		return wsAPIResponse{}, ctx.Err()
	}
}

func (w *wsClient) sessionLogon(ctx context.Context) error {
	_, err := w.call(ctx, "session.logon", map[string]any{}, true)
	return err
}

func (w *wsClient) subscribeSpotUserStream(ctx context.Context) error {
	w.connMu.Lock()
	authed := w.authedEd25519
	w.connMu.Unlock()
	if authed {
		_, err := w.call(ctx, "userDataStream.subscribe", map[string]any{}, false)
		return err
	}
	_, err := w.call(ctx, "userDataStream.subscribe.signature", map[string]any{}, true)
	return err
}

func (w *wsClient) handleSpotUserEvent(raw json.RawMessage) {
	if w.onUserEvent == nil {
		return
	}
	var ev struct {
		EventType       string `json:"e"`
		EventTime       int64  `json:"E"`
		Symbol          string `json:"s"`
		ClientOrderID   string `json:"c"`
		OrderStatus     string `json:"X"`
		LastQty         string `json:"l"`
		CumQty          string `json:"z"`
		LastPrice       string `json:"L"`
		CumQuote        string `json:"Z"`
		Commission      string `json:"n"`
		CommissionAsset string `json:"N"`
		OrderID         int64  `json:"i"`
		TradeID         int64  `json:"t"`
	}
	if json.Unmarshal(raw, &ev) != nil || ev.EventType != "executionReport" {
		return
	}
	cumQty, _ := decimal.NewFromString(ev.CumQty)
	cumQuote, _ := decimal.NewFromString(ev.CumQuote)
	lastQty, _ := decimal.NewFromString(ev.LastQty)
	lastPrice, _ := decimal.NewFromString(ev.LastPrice)
	comm, _ := decimal.NewFromString(ev.Commission)
	avg := decimal.Zero
	if cumQty.IsPositive() && cumQuote.IsPositive() {
		avg = cumQuote.Div(cumQty)
	}
	w.onUserEvent(UserStreamEvent{
		MarketType:      "SPOT",
		Symbol:          ev.Symbol,
		ClientOrderID:   ev.ClientOrderID,
		OrderID:         strconv.FormatInt(ev.OrderID, 10),
		TradeID:         strconv.FormatInt(ev.TradeID, 10),
		OrderStatus:     ev.OrderStatus,
		ExecutedQty:     cumQty,
		LastFilledQty:   lastQty,
		LastFilledPrice: lastPrice,
		AvgPrice:        avg,
		Commission:      comm,
		CommissionAsset: ev.CommissionAsset,
		EventTimeMs:     ev.EventTime,
	})
}

func signWSParams(keyType, secret string, params map[string]any) (string, error) {
	keys := make([]string, 0, len(params))
	for k := range params {
		if k == "signature" {
			continue
		}
		keys = append(keys, k)
	}
	sort.Strings(keys)
	parts := make([]string, 0, len(keys))
	for _, k := range keys {
		parts = append(parts, fmt.Sprintf("%s=%s", k, url.QueryEscape(fmt.Sprintf("%v", params[k]))))
	}
	return SignPayload(keyType, secret, strings.Join(parts, "&"))
}

func (w *wsClient) accountPrefix() string {
	w.keyMu.RLock()
	tag := w.accountTag
	w.keyMu.RUnlock()
	if tag == "" {
		return ""
	}
	return "[" + tag + "] "
}

func (w *wsClient) setAccountTag(tag string) {
	w.keyMu.Lock()
	w.accountTag = strings.TrimSpace(tag)
	w.keyMu.Unlock()
}

// BinanceWSManager 统一管理单个币安账户的合约/现货下单 WS 与合约用户数据流 (/private/ws/<listenKey>)。
type BinanceWSManager struct {
	accountID   string
	nameMu      sync.RWMutex
	accountName string
	futures     *wsClient
	spot        *wsClient
	log         *logger.Logger

	futUserConnected atomic.Bool
	futUserLastErr   string
	futUserMu        sync.RWMutex
	onUserEvent      func(UserStreamEvent)
	running          atomic.Bool
	cancel           context.CancelFunc
	wg               sync.WaitGroup
}

func NewBinanceWSManager(log *logger.Logger, onUserEvent func(UserStreamEvent)) *BinanceWSManager {
	return NewBinanceWSManagerForAccount("default", "", log, onUserEvent)
}

func NewBinanceWSManagerForAccount(accountID, accountName string, log *logger.Logger, onUserEvent func(UserStreamEvent)) *BinanceWSManager {
	futName := "binance_futures_ws"
	spotName := "binance_spot_ws"
	if accountID != "" && accountID != "default" {
		futName = "binance_futures_ws_" + accountID
		spotName = "binance_spot_ws_" + accountID
	}
	return &BinanceWSManager{
		accountID:   accountID,
		accountName: strings.TrimSpace(accountName),
		futures:     newWSClient(futName, accountName, "FUTURES", "wss://ws-fapi.binance.com/ws-fapi/v1", log, onUserEvent),
		spot:        newWSClient(spotName, accountName, "SPOT", "wss://ws-api.binance.com/ws-api/v3", log, onUserEvent),
		log:         log,
		onUserEvent: onUserEvent,
	}
}

func (m *BinanceWSManager) SetAccountName(name string) {
	m.nameMu.Lock()
	m.accountName = strings.TrimSpace(name)
	m.nameMu.Unlock()
	m.futures.setAccountTag(name)
	m.spot.setAccountTag(name)
}

func (m *BinanceWSManager) UpdateKeys(keyType, apiKey, apiSecret string) {
	m.futures.setKeys(keyType, apiKey, apiSecret)
	m.spot.setKeys(keyType, apiKey, apiSecret)
}

func (m *BinanceWSManager) IsRunning() bool {
	return m.running.Load()
}

func (m *BinanceWSManager) IsConnected() (futuresOK, spotOK bool) {
	return m.futures.status("").Connected, m.spot.status("").Connected
}

func (m *BinanceWSManager) Start(parent context.Context) {
	m.Stop()
	ctx, cancel := context.WithCancel(parent)
	m.cancel = cancel
	m.running.Store(true)

	m.wg.Add(3)
	go func() {
		defer m.wg.Done()
		m.futures.runLoop(ctx)
	}()
	go func() {
		defer m.wg.Done()
		m.spot.runLoop(ctx)
	}()
	go func() {
		defer m.wg.Done()
		m.runFuturesUserStreamLoop(ctx)
	}()
}

func (m *BinanceWSManager) Stop() {
	if m.cancel != nil {
		m.cancel()
		m.wg.Wait()
		m.cancel = nil
	}
	m.running.Store(false)
}

func (m *BinanceWSManager) Statuses() []domain.SourceHealth {
	m.nameMu.RLock()
	accName := m.accountName
	m.nameMu.RUnlock()
	futLabel := "币安合约下单 WS"
	spotLabel := "币安现货下单 WS"
	if accName != "" {
		futLabel = fmt.Sprintf("币安合约下单 WS [%s]", accName)
		spotLabel = fmt.Sprintf("币安现货下单 WS [%s]", accName)
	}
	return []domain.SourceHealth{
		m.futures.status(futLabel),
		m.spot.status(spotLabel),
	}
}

// PlaceOrder 通过已预热的 WS API 长连接极速下单。
func (m *BinanceWSManager) PlaceOrder(ctx context.Context, marketType string, params map[string]any) (OrderResponse, error) {
	client := m.futures
	if marketType == "SPOT" {
		client = m.spot
	}
	resp, err := client.call(ctx, "order.place", params, true)
	if err != nil {
		return OrderResponse{}, err
	}
	return parseOrderJSON(resp.Result)
}

// CancelOrder 通过 WS API 撤单。
func (m *BinanceWSManager) CancelOrder(ctx context.Context, marketType, symbol, clientOrderID string) error {
	client := m.futures
	if marketType == "SPOT" {
		client = m.spot
	}
	_, err := client.call(ctx, "order.cancel", map[string]any{
		"symbol":            symbol,
		"origClientOrderId": clientOrderID,
	}, true)
	return err
}

func (m *BinanceWSManager) runFuturesUserStreamLoop(ctx context.Context) {
	for {
		if ctx.Err() != nil {
			return
		}
		_, key, sec := m.futures.getKeys()
		if key == "" || sec == "" {
			m.futUserConnected.Store(false)
			select {
			case <-ctx.Done():
				return
			case <-time.After(3 * time.Second):
			}
			continue
		}
		if !m.futures.status("").Connected {
			select {
			case <-ctx.Done():
				return
			case <-time.After(time.Second):
			}
			continue
		}

		err := m.runFuturesUserSession(ctx, key)
		m.futUserConnected.Store(false)
		if err != nil && ctx.Err() == nil {
			m.futUserMu.Lock()
			m.futUserLastErr = err.Error()
			m.futUserMu.Unlock()
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(3 * time.Second):
		}
	}
}

func (m *BinanceWSManager) runFuturesUserSession(ctx context.Context, apiKey string) error {
	resp, err := m.futures.call(ctx, "userDataStream.start", map[string]any{"apiKey": apiKey}, false)
	if err != nil {
		return fmt.Errorf("userDataStream.start 失败: %w", err)
	}
	var lk struct {
		ListenKey string `json:"listenKey"`
	}
	if err := json.Unmarshal(resp.Result, &lk); err != nil || lk.ListenKey == "" {
		return errors.New("未返回有效 listenKey")
	}

	wsURL := "wss://fstream.binance.com/private/ws/" + lk.ListenKey
	conn, _, err := (&websocket.Dialer{HandshakeTimeout: 10 * time.Second}).DialContext(ctx, wsURL, nil)
	if err != nil {
		return err
	}
	defer conn.Close()

	m.futUserConnected.Store(true)
	m.log.Info("交易", "", "%s币安合约用户数据流已连接 (/private/ws)", m.futures.accountPrefix())

	sCtx, sCancel := context.WithTimeout(ctx, 23*time.Hour)
	defer sCancel()

	// 每 25 分钟续期 listenKey（60 分钟过期）
	go func() {
		ticker := time.NewTicker(25 * time.Minute)
		defer ticker.Stop()
		for {
			select {
			case <-sCtx.Done():
				_ = conn.Close()
				return
			case <-ticker.C:
				_, _ = m.futures.call(sCtx, "userDataStream.ping", map[string]any{"apiKey": apiKey}, false)
			}
		}
	}()

	for {
		_, data, err := conn.ReadMessage()
		if err != nil {
			return err
		}
		var raw struct {
			EventType string `json:"e"`
			EventTime int64  `json:"E"`
			Order     struct {
				Symbol          string `json:"s"`
				ClientOrderID   string `json:"c"`
				Status          string `json:"X"`
				LastQty         string `json:"l"`
				CumQty          string `json:"z"`
				LastPrice       string `json:"L"`
				AvgPrice        string `json:"ap"`
				Commission      string `json:"n"`
				CommissionAsset string `json:"N"`
				OrderID         int64  `json:"i"`
				TradeID         int64  `json:"t"`
			} `json:"o"`
		}
		if json.Unmarshal(data, &raw) != nil || raw.EventType != "ORDER_TRADE_UPDATE" {
			continue
		}
		if m.onUserEvent != nil {
			cumQty, _ := decimal.NewFromString(raw.Order.CumQty)
			lastQty, _ := decimal.NewFromString(raw.Order.LastQty)
			lastPrice, _ := decimal.NewFromString(raw.Order.LastPrice)
			avgPrice, _ := decimal.NewFromString(raw.Order.AvgPrice)
			comm, _ := decimal.NewFromString(raw.Order.Commission)
			m.onUserEvent(UserStreamEvent{
				MarketType:      "FUTURES",
				Symbol:          raw.Order.Symbol,
				ClientOrderID:   raw.Order.ClientOrderID,
				OrderID:         strconv.FormatInt(raw.Order.OrderID, 10),
				TradeID:         strconv.FormatInt(raw.Order.TradeID, 10),
				OrderStatus:     raw.Order.Status,
				ExecutedQty:     cumQty,
				LastFilledQty:   lastQty,
				LastFilledPrice: lastPrice,
				AvgPrice:        avgPrice,
				Commission:      comm,
				CommissionAsset: raw.Order.CommissionAsset,
				EventTimeMs:     raw.EventTime,
			})
		}
	}
}
