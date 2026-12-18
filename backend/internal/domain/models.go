package domain

import (
	"context"
	"time"

	"github.com/shopspring/decimal"
)

// ========== 第 1 层：信号源接口与原始消息 ==========

// RawMessage 表示任意信号源适配器输出的标准原始消息结构。
type RawMessage struct {
	Source          string    `json:"source"`            // binance_ws, bithumb_rest, eqn_ws, eqn_rest
	VenueHint       string    `json:"venue_hint"`        // BINANCE, UPBIT, BITHUMB, ""
	SourceMessageID string    `json:"source_message_id"` // 消息源自带 ID
	EventStatus     string    `json:"event_status"`      // CREATED, UPDATED, FIRST_SEEN, UNKNOWN
	Title           string    `json:"title"`
	Body            string    `json:"body"`
	URL             string    `json:"url"`
	CoinsHint       []string  `json:"coins_hint"`
	PublishedAt     time.Time `json:"published_at"` // T0 (UTC)
	ReceivedAt      time.Time `json:"received_at"`  // T1 (含 monotonic clock)
}

// SourceHealth 描述每个数据源的实时健康度与心跳延迟。
type SourceHealth struct {
	Name          string `json:"name"`
	Label         string `json:"label"`
	Connected     bool   `json:"connected"`
	Enabled       bool   `json:"enabled"`
	LatencyMs     int64  `json:"latency_ms"`
	LastMessageAt int64  `json:"last_message_at_ms"`
	LastError     string `json:"last_error"`
	MessageCount  int64  `json:"message_count"`
}

// SignalSource 是未来所有新消息源必须实现的统一解耦接口。
type SignalSource interface {
	Name() string
	Label() string
	Start(ctx context.Context, out chan<- RawMessage) error
	Status() SourceHealth
}

// ========== 第 2 层：标准事件 ==========

// EventType 定义标准事件类型。
type EventType string

const (
	EventListing     EventType = "LISTING"     // 上新
	EventDelisting   EventType = "DELISTING"   // 下架
	EventDelistPair  EventType = "DELIST_PAIR" // 仅删个别交易对（默认忽略）
	EventWarning     EventType = "WARNING"     // 投资警告
	EventMaintenance EventType = "MAINTENANCE" // 维护/暂停充提（默认忽略）
	EventOther       EventType = "OTHER"
)

// NormalizedEvent 是解析器按单币种独立拆分后的标准事件。
type NormalizedEvent struct {
	EventUID        string    `json:"event_uid"`
	SourceMessageID string    `json:"source_message_id"`
	Source          string    `json:"source"`
	Venue           string    `json:"venue"`        // UPBIT, BINANCE, BITHUMB
	EventType       EventType `json:"event_type"`   // LISTING, DELISTING, ...
	MarketScope     string    `json:"market_scope"` // SPOT, FUTURES, ASSET_WIDE
	TargetType      string    `json:"target_type"`  // ASSET_WIDE, SPOT_PAIR, FUTURES_CONTRACT
	QuoteMarkets    []string  `json:"quote_markets"`
	Asset           string    `json:"asset"`        // 单个币种，如 XYZ
	EventStatus     string    `json:"event_status"` // CREATED, UPDATED, FIRST_SEEN, UNKNOWN
	Title           string    `json:"title"`
	URL             string    `json:"url"`
	RawBody         string    `json:"raw_body,omitempty"`
	MarketComplete  bool      `json:"market_complete"` // 市场信息是否完整（防不完整 EQN 提前去重误杀官方消息）
	PublishedAt     time.Time `json:"published_at"`    // T0
	ReceivedAt      time.Time `json:"received_at"`     // T1 (含 monotonic)
	ParsedAt        time.Time `json:"parsed_at"`       // T2
}

// ========== 第 3 层：策略模型与快照 ==========

type TakeProfitTier struct {
	ProfitPct decimal.Decimal `json:"profit_pct"` // 价格变动比例，如 20 表示 20%
	ClosePct  decimal.Decimal `json:"close_pct"`  // 平仓比例，如 25 表示 25%
}

type TriggerRule struct {
	Venue              string   `json:"venue"`                 // UPBIT, BINANCE, BITHUMB
	EventType          string   `json:"event_type"`            // LISTING, DELISTING
	MarketScopes       []string `json:"market_scopes"`         // ["SPOT"], ["SPOT","FUTURES","ASSET_WIDE"]
	TargetTypes        []string `json:"target_types"`          // ["SPOT_PAIR","FUTURES_CONTRACT","ASSET_WIDE"]
	RequiredMarkets    []string `json:"required_markets"`      // ["KRW","USDT"] (AND 语义)
	AllowExtraMarkets  bool     `json:"allow_extra_markets"`   // 是否允许额外市场
	AllowedEventStatus []string `json:"allowed_event_status"`  // ["CREATED","FIRST_SEEN"]
	AllowedSources     []string `json:"allowed_sources"`       // 空表示允许全部源
	MaxNewsAgeSeconds  int      `json:"max_news_age_seconds"`  // 发布超过 N 秒视为过期不下单
}

type ExecutionConfig struct {
	Direction        string          `json:"direction"`          // LONG, SHORT, AUTO
	MarginUSDT       decimal.Decimal `json:"margin_usdt"`        // 保证金金额 (DEC-03)
	Leverage         int             `json:"leverage"`           // 杠杆倍数
	MarginType       string          `json:"margin_type"`        // CROSSED(全仓), ISOLATED(逐仓)
	FallbackToSpot   bool            `json:"fallback_to_spot"`   // 无合约时是否降级现货（做空强制禁止）
	SpotAmountUSDT   decimal.Decimal `json:"spot_amount_usdt"`   // 降级现货金额（<=0 时默认等于 MarginUSDT）
	OrderType        string          `json:"order_type"`         // IOC(保护限价,默认), MARKET(纯市价单)
	MaxSlippagePct   decimal.Decimal `json:"max_slippage_pct"`   // IOC 限价最大滑点 %
	ChaseWindowSec   int             `json:"chase_window_sec"`   // 防追涨/追跌对比窗口（秒）
	MaxChasePct      decimal.Decimal `json:"max_chase_pct"`      // 最大允许追涨/追跌幅度 %
}

type ExitConfig struct {
	StopLossPct         decimal.Decimal `json:"stop_loss_pct"`          // 固定止损 %（0 关闭）
	TrailingCallbackPct decimal.Decimal `json:"trailing_callback_pct"`  // 移动止盈回撤 %（0 关闭）
	MaxHoldSeconds      int             `json:"max_hold_seconds"`       // 超时强平秒数（0 关闭）
}

type StrategyRiskConfig struct {
	CooldownSeconds int      `json:"cooldown_seconds"` // 同币种冷却秒数
	WhitelistAssets []string `json:"whitelist_assets"` // 空表示不限制
	BlacklistAssets []string `json:"blacklist_assets"`
}

// Strategy 表示一条独立可配置的交易策略。
type Strategy struct {
	ID              string             `json:"id"`
	Name            string             `json:"name"`
	Enabled         bool               `json:"enabled"`
	Priority        int                `json:"priority"` // 数字越小优先级越高
	Version         int                `json:"version"`
	Trigger         TriggerRule        `json:"trigger"`
	Execution       ExecutionConfig    `json:"execution"`
	TakeProfitTiers []TakeProfitTier   `json:"take_profit_tiers"`
	Exit            ExitConfig         `json:"exit"`
	Risk            StrategyRiskConfig `json:"risk"`
	UpdatedAtMs     int64              `json:"updated_at_ms"`
}

// ========== 第 4 层：订单意图、持仓、成交与挂单 ==========

type OrderState string

const (
	OrderCreated         OrderState = "CREATED"
	OrderSubmitted       OrderState = "SUBMITTED"
	OrderNew             OrderState = "NEW"
	OrderPartiallyFilled OrderState = "PARTIALLY_FILLED"
	OrderFilled          OrderState = "FILLED"
	OrderExpired         OrderState = "EXPIRED"
	OrderExpiredInMatch  OrderState = "EXPIRED_IN_MATCH"
	OrderCanceled        OrderState = "CANCELED"
	OrderRejected        OrderState = "REJECTED"
	OrderUnknown         OrderState = "UNKNOWN"
)

type OrderIntent struct {
	IntentID          string          `json:"intent_id"`
	AccountID         string          `json:"account_id"`
	AccountName       string          `json:"account_name,omitempty"`
	ClientOrderID     string          `json:"client_order_id"`
	EventUID          string          `json:"event_uid"`
	StrategyID        string          `json:"strategy_id"`
	Symbol            string          `json:"symbol"`
	MarketType        string          `json:"market_type"` // FUTURES, SPOT
	Side              string          `json:"side"`        // LONG, SHORT
	PlannedMarginUSDT decimal.Decimal `json:"planned_margin_usdt"`
	Leverage          int             `json:"leverage"`
	State             OrderState      `json:"state"`
	CreatedAtMs       int64           `json:"created_at_ms"`
}

// TimingTrace 记录全链路 T0~T10 精确耗时（monotonic clock 计算各阶段差值）。
type TimingTrace struct {
	T0PublishedMs   int64   `json:"t0_published_ms"`
	T1ReceivedMs    int64   `json:"t1_received_ms"`
	T2ParsedMs      int64   `json:"t2_parsed_ms"`
	T3MatchedMs     int64   `json:"t3_matched_ms"`
	T4RiskCheckedMs int64   `json:"t4_risk_checked_ms"`
	T5IntentSavedMs int64   `json:"t5_intent_saved_ms"`
	T6OrderSentMs   int64   `json:"t6_order_sent_ms"`
	T7OrderAckMs    int64   `json:"t7_order_ack_ms"`
	T8FirstFillMs   int64   `json:"t8_first_fill_ms"`
	T9ConfirmedMs   int64   `json:"t9_confirmed_ms"`
	T10ExitPlacedMs int64   `json:"t10_exit_placed_ms"`
	ParseUs         int64   `json:"parse_us"`
	MatchUs         int64   `json:"match_us"`
	RiskUs          int64   `json:"risk_us"`
	IntentSaveUs    int64   `json:"intent_save_us"`
	OrderPrepSendUs int64   `json:"order_prep_send_us"`
	InternalTotalMs float64 `json:"internal_total_ms"` // T1 -> T6
	ExchangeAckMs   float64 `json:"exchange_ack_ms"`   // T6 -> T7
}

type Position struct {
	ID                     string          `json:"id"`
	AccountID              string          `json:"account_id"`
	AccountName            string          `json:"account_name"`
	IntentID               string          `json:"intent_id"`
	BinanceOrderID         string          `json:"binance_order_id"`
	StrategyID             string          `json:"strategy_id"`
	StrategyName           string          `json:"strategy_name"`
	StrategySnapshot       *Strategy       `json:"strategy_snapshot,omitempty"`
	EventUID               string          `json:"event_uid"`
	Symbol                 string          `json:"symbol"`
	BaseAsset              string          `json:"base_asset"`
	MarketType             string          `json:"market_type"` // FUTURES, SPOT
	Side                   string          `json:"side"`        // LONG, SHORT
	MarginType             string          `json:"margin_type"` // CROSSED, ISOLATED, SPOT
	MarginUSDT             decimal.Decimal `json:"margin_usdt"`
	Leverage               int             `json:"leverage"`
	EntryPrice             decimal.Decimal `json:"entry_price"`
	EntryQty               decimal.Decimal `json:"entry_qty"`
	RemainingQty           decimal.Decimal `json:"remaining_qty"`
	LiquidationPrice       decimal.Decimal `json:"liquidation_price"`
	MarkPrice              decimal.Decimal `json:"mark_price"`      // 内存实时最新价
	UnrealizedPnL          decimal.Decimal `json:"unrealized_pnl"`  // 内存实时计算
	UnrealizedPct          decimal.Decimal `json:"unrealized_pct"`  // 价格变动百分比
	HighWaterMarkPct       decimal.Decimal `json:"high_water_mark_pct"`
	OrderState             OrderState      `json:"order_state"`
	Status                 string          `json:"status"` // OPEN, CLOSING, CLOSED
	CloseClientOrderID     string          `json:"close_client_order_id,omitempty"`
	OpenedAtMs             int64           `json:"opened_at_ms"`
	ClosedAtMs             int64           `json:"closed_at_ms"`
	RealizedPnL            decimal.Decimal `json:"realized_pnl"`
	FeeUSDT                decimal.Decimal `json:"fee_usdt"`
	SlippagePct            decimal.Decimal `json:"slippage_pct"`
	Timing                 TimingTrace     `json:"timing"`
	ExitOrders             []ExitOrder     `json:"exit_orders,omitempty"`
}

type ExitOrder struct {
	ID               string          `json:"id"`
	PositionID       string          `json:"position_id"`
	TierIndex        int             `json:"tier_index"`
	TriggerProfitPct decimal.Decimal `json:"trigger_profit_pct"`
	CloseRatioPct    decimal.Decimal `json:"close_ratio_pct"`
	TargetPrice      decimal.Decimal `json:"target_price"`
	OrderQty         decimal.Decimal `json:"order_qty"`
	FilledQty        decimal.Decimal `json:"filled_qty"`
	BinanceOrderID   string          `json:"binance_order_id"`
	ClientOrderID    string          `json:"client_order_id"`
	OrderType        string          `json:"order_type"` // TP_LIMIT, SL_MARKET, TRAILING, TIMEOUT, MANUAL
	Status           string          `json:"status"`     // PENDING, PARTIALLY_FILLED, FILLED, CANCELED, FAILED
	ErrorMsg         string          `json:"error_msg,omitempty"`
	UpdatedAtMs      int64           `json:"updated_at_ms"`
}

type OrderFill struct {
	ID              string          `json:"id"`
	PositionID      string          `json:"position_id"`
	ClientOrderID   string          `json:"client_order_id"`
	BinanceTradeID  string          `json:"binance_trade_id"`
	Price           decimal.Decimal `json:"price"`
	Qty             decimal.Decimal `json:"qty"`
	RealizedPnL     decimal.Decimal `json:"realized_pnl"`
	Commission      decimal.Decimal `json:"commission"`
	CommissionAsset string          `json:"commission_asset"`
	IsExit          bool            `json:"is_exit"`
	FilledAtMs      int64           `json:"filled_at_ms"`
}

// ========== 公告记录、复盘、告警任务与全局设置 ==========

type AnnouncementRecord struct {
	ID             int64    `json:"id"`
	SourceMsgID    string   `json:"source_message_id"`
	EventUID       string   `json:"event_uid"`
	Source         string   `json:"source"`
	Venue          string   `json:"venue"`
	EventType      string   `json:"event_type"`
	MarketScope    string   `json:"market_scope"`
	TargetType     string   `json:"target_type"`
	QuoteMarkets   []string `json:"quote_markets"`
	Asset          string   `json:"asset"`
	EventStatus    string   `json:"event_status"`
	Title          string   `json:"title"`
	URL            string   `json:"url"`
	T0PublishedMs  int64    `json:"t0_published_ms"`
	T1ReceivedMs   int64    `json:"t1_received_ms"`
	Decision       string   `json:"decision"`        // ORDERED, IGNORED, BLOCKED, DUPLICATE
	DecisionReason string   `json:"decision_reason"` // 中文详尽原因
}

type SignalReplay struct {
	ID              int64           `json:"id"`
	EventUID        string          `json:"event_uid"`
	Symbol          string          `json:"symbol"`
	BasePrice       decimal.Decimal `json:"base_price"`
	P1s             decimal.Decimal `json:"p_1s"`
	P3s             decimal.Decimal `json:"p_3s"`
	P5s             decimal.Decimal `json:"p_5s"`
	P10s            decimal.Decimal `json:"p_10s"`
	P30s            decimal.Decimal `json:"p_30s"`
	P60s            decimal.Decimal `json:"p_60s"`
	P300s           decimal.Decimal `json:"p_300s"`
	MaxGainPct      decimal.Decimal `json:"max_gain_pct"`
	MaxDrawdownPct  decimal.Decimal `json:"max_drawdown_pct"`
	CreatedAtMs     int64           `json:"created_at_ms"`
}

type NotificationTask struct {
	ID            string `json:"id"`
	Channel       string `json:"channel"` // FLASHDUTY, TELEGRAM
	AlertKey      string `json:"alert_key"`
	WebhookURL    string `json:"webhook_url"`
	PayloadJSON   string `json:"payload_json"`
	ScheduledAtMs int64  `json:"scheduled_at_ms"`
	Status        string `json:"status"` // PENDING, DONE, FAILED
	RetryCount    int    `json:"retry_count"`
}

type LogEntry struct {
	ID      int64  `json:"id"`
	TsMs    int64  `json:"ts_ms"`
	Level   string `json:"level"`    // INFO, WARN, ERROR
	Module  string `json:"module"`   // 公告, 解析, 策略, 风控, 下单, 成交, 告警, 系统
	TraceID string `json:"trace_id"` // 串联同一条信号
	Message string `json:"message"`
}

type GlobalRiskSettings struct {
	PauseNewOrders        bool            `json:"pause_new_orders"`
	EmergencyStop         bool            `json:"emergency_stop"` // DEC-15: 停新开仓，守护老持仓
	MaxDailyLossUSDT      decimal.Decimal `json:"max_daily_loss_usdt"`
	MaxConcurrentPos      int             `json:"max_concurrent_positions"`
	MaxBookTickerAgeMs    int64           `json:"max_book_ticker_age_ms"` // 行情新鲜度阈值，默认 10000ms
	GlobalBlacklistAssets []string        `json:"global_blacklist_assets"`
	DisplayTimezone       string          `json:"display_timezone"` // 默认 Asia/Shanghai
}

// BinanceAccount 表示一个独立的币安实盘账户/子账户配置（支持在全局设置中通过“+”动态增删改开关）。
type BinanceAccount struct {
	ID               string          `json:"id"`
	Name             string          `json:"name"`               // 账户备注名，如 "主账户"、"朋友A"
	Enabled          bool            `json:"enabled"`            // 是否启用参与新信号开仓
	KeyType          string          `json:"key_type"`           // HMAC, ED25519
	APIKey           string          `json:"api_key"`
	APISecret        string          `json:"api_secret"`         // HMAC Secret 或 Ed25519 PKCS8 PEM（落库 AES-256-GCM 加密）
	CustomMarginUSDT decimal.Decimal `json:"custom_margin_usdt"` // <=0 表示跟随策略保证金；>0 表示覆盖该账户单笔保证金/现货金额
	DualSidePosition bool            `json:"dual_side_position"` // 最近一次检测到的双向/单向持仓模式
	EnableFutures    bool            `json:"enable_futures"`
	EnableSpot       bool            `json:"enable_spot"`
	IPRestrict       bool            `json:"ip_restrict"`
	CreatedAtMs      int64           `json:"created_at_ms"`
}

// BinanceAccountStatus 供前端《全局设置》动态展示每个币安账户的实时余额、WS 连接与持仓数。
type BinanceAccountStatus struct {
	ID                 string          `json:"id"`
	Name               string          `json:"name"`
	Enabled            bool            `json:"enabled"`
	KeyType            string          `json:"key_type"`
	APIKeyMask         string          `json:"api_key_mask"`
	HasSecret          bool            `json:"has_secret"`
	CustomMarginUSDT   decimal.Decimal `json:"custom_margin_usdt"`
	DualSidePosition   bool            `json:"dual_side_position"`
	EnableFutures      bool            `json:"enable_futures"`
	EnableSpot         bool            `json:"enable_spot"`
	IPRestrict         bool            `json:"ip_restrict"`
	FuturesUSDT        string          `json:"futures_usdt"`
	SpotUSDT           string          `json:"spot_usdt"`
	FuturesWSConnected bool            `json:"futures_ws_connected"`
	SpotWSConnected    bool            `json:"spot_ws_connected"`
	OpenPositionsCount int             `json:"open_positions_count"`
	CreatedAtMs        int64           `json:"created_at_ms"`
}

type APICredentials struct {
	BinanceAccounts     []BinanceAccount `json:"binance_accounts"`
	// 以下 3 个旧单账户字段仅保留用于旧库无缝自动迁移至 BinanceAccounts
	BinanceKeyType      string           `json:"binance_key_type,omitempty"`
	BinanceAPIKey       string           `json:"binance_api_key,omitempty"`
	BinanceAPISecret    string           `json:"binance_api_secret,omitempty"`
	// 韩所（Upbit + Bithumb）多 IP 共享代理池，落库逐条 AES-256-GCM 加密
	KRProxyPool         []string         `json:"kr_proxy_pool"`
	UpbitPerIPInterval  float64          `json:"upbit_per_ip_interval_sec"` // Upbit 单 IP 最小轮询间隔（秒），默认 6.3
	// 旧单代理字段仅用于无缝迁移至 KRProxyPool
	UpbitProxyURL       string           `json:"upbit_proxy_url,omitempty"`
	EnableBinanceNotice bool             `json:"enable_binance_notice"`
	EnableUpbitNotice   bool             `json:"enable_upbit_notice"`
	EnableBithumbNotice bool             `json:"enable_bithumb_notice"`
}

type BinancePermissionReport struct {
	Valid             bool   `json:"valid"`
	IPRestrict        bool   `json:"ip_restrict"`
	EnableWithdrawals bool   `json:"enable_withdrawals"`
	EnableFutures     bool   `json:"enable_futures"`
	EnableSpot        bool   `json:"enable_spot"`
	DualSidePosition  bool   `json:"dual_side_position"` // true: 双向持仓, false: 单向持仓
	Message           string `json:"message"`
}

type TelegramSettings struct {
	Enabled         bool   `json:"enabled"`
	BotToken        string `json:"bot_token"`
	ChatID          string `json:"chat_id"`
	NotifyOnOpen    bool   `json:"notify_on_open"`
	NotifyOnTP      bool   `json:"notify_on_tp"`
	NotifyOnClose   bool   `json:"notify_on_close"`
	NotifyOnAlert   bool   `json:"notify_on_alert"`
}

type FlashDutySettings struct {
	Enabled           bool   `json:"enabled"`
	WebhookURL        string `json:"webhook_url"`
	AutoResolveSec    int    `json:"auto_resolve_sec"` // 默认 25 秒自动发 Ok
	TitlePrefix       string `json:"title_prefix"`
}

type SymbolRule struct {
	Symbol             string          `json:"symbol"`
	BaseAsset          string          `json:"base_asset"`
	MarketType         string          `json:"market_type"` // FUTURES, SPOT
	Status             string          `json:"status"`
	PricePrecision     int             `json:"price_precision"`
	QtyPrecision       int             `json:"qty_precision"`
	TickSize           decimal.Decimal `json:"tick_size"`
	StepSize           decimal.Decimal `json:"step_size"`
	MinQty             decimal.Decimal `json:"min_qty"`
	MinNotional        decimal.Decimal `json:"min_notional"`
	MaxLeverage        int             `json:"max_leverage"`
	CurrentLeverage    int             `json:"current_leverage"`
	CurrentMarginType  string          `json:"current_margin_type"`
	ConfigSynced       bool            `json:"config_synced"`
}

type BookTicker struct {
	Symbol      string          `json:"symbol"`
	MarketType  string          `json:"market_type"`
	BidPrice    decimal.Decimal `json:"bid_price"`
	BidQty      decimal.Decimal `json:"bid_qty"`
	AskPrice    decimal.Decimal `json:"ask_price"`
	AskQty      decimal.Decimal `json:"ask_qty"`
	UpdatedAtMs int64           `json:"updated_at_ms"`
}
