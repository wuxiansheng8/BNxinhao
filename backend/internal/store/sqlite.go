package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/shopspring/decimal"
	"github.com/wuxiansheng8/BNxinhao/backend/internal/config"
	"github.com/wuxiansheng8/BNxinhao/backend/internal/domain"
	_ "modernc.org/sqlite"
)

// Store 封装 SQLite WAL 单写者持久化层与异步写入队列。
type Store struct {
	db          *sql.DB
	writeMu     sync.Mutex // 保证单写者短事务顺序执行，彻底消除 SQLITE_BUSY
	masterKey   string
	asyncCh     chan func()
	wg          sync.WaitGroup
	stopOnce    sync.Once
}

// Open 打开 SQLite WAL 数据库，建表并初始化默认策略与管理员账号。
func Open(cfg *config.Config) (*Store, error) {
	dsn := fmt.Sprintf("file:%s?_pragma=journal_mode(WAL)&_pragma=busy_timeout(5000)&_pragma=foreign_keys(ON)&_pragma=synchronous(%s)",
		cfg.DBPath, cfg.SQLiteSync)
	db, err := sql.Open("sqlite", dsn)
	if err != nil {
		return nil, fmt.Errorf("打开 SQLite 失败: %w", err)
	}
	// WAL 下建议限制写连接池或通过 writeMu 控制单写者，同时允许并发只读查询
	db.SetMaxOpenConns(8)
	db.SetMaxIdleConns(4)

	s := &Store{
		db:        db,
		masterKey: cfg.MasterKeyHex,
		asyncCh:   make(chan func(), 4096),
	}
	if err := s.migrate(); err != nil {
		_ = db.Close()
		return nil, err
	}
	if err := s.seedDefaults(cfg); err != nil {
		_ = db.Close()
		return nil, err
	}
	s.startAsyncWorker()
	return s, nil
}

func (s *Store) startAsyncWorker() {
	s.wg.Add(1)
	go func() {
		defer s.wg.Done()
		for fn := range s.asyncCh {
			if fn != nil {
				fn()
			}
		}
	}()
}

// Close 排空异步写入队列并关闭数据库。
func (s *Store) Close() error {
	s.stopOnce.Do(func() {
		close(s.asyncCh)
		s.wg.Wait()
	})
	return s.db.Close()
}

// BackupOnline 使用 SQLite VACUUM INTO 创建事务一致性热备份。
func (s *Store) BackupOnline(targetPath string) error {
	if targetPath == "" {
		targetPath = filepath.Join(os.TempDir(), fmt.Sprintf("sniper_backup_%d.db", time.Now().Unix()))
	}
	_ = os.Remove(targetPath)
	s.writeMu.Lock()
	defer s.writeMu.Unlock()
	_, err := s.db.Exec(`VACUUM INTO ?`, targetPath)
	return err
}

func (s *Store) migrate() error {
	stmts := []string{
		`CREATE TABLE IF NOT EXISTS strategies (
			id TEXT PRIMARY KEY,
			name TEXT NOT NULL,
			enabled INTEGER NOT NULL DEFAULT 0,
			priority INTEGER NOT NULL DEFAULT 100,
			version INTEGER NOT NULL DEFAULT 1,
			trigger_json TEXT NOT NULL,
			execution_json TEXT NOT NULL,
			take_profit_tiers_json TEXT NOT NULL,
			exit_json TEXT NOT NULL,
			risk_json TEXT NOT NULL,
			updated_at_ms INTEGER NOT NULL
		);`,
		`CREATE TABLE IF NOT EXISTS announcements (
			id INTEGER PRIMARY KEY AUTOINCREMENT,
			source_message_id TEXT NOT NULL,
			event_uid TEXT NOT NULL,
			source TEXT NOT NULL,
			venue TEXT NOT NULL,
			event_type TEXT NOT NULL,
			market_scope TEXT NOT NULL,
			target_type TEXT NOT NULL,
			quote_markets_json TEXT NOT NULL,
			asset TEXT NOT NULL,
			event_status TEXT NOT NULL,
			title TEXT NOT NULL,
			url TEXT NOT NULL,
			t0_published_ms INTEGER NOT NULL,
			t1_received_ms INTEGER NOT NULL,
			decision TEXT NOT NULL,
			decision_reason TEXT NOT NULL
		);`,
		`CREATE INDEX IF NOT EXISTS idx_ann_event_uid ON announcements(event_uid);`,
		`CREATE INDEX IF NOT EXISTS idx_ann_t1 ON announcements(t1_received_ms DESC);`,
		`CREATE TABLE IF NOT EXISTS order_intents (
			intent_id TEXT PRIMARY KEY,
			account_id TEXT NOT NULL DEFAULT 'default',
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
			UNIQUE(account_id, event_uid, strategy_id)
		);`,
		`CREATE TABLE IF NOT EXISTS positions (
			id TEXT PRIMARY KEY,
			account_id TEXT NOT NULL DEFAULT 'default',
			account_name TEXT NOT NULL DEFAULT '主账户',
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
			high_water_mark_pct TEXT NOT NULL DEFAULT '0',
			order_state TEXT NOT NULL,
			status TEXT NOT NULL,
			close_client_order_id TEXT NOT NULL DEFAULT '',
			opened_at_ms INTEGER NOT NULL,
			closed_at_ms INTEGER NOT NULL DEFAULT 0,
			realized_pnl TEXT NOT NULL DEFAULT '0',
			fee_usdt TEXT NOT NULL DEFAULT '0',
			slippage_pct TEXT NOT NULL DEFAULT '0',
			timing_json TEXT NOT NULL DEFAULT '{}'
		);`,
		`CREATE INDEX IF NOT EXISTS idx_pos_status ON positions(status, opened_at_ms DESC);`,
		`CREATE TABLE IF NOT EXISTS order_fills (
			id TEXT PRIMARY KEY,
			position_id TEXT NOT NULL,
			client_order_id TEXT NOT NULL,
			binance_trade_id TEXT NOT NULL,
			price TEXT NOT NULL,
			qty TEXT NOT NULL,
			realized_pnl TEXT NOT NULL DEFAULT '0',
			commission TEXT NOT NULL,
			commission_asset TEXT NOT NULL,
			is_exit INTEGER NOT NULL DEFAULT 0,
			filled_at_ms INTEGER NOT NULL
		);`,
		`CREATE INDEX IF NOT EXISTS idx_fills_pos ON order_fills(position_id);`,
		`CREATE INDEX IF NOT EXISTS idx_fills_ts ON order_fills(filled_at_ms);`,
		`CREATE UNIQUE INDEX IF NOT EXISTS idx_fills_dedup ON order_fills(position_id, client_order_id, binance_trade_id);`,
		`CREATE TABLE IF NOT EXISTS exit_orders (
			id TEXT PRIMARY KEY,
			position_id TEXT NOT NULL,
			tier_index INTEGER NOT NULL,
			trigger_profit_pct TEXT NOT NULL,
			close_ratio_pct TEXT NOT NULL,
			target_price TEXT NOT NULL,
			order_qty TEXT NOT NULL,
			filled_qty TEXT NOT NULL DEFAULT '0',
			binance_order_id TEXT NOT NULL DEFAULT '',
			client_order_id TEXT NOT NULL DEFAULT '',
			order_type TEXT NOT NULL,
			status TEXT NOT NULL,
			error_msg TEXT NOT NULL DEFAULT '',
			updated_at_ms INTEGER NOT NULL
		);`,
		`CREATE INDEX IF NOT EXISTS idx_exit_pos ON exit_orders(position_id);`,
		`CREATE TABLE IF NOT EXISTS signal_replays (
			id INTEGER PRIMARY KEY AUTOINCREMENT,
			event_uid TEXT NOT NULL,
			symbol TEXT NOT NULL,
			base_price TEXT NOT NULL,
			p_1s TEXT NOT NULL DEFAULT '0',
			p_3s TEXT NOT NULL DEFAULT '0',
			p_5s TEXT NOT NULL DEFAULT '0',
			p_10s TEXT NOT NULL DEFAULT '0',
			p_30s TEXT NOT NULL DEFAULT '0',
			p_60s TEXT NOT NULL DEFAULT '0',
			p_300s TEXT NOT NULL DEFAULT '0',
			max_gain_pct TEXT NOT NULL DEFAULT '0',
			max_drawdown_pct TEXT NOT NULL DEFAULT '0',
			created_at_ms INTEGER NOT NULL
		);`,
		`CREATE TABLE IF NOT EXISTS notification_tasks (
			id TEXT PRIMARY KEY,
			channel TEXT NOT NULL,
			alert_key TEXT NOT NULL,
			webhook_url TEXT NOT NULL,
			payload_json TEXT NOT NULL,
			scheduled_at_ms INTEGER NOT NULL,
			status TEXT NOT NULL,
			retry_count INTEGER NOT NULL DEFAULT 0
		);`,
		`CREATE INDEX IF NOT EXISTS idx_notify_pending ON notification_tasks(status, scheduled_at_ms);`,
		`CREATE TABLE IF NOT EXISTS system_logs (
			id INTEGER PRIMARY KEY AUTOINCREMENT,
			ts_ms INTEGER NOT NULL,
			level TEXT NOT NULL,
			module TEXT NOT NULL,
			trace_id TEXT NOT NULL,
			message TEXT NOT NULL
		);`,
		`CREATE INDEX IF NOT EXISTS idx_logs_ts ON system_logs(ts_ms DESC);`,
		`CREATE TABLE IF NOT EXISTS app_settings (
			k TEXT PRIMARY KEY,
			v TEXT NOT NULL,
			updated_at_ms INTEGER NOT NULL
		);`,
	}

	s.writeMu.Lock()
	defer s.writeMu.Unlock()
	for _, stmt := range stmts {
		if _, err := s.db.Exec(stmt); err != nil {
			return fmt.Errorf("初始化表结构失败: %w", err)
		}
	}
	// 平滑迁移旧版单账户库至多账户表结构（幂等）
	var intentDDL string
	_ = s.db.QueryRow(`SELECT sql FROM sqlite_master WHERE type='table' AND name='order_intents'`).Scan(&intentDDL)
	if intentDDL != "" && !strings.Contains(intentDDL, "account_id") {
		migStmts := []string{
			`CREATE TABLE order_intents_v2 (
				intent_id TEXT PRIMARY KEY,
				account_id TEXT NOT NULL DEFAULT 'default',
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
				UNIQUE(account_id, event_uid, strategy_id)
			);`,
			`INSERT INTO order_intents_v2(intent_id, account_id, client_order_id, event_uid, strategy_id, symbol, market_type, side, planned_margin_usdt, leverage, state, created_at_ms)
				SELECT intent_id, 'default', client_order_id, event_uid, strategy_id, symbol, market_type, side, planned_margin_usdt, leverage, state, created_at_ms FROM order_intents;`,
			`DROP TABLE order_intents;`,
			`ALTER TABLE order_intents_v2 RENAME TO order_intents;`,
		}
		for _, ms := range migStmts {
			if _, err := s.db.Exec(ms); err != nil {
				return fmt.Errorf("迁移 order_intents 多账户字段失败: %w", err)
			}
		}
	}

	var posDDL string
	_ = s.db.QueryRow(`SELECT sql FROM sqlite_master WHERE type='table' AND name='positions'`).Scan(&posDDL)
	if posDDL != "" && !strings.Contains(posDDL, "account_id") {
		if _, err := s.db.Exec(`ALTER TABLE positions ADD COLUMN account_id TEXT NOT NULL DEFAULT 'default'`); err != nil {
			return fmt.Errorf("迁移 positions.account_id 失败: %w", err)
		}
	}
	if posDDL != "" && !strings.Contains(posDDL, "account_name") {
		if _, err := s.db.Exec(`ALTER TABLE positions ADD COLUMN account_name TEXT NOT NULL DEFAULT '主账户'`); err != nil {
			return fmt.Errorf("迁移 positions.account_name 失败: %w", err)
		}
	}
	if posDDL != "" && !strings.Contains(posDDL, "high_water_mark_pct") {
		if _, err := s.db.Exec(`ALTER TABLE positions ADD COLUMN high_water_mark_pct TEXT NOT NULL DEFAULT '0'`); err != nil {
			return fmt.Errorf("迁移 positions.high_water_mark_pct 失败: %w", err)
		}
	}
	if posDDL != "" && !strings.Contains(posDDL, "close_client_order_id") {
		if _, err := s.db.Exec(`ALTER TABLE positions ADD COLUMN close_client_order_id TEXT NOT NULL DEFAULT ''`); err != nil {
			return fmt.Errorf("迁移 positions.close_client_order_id 失败: %w", err)
		}
	}

	var fillsDDL string
	_ = s.db.QueryRow(`SELECT sql FROM sqlite_master WHERE type='table' AND name='order_fills'`).Scan(&fillsDDL)
	if fillsDDL != "" && !strings.Contains(fillsDDL, "realized_pnl") {
		if _, err := s.db.Exec(`ALTER TABLE order_fills ADD COLUMN realized_pnl TEXT NOT NULL DEFAULT '0'`); err != nil {
			return fmt.Errorf("迁移 order_fills.realized_pnl 失败: %w", err)
		}
	}
	_, _ = s.db.Exec(`CREATE INDEX IF NOT EXISTS idx_fills_ts ON order_fills(filled_at_ms);`)
	_, _ = s.db.Exec(`CREATE UNIQUE INDEX IF NOT EXISTS idx_fills_dedup ON order_fills(position_id, client_order_id, binance_trade_id);`)
	return nil
}

func (s *Store) seedDefaults(cfg *config.Config) error {
	var cnt int
	if err := s.db.QueryRow(`SELECT COUNT(1) FROM strategies`).Scan(&cnt); err != nil {
		return err
	}
	if cnt == 0 {
		now := time.Now().UTC().UnixMilli()
		defaultTiers := []domain.TakeProfitTier{
			{ProfitPct: decimal.NewFromInt(20), ClosePct: decimal.NewFromInt(25)},
			{ProfitPct: decimal.NewFromInt(30), ClosePct: decimal.NewFromInt(25)},
			{ProfitPct: decimal.NewFromInt(40), ClosePct: decimal.NewFromInt(30)},
			{ProfitPct: decimal.NewFromInt(50), ClosePct: decimal.NewFromInt(20)},
		}
		// DEC-16: 策略 1 与策略 2 首次创建默认处于关闭状态 (enabled=false)
		s1 := domain.Strategy{
			ID:       "strat_upbit_krw_usdt",
			Name:     "策略1：Upbit 现货上新 (KRW + USDT)",
			Enabled:  false,
			Priority: 10,
			Version:  1,
			Trigger: domain.TriggerRule{
				Venue:              "UPBIT",
				EventType:          "LISTING",
				MarketScopes:       []string{"SPOT"},
				TargetTypes:        []string{"ASSET_WIDE", "SPOT_PAIR"},
				RequiredMarkets:    []string{"KRW", "USDT"},
				AllowExtraMarkets:  true,
				AllowedEventStatus: []string{"CREATED", "FIRST_SEEN"},
				AllowedSources:     []string{},
				MaxNewsAgeSeconds:  30,
			},
			Execution: domain.ExecutionConfig{
				Direction:      "LONG",
				MarginUSDT:     decimal.NewFromInt(100),
				Leverage:       3,
				MarginType:     "CROSSED",
				FallbackToSpot: true,
				SpotAmountUSDT: decimal.NewFromInt(100),
				OrderType:      "IOC",
				MaxSlippagePct: decimal.NewFromFloat(2.0),
				ChaseWindowSec: 10,
				MaxChasePct:    decimal.NewFromFloat(10.0),
			},
			TakeProfitTiers: defaultTiers,
			Exit: domain.ExitConfig{
				StopLossPct:         decimal.NewFromFloat(5.0),
				TrailingCallbackPct: decimal.Zero,
				MaxHoldSeconds:      180,
			},
			Risk: domain.StrategyRiskConfig{
				CooldownSeconds: 120,
				WhitelistAssets: []string{},
				BlacklistAssets: []string{},
			},
			UpdatedAtMs: now,
		}
		s2 := domain.Strategy{
			ID:       "strat_binance_delist",
			Name:     "策略2：币安合约或现货下架",
			Enabled:  false,
			Priority: 20,
			Version:  1,
			Trigger: domain.TriggerRule{
				Venue:              "BINANCE",
				EventType:          "DELISTING",
				MarketScopes:       []string{"SPOT", "FUTURES", "ASSET_WIDE"},
				TargetTypes:        []string{"SPOT_PAIR", "FUTURES_CONTRACT", "ASSET_WIDE"},
				RequiredMarkets:    []string{},
				AllowExtraMarkets:  true,
				AllowedEventStatus: []string{"CREATED", "FIRST_SEEN"},
				AllowedSources:     []string{},
				MaxNewsAgeSeconds:  30,
			},
			Execution: domain.ExecutionConfig{
				Direction:      "SHORT",
				MarginUSDT:     decimal.NewFromInt(100),
				Leverage:       3,
				MarginType:     "CROSSED",
				FallbackToSpot: false,
				SpotAmountUSDT: decimal.NewFromInt(100),
				OrderType:      "IOC",
				MaxSlippagePct: decimal.NewFromFloat(2.0),
				ChaseWindowSec: 10,
				MaxChasePct:    decimal.NewFromFloat(10.0),
			},
			TakeProfitTiers: defaultTiers,
			Exit: domain.ExitConfig{
				StopLossPct:         decimal.NewFromFloat(5.0),
				TrailingCallbackPct: decimal.Zero,
				MaxHoldSeconds:      180,
			},
			Risk: domain.StrategyRiskConfig{
				CooldownSeconds: 120,
				WhitelistAssets: []string{},
				BlacklistAssets: []string{},
			},
			UpdatedAtMs: now,
		}
		if err := s.SaveStrategy(&s1); err != nil {
			return err
		}
		if err := s.SaveStrategy(&s2); err != nil {
			return err
		}
	}

	// 初始化管理员账密（仅在尚未存在时写入）
	if _, ok := s.getRawSetting("auth_user"); !ok {
		hash, err := config.HashPassword(cfg.InitAdminPass)
		if err != nil {
			return err
		}
		_ = s.setRawSetting("auth_user", cfg.InitAdminUser)
		_ = s.setRawSetting("auth_pass_hash", hash)
	}
	// 初始化默认全局风控
	if _, ok := s.getRawSetting("global_risk"); !ok {
		defRisk := domain.GlobalRiskSettings{
			MaxDailyLossUSDT:      decimal.NewFromInt(1000),
			MaxConcurrentPos:      5,
			MaxBookTickerAgeMs:    10000,
			GlobalBlacklistAssets: []string{"USDT", "USDC", "FDUSD", "BUSD", "TUSD"},
			DisplayTimezone:       "Asia/Shanghai",
		}
		b, _ := json.Marshal(defRisk)
		_ = s.setRawSetting("global_risk", string(b))
	}
	if _, ok := s.getRawSetting("api_credentials"); !ok {
		defCreds := domain.APICredentials{
			BinanceAccounts:     []domain.BinanceAccount{},
			KRProxyPool:         []string{},
			UpbitPerIPInterval:  6.3,
			EnableBinanceNotice: true,
			EnableUpbitNotice:   true,
			EnableBithumbNotice: true,
		}
		_ = s.SaveAPICredentials(defCreds)
	}
	if _, ok := s.getRawSetting("flashduty_settings"); !ok {
		_ = s.SaveFlashDutySettings(domain.FlashDutySettings{
			Enabled:        false,
			AutoResolveSec: 25,
			TitlePrefix:    "[信号狙击]",
		})
	}
	if _, ok := s.getRawSetting("telegram_settings"); !ok {
		_ = s.SaveTelegramSettings(domain.TelegramSettings{
			Enabled:       false,
			NotifyOnOpen:  true,
			NotifyOnTP:    true,
			NotifyOnClose: true,
			NotifyOnAlert: true,
		})
	}
	return nil
}

// ========== 设置 KV 读写 ==========

func (s *Store) getRawSetting(key string) (string, bool) {
	var val string
	err := s.db.QueryRow(`SELECT v FROM app_settings WHERE k = ?`, key).Scan(&val)
	if err != nil {
		return "", false
	}
	return val, true
}

func (s *Store) setRawSetting(key, val string) error {
	s.writeMu.Lock()
	defer s.writeMu.Unlock()
	_, err := s.db.Exec(`INSERT INTO app_settings(k, v, updated_at_ms) VALUES(?, ?, ?)
		ON CONFLICT(k) DO UPDATE SET v=excluded.v, updated_at_ms=excluded.updated_at_ms`,
		key, val, time.Now().UTC().UnixMilli())
	return err
}

func (s *Store) GetAuthCredentials() (user string, passHash string, err error) {
	u, ok1 := s.getRawSetting("auth_user")
	p, ok2 := s.getRawSetting("auth_pass_hash")
	if !ok1 || !ok2 {
		return "", "", errors.New("未找到管理员账号")
	}
	return u, p, nil
}

func (s *Store) UpdatePassword(newPass string) error {
	hash, err := config.HashPassword(newPass)
	if err != nil {
		return err
	}
	return s.setRawSetting("auth_pass_hash", hash)
}

func (s *Store) SaveAPICredentials(c domain.APICredentials) error {
	var err error
	// 深拷贝切片，避免原地加密污染调用方持有的内存明文切片
	clonedAccounts := make([]domain.BinanceAccount, len(c.BinanceAccounts))
	copy(clonedAccounts, c.BinanceAccounts)
	for i := range clonedAccounts {
		if clonedAccounts[i].APISecret, err = config.EncryptSecret(s.masterKey, clonedAccounts[i].APISecret); err != nil {
			return err
		}
	}
	c.BinanceAccounts = clonedAccounts
	// 清理已废弃的旧单账户残留字段，统一收口到 BinanceAccounts
	c.BinanceKeyType = ""
	c.BinanceAPIKey = ""
	c.BinanceAPISecret = ""

	// 深拷贝并逐条加密韩所代理池
	clonedProxies := make([]string, len(c.KRProxyPool))
	for i, p := range c.KRProxyPool {
		enc, encErr := config.EncryptSecret(s.masterKey, p)
		if encErr != nil {
			return encErr
		}
		clonedProxies[i] = enc
	}
	c.KRProxyPool = clonedProxies
	c.UpbitProxyURL = ""
	if c.UpbitPerIPInterval <= 0 {
		c.UpbitPerIPInterval = 6.3
	}
	b, _ := json.Marshal(c)
	return s.setRawSetting("api_credentials", string(b))
}

func (s *Store) GetAPICredentials() (domain.APICredentials, error) {
	var c domain.APICredentials
	c.BinanceAccounts = []domain.BinanceAccount{}
	c.KRProxyPool = []string{}
	raw, ok := s.getRawSetting("api_credentials")
	if !ok {
		c.UpbitPerIPInterval = 6.3
		c.EnableBinanceNotice = true
		c.EnableUpbitNotice = true
		c.EnableBithumbNotice = true
		return c, nil
	}
	if err := json.Unmarshal([]byte(raw), &c); err != nil {
		return c, err
	}
	var err error
	if c.BinanceAPISecret, err = config.DecryptSecret(s.masterKey, c.BinanceAPISecret); err != nil {
		return c, err
	}
	if c.UpbitProxyURL, err = config.DecryptSecret(s.masterKey, c.UpbitProxyURL); err != nil {
		return c, err
	}
	for i := range c.KRProxyPool {
		if c.KRProxyPool[i], err = config.DecryptSecret(s.masterKey, c.KRProxyPool[i]); err != nil {
			return c, err
		}
	}
	// 无缝兼容旧单代理配置：自动迁移至韩所代理池并默认开启 Upbit 官方 REST
	if len(c.KRProxyPool) == 0 && strings.TrimSpace(c.UpbitProxyURL) != "" {
		c.KRProxyPool = []string{strings.TrimSpace(c.UpbitProxyURL)}
		c.EnableUpbitNotice = true
	}
	if c.UpbitPerIPInterval <= 0 {
		c.UpbitPerIPInterval = 6.3
	}
	for i := range c.BinanceAccounts {
		if c.BinanceAccounts[i].APISecret, err = config.DecryptSecret(s.masterKey, c.BinanceAccounts[i].APISecret); err != nil {
			return c, err
		}
	}
	// 无缝兼容旧单账户配置：自动迁移至 BinanceAccounts 列表第 1 项
	if len(c.BinanceAccounts) == 0 && c.BinanceAPIKey != "" && c.BinanceAPISecret != "" {
		kt := strings.ToUpper(strings.TrimSpace(c.BinanceKeyType))
		if kt == "" {
			kt = "HMAC"
		}
		c.BinanceAccounts = []domain.BinanceAccount{
			{
				ID:          "default",
				Name:        "主账户",
				Enabled:     true,
				KeyType:     kt,
				APIKey:      c.BinanceAPIKey,
				APISecret:   c.BinanceAPISecret,
				CreatedAtMs: time.Now().UTC().UnixMilli(),
			},
		}
	}
	if c.BinanceAccounts == nil {
		c.BinanceAccounts = []domain.BinanceAccount{}
	}
	return c, nil
}

func (s *Store) SaveGlobalRisk(r domain.GlobalRiskSettings) error {
	b, _ := json.Marshal(r)
	return s.setRawSetting("global_risk", string(b))
}

func (s *Store) GetGlobalRisk() domain.GlobalRiskSettings {
	var r domain.GlobalRiskSettings
	if raw, ok := s.getRawSetting("global_risk"); ok {
		_ = json.Unmarshal([]byte(raw), &r)
	}
	if r.MaxBookTickerAgeMs <= 0 {
		r.MaxBookTickerAgeMs = 10000
	}
	if r.DisplayTimezone == "" {
		r.DisplayTimezone = "Asia/Shanghai"
	}
	return r
}

func (s *Store) SaveTelegramSettings(t domain.TelegramSettings) error {
	var err error
	if t.BotToken, err = config.EncryptSecret(s.masterKey, t.BotToken); err != nil {
		return err
	}
	b, _ := json.Marshal(t)
	return s.setRawSetting("telegram_settings", string(b))
}

func (s *Store) GetTelegramSettings() domain.TelegramSettings {
	var t domain.TelegramSettings
	if raw, ok := s.getRawSetting("telegram_settings"); ok {
		_ = json.Unmarshal([]byte(raw), &t)
		t.BotToken, _ = config.DecryptSecret(s.masterKey, t.BotToken)
	}
	return t
}

func (s *Store) SaveFlashDutySettings(f domain.FlashDutySettings) error {
	var err error
	if f.WebhookURL, err = config.EncryptSecret(s.masterKey, f.WebhookURL); err != nil {
		return err
	}
	if f.AutoResolveSec <= 0 {
		f.AutoResolveSec = 25
	}
	b, _ := json.Marshal(f)
	return s.setRawSetting("flashduty_settings", string(b))
}

func (s *Store) GetFlashDutySettings() domain.FlashDutySettings {
	var f domain.FlashDutySettings
	if raw, ok := s.getRawSetting("flashduty_settings"); ok {
		_ = json.Unmarshal([]byte(raw), &f)
		f.WebhookURL, _ = config.DecryptSecret(s.masterKey, f.WebhookURL)
	}
	if f.AutoResolveSec <= 0 {
		f.AutoResolveSec = 25
	}
	return f
}

// ========== 策略 CRUD ==========

func (s *Store) ListStrategies() ([]domain.Strategy, error) {
	rows, err := s.db.Query(`SELECT id, name, enabled, priority, version, trigger_json, execution_json, take_profit_tiers_json, exit_json, risk_json, updated_at_ms
		FROM strategies ORDER BY priority ASC, id ASC`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	list := make([]domain.Strategy, 0)
	for rows.Next() {
		var st domain.Strategy
		var en int
		var tj, ej, tpj, exj, rj string
		if err := rows.Scan(&st.ID, &st.Name, &en, &st.Priority, &st.Version, &tj, &ej, &tpj, &exj, &rj, &st.UpdatedAtMs); err != nil {
			return nil, err
		}
		st.Enabled = en == 1
		_ = json.Unmarshal([]byte(tj), &st.Trigger)
		_ = json.Unmarshal([]byte(ej), &st.Execution)
		_ = json.Unmarshal([]byte(tpj), &st.TakeProfitTiers)
		_ = json.Unmarshal([]byte(exj), &st.Exit)
		_ = json.Unmarshal([]byte(rj), &st.Risk)
		list = append(list, st)
	}
	return list, rows.Err()
}

func (s *Store) SaveStrategy(st *domain.Strategy) error {
	st.UpdatedAtMs = time.Now().UTC().UnixMilli()
	tj, _ := json.Marshal(st.Trigger)
	ej, _ := json.Marshal(st.Execution)
	tpj, _ := json.Marshal(st.TakeProfitTiers)
	exj, _ := json.Marshal(st.Exit)
	rj, _ := json.Marshal(st.Risk)
	en := 0
	if st.Enabled {
		en = 1
	}
	s.writeMu.Lock()
	defer s.writeMu.Unlock()
	_, err := s.db.Exec(`INSERT INTO strategies(id, name, enabled, priority, version, trigger_json, execution_json, take_profit_tiers_json, exit_json, risk_json, updated_at_ms)
		VALUES(?,?,?,?,?,?,?,?,?,?,?)
		ON CONFLICT(id) DO UPDATE SET
			name=excluded.name,
			enabled=excluded.enabled,
			priority=excluded.priority,
			version=strategies.version + 1,
			trigger_json=excluded.trigger_json,
			execution_json=excluded.execution_json,
			take_profit_tiers_json=excluded.take_profit_tiers_json,
			exit_json=excluded.exit_json,
			risk_json=excluded.risk_json,
			updated_at_ms=excluded.updated_at_ms`,
		st.ID, st.Name, en, st.Priority, st.Version, string(tj), string(ej), string(tpj), string(exj), string(rj), st.UpdatedAtMs)
	return err
}

func (s *Store) DeleteStrategy(id string) error {
	s.writeMu.Lock()
	defer s.writeMu.Unlock()
	_, err := s.db.Exec(`DELETE FROM strategies WHERE id = ?`, id)
	return err
}

// ========== 订单意图（热路径唯一同步写，保障崩溃绝不重开） ==========

var ErrDuplicateIntent = errors.New("重复的策略执行意图，已拦截防重开")

func (s *Store) SaveOrderIntentSync(ctx context.Context, intent domain.OrderIntent) error {
	if intent.AccountID == "" {
		intent.AccountID = "default"
	}
	s.writeMu.Lock()
	defer s.writeMu.Unlock()
	_, err := s.db.ExecContext(ctx, `INSERT INTO order_intents(
		intent_id, account_id, client_order_id, event_uid, strategy_id, symbol, market_type, side, planned_margin_usdt, leverage, state, created_at_ms)
		VALUES(?,?,?,?,?,?,?,?,?,?,?,?)`,
		intent.IntentID, intent.AccountID, intent.ClientOrderID, intent.EventUID, intent.StrategyID,
		intent.Symbol, intent.MarketType, intent.Side, intent.PlannedMarginUSDT.String(),
		intent.Leverage, string(intent.State), intent.CreatedAtMs)
	if err != nil {
		// 唯一键冲突表示同一 account_id + event_uid + strategy_id 已经触发过
		return fmt.Errorf("%w: %v", ErrDuplicateIntent, err)
	}
	return nil
}

func (s *Store) UpdateOrderIntentState(intentID string, state domain.OrderState) {
	s.Enqueue(func() {
		_ = s.UpdateOrderIntentStateSync(intentID, state)
	})
}

func (s *Store) UpdateOrderIntentStateSync(intentID string, state domain.OrderState) error {
	s.writeMu.Lock()
	defer s.writeMu.Unlock()
	_, err := s.db.Exec(`UPDATE order_intents SET state = ? WHERE intent_id = ?`, string(state), intentID)
	return err
}

func (s *Store) HasExecutedAccountEventStrategy(accountID, eventUID, strategyID string) bool {
	if accountID == "" {
		accountID = "default"
	}
	var cnt int
	err := s.db.QueryRow(`SELECT COUNT(1) FROM order_intents WHERE account_id = ? AND event_uid = ? AND strategy_id = ?`,
		accountID, eventUID, strategyID).Scan(&cnt)
	return err == nil && cnt > 0
}

func (s *Store) HasExecutedEventStrategy(eventUID, strategyID string) bool {
	var cnt int
	err := s.db.QueryRow(`SELECT COUNT(1) FROM order_intents WHERE event_uid = ? AND strategy_id = ?`, eventUID, strategyID).Scan(&cnt)
	return err == nil && cnt > 0
}

// ListUnresolvedOrderIntents 返回处于 SUBMITTED 或 UNKNOWN 的在途意图，供启动对账核实。
func (s *Store) ListUnresolvedOrderIntents() ([]domain.OrderIntent, error) {
	rows, err := s.db.Query(`SELECT intent_id, account_id, client_order_id, event_uid, strategy_id, symbol, market_type, side, planned_margin_usdt, leverage, state, created_at_ms
		FROM order_intents WHERE state IN ('SUBMITTED', 'UNKNOWN') ORDER BY created_at_ms ASC`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := make([]domain.OrderIntent, 0)
	for rows.Next() {
		var it domain.OrderIntent
		var marginStr, stateStr string
		if err := rows.Scan(&it.IntentID, &it.AccountID, &it.ClientOrderID, &it.EventUID, &it.StrategyID,
			&it.Symbol, &it.MarketType, &it.Side, &marginStr, &it.Leverage, &stateStr, &it.CreatedAtMs); err != nil {
			return nil, err
		}
		it.PlannedMarginUSDT, _ = decimal.NewFromString(marginStr)
		it.State = domain.OrderState(stateStr)
		out = append(out, it)
	}
	return out, rows.Err()
}

// CalcTodayRealizedPnL 按实际成交时间 (order_fills.filled_at_ms) 精确汇总今日已实现净盈亏（完美覆盖跨自然日分批止盈与当日手续费），并兼容无明细旧记录，查询失败返回 error 供风控失败关闭。
func (s *Store) CalcTodayRealizedPnL() (decimal.Decimal, error) {
	now := time.Now().UTC()
	dayStart := time.Date(now.Year(), now.Month(), now.Day(), 0, 0, 0, 0, time.UTC).UnixMilli()

	// 1. 按成交明细表精确汇总今日落袋的盈亏与 USDT 手续费
	fillRows, err := s.db.Query(`SELECT realized_pnl, commission, commission_asset FROM order_fills WHERE filled_at_ms >= ?`, dayStart)
	if err != nil {
		return decimal.Zero, err
	}
	defer fillRows.Close()
	total := decimal.Zero
	for fillRows.Next() {
		var rpStr, commStr, commAsset string
		if err := fillRows.Scan(&rpStr, &commStr, &commAsset); err != nil {
			return decimal.Zero, err
		}
		rp, _ := decimal.NewFromString(rpStr)
		total = total.Add(rp)
		if strings.EqualFold(commAsset, "USDT") {
			comm, _ := decimal.NewFromString(commStr)
			total = total.Sub(comm)
		}
	}
	if err := fillRows.Err(); err != nil {
		return decimal.Zero, err
	}

	// 2. 兼容尚无 order_fills 明细的历史旧仓位记录
	legacyRows, err := s.db.Query(`SELECT p.realized_pnl, p.fee_usdt FROM positions p
		WHERE (p.opened_at_ms >= ? OR p.closed_at_ms >= ?)
		  AND NOT EXISTS (SELECT 1 FROM order_fills f WHERE f.position_id = p.id)`, dayStart, dayStart)
	if err != nil {
		return decimal.Zero, err
	}
	defer legacyRows.Close()
	for legacyRows.Next() {
		var rpStr, feeStr string
		if err := legacyRows.Scan(&rpStr, &feeStr); err != nil {
			return decimal.Zero, err
		}
		rp, _ := decimal.NewFromString(rpStr)
		fee, _ := decimal.NewFromString(feeStr)
		total = total.Add(rp).Sub(fee)
	}
	return total, legacyRows.Err()
}

// ListAllOpenPositions 无条数上限加载全部未平仓与平仓中(OPEN/CLOSING)持仓（用于启动恢复与完整对账）。
func (s *Store) ListAllOpenPositions() ([]domain.Position, error) {
	return s.listPositionsInternal("ACTIVE", 0)
}

// ========== 持仓、成交、退出挂单 ==========

func (s *Store) UpsertPositionSync(p *domain.Position) error {
	if p.AccountID == "" {
		p.AccountID = "default"
	}
	if p.AccountName == "" {
		p.AccountName = "主账户"
	}
	snap, _ := json.Marshal(p.StrategySnapshot)
	timing, _ := json.Marshal(p.Timing)
	s.writeMu.Lock()
	defer s.writeMu.Unlock()
	_, err := s.db.Exec(`INSERT INTO positions(
		id, account_id, account_name, intent_id, binance_order_id, strategy_id, strategy_name, strategy_version_snapshot_json,
		event_uid, symbol, base_asset, market_type, side, margin_type, margin_usdt, leverage,
		entry_price, entry_qty, remaining_qty, liquidation_price, high_water_mark_pct, order_state, status, close_client_order_id,
		opened_at_ms, closed_at_ms, realized_pnl, fee_usdt, slippage_pct, timing_json
	) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)
	ON CONFLICT(id) DO UPDATE SET
		account_id=excluded.account_id,
		account_name=excluded.account_name,
		binance_order_id=excluded.binance_order_id,
		entry_price=excluded.entry_price,
		entry_qty=excluded.entry_qty,
		remaining_qty=excluded.remaining_qty,
		liquidation_price=excluded.liquidation_price,
		high_water_mark_pct=excluded.high_water_mark_pct,
		order_state=excluded.order_state,
		status=excluded.status,
		close_client_order_id=excluded.close_client_order_id,
		closed_at_ms=excluded.closed_at_ms,
		realized_pnl=excluded.realized_pnl,
		fee_usdt=excluded.fee_usdt,
		slippage_pct=excluded.slippage_pct,
		timing_json=excluded.timing_json`,
		p.ID, p.AccountID, p.AccountName, p.IntentID, p.BinanceOrderID, p.StrategyID, p.StrategyName, string(snap),
		p.EventUID, p.Symbol, p.BaseAsset, p.MarketType, p.Side, p.MarginType, p.MarginUSDT.String(), p.Leverage,
		p.EntryPrice.String(), p.EntryQty.String(), p.RemainingQty.String(), p.LiquidationPrice.String(), p.HighWaterMarkPct.String(),
		string(p.OrderState), p.Status, p.CloseClientOrderID, p.OpenedAtMs, p.ClosedAtMs,
		p.RealizedPnL.String(), p.FeeUSDT.String(), p.SlippagePct.String(), string(timing),
	)
	return err
}

func (s *Store) UpsertExitOrderSync(o *domain.ExitOrder) error {
	s.writeMu.Lock()
	defer s.writeMu.Unlock()
	_, err := s.db.Exec(`INSERT INTO exit_orders(
		id, position_id, tier_index, trigger_profit_pct, close_ratio_pct, target_price, order_qty,
		filled_qty, binance_order_id, client_order_id, order_type, status, error_msg, updated_at_ms
	) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?)
	ON CONFLICT(id) DO UPDATE SET
		filled_qty=excluded.filled_qty,
		binance_order_id=excluded.binance_order_id,
		status=excluded.status,
		error_msg=excluded.error_msg,
		updated_at_ms=excluded.updated_at_ms`,
		o.ID, o.PositionID, o.TierIndex, o.TriggerProfitPct.String(), o.CloseRatioPct.String(),
		o.TargetPrice.String(), o.OrderQty.String(), o.FilledQty.String(),
		o.BinanceOrderID, o.ClientOrderID, o.OrderType, o.Status, o.ErrorMsg, o.UpdatedAtMs,
	)
	return err
}

// InsertOrderFillSync 同步幂等写入成交与盈亏/手续费明细（用于成交后即时更新跨日精确盈亏，非开仓发单前热路径）。
func (s *Store) InsertOrderFillSync(f domain.OrderFill) (inserted bool, err error) {
	s.writeMu.Lock()
	defer s.writeMu.Unlock()
	isExit := 0
	if f.IsExit {
		isExit = 1
	}
	res, err := s.db.Exec(`INSERT OR IGNORE INTO order_fills(
		id, position_id, client_order_id, binance_trade_id, price, qty, realized_pnl, commission, commission_asset, is_exit, filled_at_ms
	) VALUES(?,?,?,?,?,?,?,?,?,?,?)`,
		f.ID, f.PositionID, f.ClientOrderID, f.BinanceTradeID, f.Price.String(),
		f.Qty.String(), f.RealizedPnL.String(), f.Commission.String(), f.CommissionAsset, isExit, f.FilledAtMs)
	if err != nil {
		return false, err
	}
	aff, _ := res.RowsAffected()
	return aff > 0, nil
}

func (s *Store) InsertOrderFillAsync(f domain.OrderFill) {
	s.Enqueue(func() {
		_, _ = s.InsertOrderFillSync(f)
	})
}

func (s *Store) ListPositions(status string, limit int) ([]domain.Position, error) {
	if limit <= 0 {
		limit = 200
	}
	return s.listPositionsInternal(status, limit)
}

func (s *Store) listPositionsInternal(status string, limit int) ([]domain.Position, error) {
	query := `SELECT id, account_id, account_name, intent_id, binance_order_id, strategy_id, strategy_name, strategy_version_snapshot_json,
		event_uid, symbol, base_asset, market_type, side, margin_type, margin_usdt, leverage,
		entry_price, entry_qty, remaining_qty, liquidation_price, high_water_mark_pct, order_state, status, close_client_order_id,
		opened_at_ms, closed_at_ms, realized_pnl, fee_usdt, slippage_pct, timing_json
		FROM positions`
	var args []any
	if status == "ACTIVE" {
		query += ` WHERE status IN ('OPEN', 'CLOSING')`
	} else if status != "" {
		query += ` WHERE status = ?`
		args = append(args, status)
	}
	query += ` ORDER BY opened_at_ms DESC`
	if limit > 0 {
		query += ` LIMIT ?`
		args = append(args, limit)
	}

	rows, err := s.db.Query(query, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	res := make([]domain.Position, 0)
	for rows.Next() {
		var p domain.Position
		var snapStr, timingStr, marginStr, epStr, eqStr, rqStr, liqStr, hwmStr, rpStr, feeStr, slipStr, osStr string
		if err := rows.Scan(&p.ID, &p.AccountID, &p.AccountName, &p.IntentID, &p.BinanceOrderID, &p.StrategyID, &p.StrategyName, &snapStr,
			&p.EventUID, &p.Symbol, &p.BaseAsset, &p.MarketType, &p.Side, &p.MarginType, &marginStr, &p.Leverage,
			&epStr, &eqStr, &rqStr, &liqStr, &hwmStr, &osStr, &p.Status, &p.CloseClientOrderID,
			&p.OpenedAtMs, &p.ClosedAtMs, &rpStr, &feeStr, &slipStr, &timingStr); err != nil {
			return nil, err
		}
		p.MarginUSDT, _ = decimal.NewFromString(marginStr)
		p.EntryPrice, _ = decimal.NewFromString(epStr)
		p.EntryQty, _ = decimal.NewFromString(eqStr)
		p.RemainingQty, _ = decimal.NewFromString(rqStr)
		p.LiquidationPrice, _ = decimal.NewFromString(liqStr)
		p.HighWaterMarkPct, _ = decimal.NewFromString(hwmStr)
		p.RealizedPnL, _ = decimal.NewFromString(rpStr)
		p.FeeUSDT, _ = decimal.NewFromString(feeStr)
		p.SlippagePct, _ = decimal.NewFromString(slipStr)
		p.OrderState = domain.OrderState(osStr)
		var snap domain.Strategy
		if json.Unmarshal([]byte(snapStr), &snap) == nil && snap.ID != "" {
			p.StrategySnapshot = &snap
		}
		_ = json.Unmarshal([]byte(timingStr), &p.Timing)
		p.ExitOrders, _ = s.ListExitOrdersByPosition(p.ID)
		res = append(res, p)
	}
	return res, rows.Err()
}

func (s *Store) ListExitOrdersByPosition(posID string) ([]domain.ExitOrder, error) {
	rows, err := s.db.Query(`SELECT id, position_id, tier_index, trigger_profit_pct, close_ratio_pct,
		target_price, order_qty, filled_qty, binance_order_id, client_order_id, order_type, status, error_msg, updated_at_ms
		FROM exit_orders WHERE position_id = ? ORDER BY tier_index ASC`, posID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := make([]domain.ExitOrder, 0)
	for rows.Next() {
		var o domain.ExitOrder
		var tpStr, crStr, tpriceStr, oqStr, fqStr string
		if err := rows.Scan(&o.ID, &o.PositionID, &o.TierIndex, &tpStr, &crStr, &tpriceStr, &oqStr, &fqStr,
			&o.BinanceOrderID, &o.ClientOrderID, &o.OrderType, &o.Status, &o.ErrorMsg, &o.UpdatedAtMs); err != nil {
			return nil, err
		}
		o.TriggerProfitPct, _ = decimal.NewFromString(tpStr)
		o.CloseRatioPct, _ = decimal.NewFromString(crStr)
		o.TargetPrice, _ = decimal.NewFromString(tpriceStr)
		o.OrderQty, _ = decimal.NewFromString(oqStr)
		o.FilledQty, _ = decimal.NewFromString(fqStr)
		out = append(out, o)
	}
	return out, rows.Err()
}

// ========== 公告、复盘、通知任务、日志异步落盘 ==========

func (s *Store) Enqueue(fn func()) {
	select {
	case s.asyncCh <- fn:
	default:
		// 队列满时绝不阻塞主链路
	}
}

func (s *Store) EnqueueLog(entry domain.LogEntry) {
	s.Enqueue(func() {
		s.writeMu.Lock()
		defer s.writeMu.Unlock()
		_, _ = s.db.Exec(`INSERT INTO system_logs(ts_ms, level, module, trace_id, message) VALUES(?,?,?,?,?)`,
			entry.TsMs, entry.Level, entry.Module, entry.TraceID, entry.Message)
	})
}

func (s *Store) QueryLogsNewestFirst(level, module, keyword string, limit, offset int) ([]domain.LogEntry, int, error) {
	if limit <= 0 || limit > 200 {
		limit = 50
	}
	where := ` WHERE 1=1`
	var args []any
	if level != "" {
		where += ` AND level = ?`
		args = append(args, level)
	}
	if module != "" {
		where += ` AND module = ?`
		args = append(args, module)
	}
	if keyword != "" {
		where += ` AND (message LIKE ? OR trace_id LIKE ?)`
		kw := "%" + keyword + "%"
		args = append(args, kw, kw)
	}

	var total int
	_ = s.db.QueryRow(`SELECT COUNT(1) FROM system_logs`+where, args...).Scan(&total)

	qArgs := append(append([]any{}, args...), limit, offset)
	rows, err := s.db.Query(`SELECT id, ts_ms, level, module, trace_id, message FROM system_logs`+where+` ORDER BY ts_ms DESC, id DESC LIMIT ? OFFSET ?`, qArgs...)
	if err != nil {
		return nil, 0, err
	}
	defer rows.Close()

	list := make([]domain.LogEntry, 0)
	for rows.Next() {
		var e domain.LogEntry
		if err := rows.Scan(&e.ID, &e.TsMs, &e.Level, &e.Module, &e.TraceID, &e.Message); err != nil {
			return nil, 0, err
		}
		list = append(list, e)
	}
	return list, total, rows.Err()
}

func (s *Store) InsertAnnouncementAsync(rec domain.AnnouncementRecord) {
	s.Enqueue(func() {
		qm, _ := json.Marshal(rec.QuoteMarkets)
		s.writeMu.Lock()
		defer s.writeMu.Unlock()
		_, _ = s.db.Exec(`INSERT INTO announcements(
			source_message_id, event_uid, source, venue, event_type, market_scope, target_type,
			quote_markets_json, asset, event_status, title, url, t0_published_ms, t1_received_ms, decision, decision_reason
		) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)`,
			rec.SourceMsgID, rec.EventUID, rec.Source, rec.Venue, rec.EventType, rec.MarketScope,
			rec.TargetType, string(qm), rec.Asset, rec.EventStatus, rec.Title, rec.URL,
			rec.T0PublishedMs, rec.T1ReceivedMs, rec.Decision, rec.DecisionReason)
	})
}

func (s *Store) ListRecentAnnouncements(limit int) ([]domain.AnnouncementRecord, error) {
	if limit <= 0 || limit > 500 {
		limit = 20
	}
	rows, err := s.db.Query(`SELECT id, source_message_id, event_uid, source, venue, event_type, market_scope,
		target_type, quote_markets_json, asset, event_status, title, url, t0_published_ms, t1_received_ms, decision, decision_reason
		FROM announcements ORDER BY t1_received_ms DESC, id DESC LIMIT ?`, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := make([]domain.AnnouncementRecord, 0)
	for rows.Next() {
		var r domain.AnnouncementRecord
		var qmStr string
		if err := rows.Scan(&r.ID, &r.SourceMsgID, &r.EventUID, &r.Source, &r.Venue, &r.EventType, &r.MarketScope,
			&r.TargetType, &qmStr, &r.Asset, &r.EventStatus, &r.Title, &r.URL,
			&r.T0PublishedMs, &r.T1ReceivedMs, &r.Decision, &r.DecisionReason); err != nil {
			return nil, err
		}
		_ = json.Unmarshal([]byte(qmStr), &r.QuoteMarkets)
		out = append(out, r)
	}
	return out, rows.Err()
}

func (s *Store) SaveReplayAsync(r domain.SignalReplay) {
	s.Enqueue(func() {
		s.writeMu.Lock()
		defer s.writeMu.Unlock()
		_, _ = s.db.Exec(`INSERT INTO signal_replays(
			event_uid, symbol, base_price, p_1s, p_3s, p_5s, p_10s, p_30s, p_60s, p_300s, max_gain_pct, max_drawdown_pct, created_at_ms
		) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?)`,
			r.EventUID, r.Symbol, r.BasePrice.String(), r.P1s.String(), r.P3s.String(), r.P5s.String(),
			r.P10s.String(), r.P30s.String(), r.P60s.String(), r.P300s.String(),
			r.MaxGainPct.String(), r.MaxDrawdownPct.String(), r.CreatedAtMs)
	})
}

func (s *Store) ListReplays(limit int) ([]domain.SignalReplay, error) {
	if limit <= 0 {
		limit = 100
	}
	rows, err := s.db.Query(`SELECT id, event_uid, symbol, base_price, p_1s, p_3s, p_5s, p_10s, p_30s, p_60s, p_300s, max_gain_pct, max_drawdown_pct, created_at_ms
		FROM signal_replays ORDER BY created_at_ms DESC LIMIT ?`, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := make([]domain.SignalReplay, 0)
	for rows.Next() {
		var r domain.SignalReplay
		var bp, p1, p3, p5, p10, p30, p60, p300, mg, md string
		if err := rows.Scan(&r.ID, &r.EventUID, &r.Symbol, &bp, &p1, &p3, &p5, &p10, &p30, &p60, &p300, &mg, &md, &r.CreatedAtMs); err != nil {
			return nil, err
		}
		r.BasePrice, _ = decimal.NewFromString(bp)
		r.P1s, _ = decimal.NewFromString(p1)
		r.P3s, _ = decimal.NewFromString(p3)
		r.P5s, _ = decimal.NewFromString(p5)
		r.P10s, _ = decimal.NewFromString(p10)
		r.P30s, _ = decimal.NewFromString(p30)
		r.P60s, _ = decimal.NewFromString(p60)
		r.P300s, _ = decimal.NewFromString(p300)
		r.MaxGainPct, _ = decimal.NewFromString(mg)
		r.MaxDrawdownPct, _ = decimal.NewFromString(md)
		out = append(out, r)
	}
	return out, rows.Err()
}

// ========== 通知恢复任务（FlashDuty 25s Ok 持久化） ==========

func (s *Store) SaveNotificationTask(t domain.NotificationTask) error {
	encURL, err := config.EncryptSecret(s.masterKey, t.WebhookURL)
	if err != nil {
		return err
	}
	s.writeMu.Lock()
	defer s.writeMu.Unlock()
	_, err = s.db.Exec(`INSERT INTO notification_tasks(id, channel, alert_key, webhook_url, payload_json, scheduled_at_ms, status, retry_count)
		VALUES(?,?,?,?,?,?,?,?)
		ON CONFLICT(id) DO UPDATE SET status=excluded.status, retry_count=excluded.retry_count`,
		t.ID, t.Channel, t.AlertKey, encURL, t.PayloadJSON, t.ScheduledAtMs, t.Status, t.RetryCount)
	return err
}

func (s *Store) ListPendingNotificationTasks() ([]domain.NotificationTask, error) {
	rows, err := s.db.Query(`SELECT id, channel, alert_key, webhook_url, payload_json, scheduled_at_ms, status, retry_count
		FROM notification_tasks WHERE status = 'PENDING' ORDER BY scheduled_at_ms ASC`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := make([]domain.NotificationTask, 0)
	for rows.Next() {
		var t domain.NotificationTask
		if err := rows.Scan(&t.ID, &t.Channel, &t.AlertKey, &t.WebhookURL, &t.PayloadJSON, &t.ScheduledAtMs, &t.Status, &t.RetryCount); err != nil {
			return nil, err
		}
		if dec, err := config.DecryptSecret(s.masterKey, t.WebhookURL); err == nil {
			t.WebhookURL = dec
		}
		out = append(out, t)
	}
	return out, rows.Err()
}

// PurgeOldLogs 定时清理超过 N 天的历史日志，保持数据库紧凑。
func (s *Store) PurgeOldLogs(keepDays int) {
	if keepDays <= 0 {
		keepDays = 30
	}
	cutoff := time.Now().UTC().Add(-time.Duration(keepDays) * 24 * time.Hour).UnixMilli()
	s.writeMu.Lock()
	defer s.writeMu.Unlock()
	_, _ = s.db.Exec(`DELETE FROM system_logs WHERE ts_ms < ?`, cutoff)
}
