package web

import (
	"context"
	"encoding/json"
	"io/fs"
	"net/http"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/golang-jwt/jwt/v5"
	"github.com/google/uuid"
	"github.com/gorilla/websocket"
	"github.com/shopspring/decimal"
	"github.com/wuxiansheng8/BNxinhao/backend/internal/config"
	"github.com/wuxiansheng8/BNxinhao/backend/internal/domain"
	"github.com/wuxiansheng8/BNxinhao/backend/internal/engine"
	"github.com/wuxiansheng8/BNxinhao/backend/internal/logger"
	"github.com/wuxiansheng8/BNxinhao/backend/internal/sources"
	"github.com/wuxiansheng8/BNxinhao/backend/internal/store"
	"github.com/wuxiansheng8/BNxinhao/backend/webembed"
)

type Server struct {
	cfg    *config.Config
	store  *store.Store
	log    *logger.Logger
	engine *engine.Engine
	router *gin.Engine

	wsMu      sync.Mutex
	wsClients map[*wsConn]struct{}

	loginMu   sync.Mutex
	loginFail map[string][]int64
}

type wsConn struct {
	conn *websocket.Conn
	mu   sync.Mutex
}

func (w *wsConn) sendJSON(v any) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	_ = w.conn.SetWriteDeadline(time.Now().Add(5 * time.Second))
	return w.conn.WriteJSON(v)
}

func NewServer(cfg *config.Config, st *store.Store, log *logger.Logger, eng *engine.Engine) *Server {
	gin.SetMode(gin.ReleaseMode)
	r := gin.New()
	r.Use(gin.Recovery())

	s := &Server{
		cfg:       cfg,
		store:     st,
		log:       log,
		engine:    eng,
		router:    r,
		wsClients: make(map[*wsConn]struct{}),
		loginFail: make(map[string][]int64),
	}

	eng.BindDashboardCallback(func(topic string, payload any) {
		s.Broadcast(topic, payload)
	})
	log.BindBroadcaster(func(entry domain.LogEntry) {
		s.Broadcast("log", entry)
	})

	s.registerRoutes()
	return s
}

func (s *Server) StartBroadcaster(ctx context.Context) {
	go func() {
		ticker := time.NewTicker(1500 * time.Millisecond)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				s.Broadcast("heartbeat", map[string]any{
					"summary": s.engine.DashboardSummary(),
					"sources": s.engine.SourceHealthList(),
				})
			}
		}
	}()
}

func (s *Server) Broadcast(topic string, data any) {
	msg := map[string]any{
		"topic": topic,
		"ts_ms": time.Now().UTC().UnixMilli(),
		"data":  data,
	}
	s.wsMu.Lock()
	clients := make([]*wsConn, 0, len(s.wsClients))
	for c := range s.wsClients {
		clients = append(clients, c)
	}
	s.wsMu.Unlock()

	for _, c := range clients {
		if err := c.sendJSON(msg); err != nil {
			s.removeWSClient(c)
		}
	}
}

func (s *Server) removeWSClient(c *wsConn) {
	s.wsMu.Lock()
	delete(s.wsClients, c)
	s.wsMu.Unlock()
	_ = c.conn.Close()
}

func (s *Server) Handler() http.Handler {
	return s.router
}

func (s *Server) registerRoutes() {
	api := s.router.Group("/api")
	api.GET("/health", func(c *gin.Context) {
		reconciling, reconcileOK, reconcileErr := s.engine.HealthStatus()
		c.JSON(http.StatusOK, gin.H{
			"ok":              true,
			"reconciling":     reconciling,
			"reconcile_ok":    reconcileOK,
			"reconcile_error": reconcileErr,
			"ts_ms":           time.Now().UTC().UnixMilli(),
		})
	})
	api.POST("/auth/login", s.handleLogin)

	// 本机受控维护接口（仅允许容器内 127.0.0.1 供 upgrade.sh 调在线备份与暂停）
	local := api.Group("/local")
	local.Use(s.localOnlyMiddleware())
	{
		local.POST("/pause", func(c *gin.Context) {
			// 仅在旧容器内存中临时暂停新开仓，不覆盖 SQLite 持久化开关，确保升级重启后恢复原有开仓状态
			r := s.store.GetGlobalRisk()
			r.PauseNewOrders = true
			s.engine.ReloadGlobalRisk(r)
			c.JSON(http.StatusOK, gin.H{"ok": true})
		})
		local.POST("/backup", func(c *gin.Context) {
			var req struct {
				Path string `json:"path"`
			}
			_ = c.ShouldBindJSON(&req)
			if err := s.store.BackupOnline(req.Path); err != nil {
				c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
				return
			}
			c.JSON(http.StatusOK, gin.H{"ok": true})
		})
	}

	auth := api.Group("")
	auth.Use(s.authMiddleware())
	{
		auth.GET("/dashboard", s.handleDashboard)
		auth.GET("/strategies", s.handleListStrategies)
		auth.POST("/strategies", s.handleSaveStrategy)
		auth.PUT("/strategies/:id", s.handleSaveStrategy)
		auth.DELETE("/strategies/:id", s.handleDeleteStrategy)

		auth.GET("/positions", s.handleListPositions)
		auth.POST("/positions/:id/close", s.handleForceClose)
		auth.POST("/positions/:id/cancel-exits", s.handleCancelExits)

		auth.GET("/analytics", s.handleAnalytics)
		auth.GET("/logs", s.handleLogs)

		auth.GET("/settings", s.handleGetSettings)
		auth.POST("/settings/api", s.handleSaveAPICredentials)
		auth.POST("/settings/proxy-pool/test", s.handleTestKRProxyPool)
		auth.POST("/settings/binance-accounts", s.handleSaveBinanceAccount)
		auth.PUT("/settings/binance-accounts/:id", s.handleSaveBinanceAccount)
		auth.PUT("/settings/binance-accounts/:id/toggle", s.handleToggleBinanceAccount)
		auth.DELETE("/settings/binance-accounts/:id", s.handleDeleteBinanceAccount)
		auth.GET("/settings/symbols", s.handleGetSymbols)
		auth.POST("/settings/symbols/refresh", s.handleRefreshSymbols)
		auth.POST("/settings/telegram", s.handleSaveTelegram)
		auth.POST("/settings/telegram/test", s.handleTestTelegram)
		auth.POST("/settings/flashduty", s.handleSaveFlashDuty)
		auth.POST("/settings/flashduty/test", s.handleTestFlashDuty)
		auth.POST("/settings/risk", s.handleSaveGlobalRisk)
		auth.POST("/settings/password", s.handleChangePassword)

		auth.POST("/emergency/pause", s.handleEmergencyPause)
		auth.POST("/emergency/stop", s.handleEmergencyStop)
		auth.POST("/emergency/close-all", s.handleCloseAll)
	}

	s.router.GET("/ws/dashboard", s.handleDashboardWS)

	// 托管内嵌 Vue 3 SPA 静态文件
	if dist, err := webembed.DistFS(); err == nil {
		fileServer := http.FileServer(http.FS(dist))
		s.router.NoRoute(func(c *gin.Context) {
			p := strings.TrimPrefix(c.Request.URL.Path, "/")
			if strings.HasPrefix(p, "api/") || strings.HasPrefix(p, "ws/") {
				c.JSON(http.StatusNotFound, gin.H{"error": "接口不存在"})
				return
			}
			if p == "" {
				p = "index.html"
			}
			if _, err := fs.Stat(dist, p); err == nil {
				fileServer.ServeHTTP(c.Writer, c.Request)
				return
			}
			// SPA History fallback
			b, err := fs.ReadFile(dist, "index.html")
			if err != nil {
				c.String(http.StatusNotFound, "not found")
				return
			}
			c.Data(http.StatusOK, "text/html; charset=utf-8", b)
		})
	}
}

func (s *Server) localOnlyMiddleware() gin.HandlerFunc {
	return func(c *gin.Context) {
		ip := c.ClientIP()
		if ip != "127.0.0.1" && ip != "::1" {
			c.AbortWithStatusJSON(http.StatusForbidden, gin.H{"error": "仅允许本机维护调用"})
			return
		}
		c.Next()
	}
}

func (s *Server) handleLogin(c *gin.Context) {
	ip := c.ClientIP()
	if s.isRateLimited(ip) {
		c.JSON(http.StatusTooManyRequests, gin.H{"error": "登录失败次数过多，请 1 分钟后再试"})
		return
	}

	var req struct {
		Username string `json:"username"`
		Password string `json:"password"`
	}
	if err := c.ShouldBindJSON(&req); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": "请求格式无效"})
		return
	}
	user, hash, err := s.store.GetAuthCredentials()
	if err != nil || req.Username != user || !config.CheckPassword(hash, req.Password) {
		s.recordLoginFail(ip)
		c.JSON(http.StatusUnauthorized, gin.H{"error": "账号或密码错误"})
		return
	}

	token := jwt.NewWithClaims(jwt.SigningMethodHS256, jwt.MapClaims{
		"sub": user,
		"exp": time.Now().Add(7 * 24 * time.Hour).Unix(),
	})
	signed, err := token.SignedString([]byte(s.cfg.JWTSecret))
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": "签发令牌失败"})
		return
	}
	c.JSON(http.StatusOK, gin.H{"token": signed, "username": user})
}

func (s *Server) isRateLimited(ip string) bool {
	s.loginMu.Lock()
	defer s.loginMu.Unlock()
	cutoff := time.Now().Add(-time.Minute).Unix()
	list := s.loginFail[ip]
	kept := list[:0]
	for _, ts := range list {
		if ts >= cutoff {
			kept = append(kept, ts)
		}
	}
	s.loginFail[ip] = kept
	return len(kept) >= 5
}

func (s *Server) recordLoginFail(ip string) {
	s.loginMu.Lock()
	s.loginFail[ip] = append(s.loginFail[ip], time.Now().Unix())
	s.loginMu.Unlock()
}

func (s *Server) verifyJWT(tokStr string) (string, bool) {
	if tokStr == "" {
		return "", false
	}
	tok, err := jwt.Parse(tokStr, func(t *jwt.Token) (any, error) {
		return []byte(s.cfg.JWTSecret), nil
	})
	if err != nil || !tok.Valid {
		return "", false
	}
	if claims, ok := tok.Claims.(jwt.MapClaims); ok {
		sub, _ := claims["sub"].(string)
		return sub, sub != ""
	}
	return "", false
}

func (s *Server) authMiddleware() gin.HandlerFunc {
	return func(c *gin.Context) {
		h := c.GetHeader("Authorization")
		tok := strings.TrimPrefix(h, "Bearer ")
		if _, ok := s.verifyJWT(tok); !ok {
			c.AbortWithStatusJSON(http.StatusUnauthorized, gin.H{"error": "未登录或登录已过期"})
			return
		}
		c.Next()
	}
}

var upgrader = websocket.Upgrader{
	CheckOrigin: func(r *http.Request) bool { return true },
}

func (s *Server) handleDashboardWS(c *gin.Context) {
	tok := c.Query("token")
	if _, ok := s.verifyJWT(tok); !ok {
		c.AbortWithStatus(http.StatusUnauthorized)
		return
	}
	conn, err := upgrader.Upgrade(c.Writer, c.Request, nil)
	if err != nil {
		return
	}
	wc := &wsConn{conn: conn}
	s.wsMu.Lock()
	s.wsClients[wc] = struct{}{}
	s.wsMu.Unlock()

	// 连接立即下发完整快照
	anns, _ := s.store.ListRecentAnnouncements(15)
	_ = wc.sendJSON(map[string]any{
		"topic": "snapshot",
		"ts_ms": time.Now().UTC().UnixMilli(),
		"data": map[string]any{
			"summary":       s.engine.DashboardSummary(),
			"sources":       s.engine.SourceHealthList(),
			"announcements": anns,
			"positions":     s.engine.OpenPositionsSnapshot(),
			"accounts":      s.engine.AccountStatuses(),
			"logs":          s.log.RecentNewestFirst(100),
		},
	})

	go func() {
		defer s.removeWSClient(wc)
		for {
			if _, _, err := conn.ReadMessage(); err != nil {
				return
			}
		}
	}()
}

// ========== API 处理器 ==========

func (s *Server) handleDashboard(c *gin.Context) {
	anns, _ := s.store.ListRecentAnnouncements(10)
	c.JSON(http.StatusOK, gin.H{
		"summary":       s.engine.DashboardSummary(),
		"sources":       s.engine.SourceHealthList(),
		"announcements": anns,
		"positions":     s.engine.OpenPositionsSnapshot(),
	})
}

func (s *Server) handleListStrategies(c *gin.Context) {
	list, err := s.store.ListStrategies()
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
		return
	}
	c.JSON(http.StatusOK, list)
}

func (s *Server) handleSaveStrategy(c *gin.Context) {
	var st domain.Strategy
	if err := c.ShouldBindJSON(&st); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": "策略格式无效: " + err.Error()})
		return
	}
	if idParam := c.Param("id"); idParam != "" {
		st.ID = idParam
	}
	if st.ID == "" {
		st.ID = "strat_" + uuid.NewString()[:8]
	}
	if strings.TrimSpace(st.Name) == "" {
		c.JSON(http.StatusBadRequest, gin.H{"error": "策略名称不能为空"})
		return
	}
	if !st.Execution.MarginUSDT.IsPositive() {
		c.JSON(http.StatusBadRequest, gin.H{"error": "保证金金额必须大于 0"})
		return
	}
	if strings.EqualFold(st.Execution.Direction, "SHORT") && st.Execution.FallbackToSpot {
		st.Execution.FallbackToSpot = false // 强制保护：做空禁止降级普通现货
	}
	// 根据所选产品范围自动联动同步 target_types，防止新建合约策略因漏选 FUTURES_CONTRACT 而永不触发
	if len(st.Trigger.MarketScopes) > 0 {
		ttMap := make(map[string]bool)
		for _, sc := range st.Trigger.MarketScopes {
			switch strings.ToUpper(strings.TrimSpace(sc)) {
			case "SPOT":
				ttMap["SPOT_PAIR"] = true
				ttMap["ASSET_WIDE"] = true
			case "FUTURES":
				ttMap["FUTURES_CONTRACT"] = true
			case "ASSET_WIDE":
				ttMap["ASSET_WIDE"] = true
			}
		}
		tt := make([]string, 0, len(ttMap))
		for k := range ttMap {
			tt = append(tt, k)
		}
		sort.Strings(tt)
		st.Trigger.TargetTypes = tt
	}
	// 校验方案一分批止盈比例总和 = 100%
	if len(st.TakeProfitTiers) == 0 {
		c.JSON(http.StatusBadRequest, gin.H{"error": "请至少配置一档止盈比例"})
		return
	}
	sumClose := decimal.Zero
	for _, t := range st.TakeProfitTiers {
		if !t.ProfitPct.IsPositive() || !t.ClosePct.IsPositive() {
			c.JSON(http.StatusBadRequest, gin.H{"error": "止盈目标涨幅和平仓比例必须大于 0"})
			return
		}
		sumClose = sumClose.Add(t.ClosePct)
	}
	if !sumClose.Equal(decimal.NewFromInt(100)) {
		c.JSON(http.StatusBadRequest, gin.H{"error": "各档位平仓比例之和必须严格等于 100%（当前为 " + sumClose.String() + "%）"})
		return
	}

	if err := s.store.SaveStrategy(&st); err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
		return
	}
	s.engine.ReloadStrategies()
	s.log.Info("策略", "", "已保存策略 [%s] (启用=%v 优先级=%d)", st.Name, st.Enabled, st.Priority)
	c.JSON(http.StatusOK, st)
}

func (s *Server) handleDeleteStrategy(c *gin.Context) {
	id := c.Param("id")
	if err := s.store.DeleteStrategy(id); err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
		return
	}
	s.engine.ReloadStrategies()
	s.log.Info("策略", "", "已删除策略 ID=%s", id)
	c.JSON(http.StatusOK, gin.H{"ok": true})
}

func (s *Server) handleListPositions(c *gin.Context) {
	openList := s.engine.OpenPositionsSnapshot()
	closedList, _ := s.store.ListPositions("CLOSED", 100)
	c.JSON(http.StatusOK, gin.H{
		"open":   openList,
		"closed": closedList,
	})
}

func (s *Server) handleForceClose(c *gin.Context) {
	id := c.Param("id")
	if err := s.engine.ForceClosePosition(c.Request.Context(), id, "MANUAL", "网页手动一键平仓"); err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
		return
	}
	c.JSON(http.StatusOK, gin.H{"ok": true})
}

func (s *Server) handleCancelExits(c *gin.Context) {
	id := c.Param("id")
	if err := s.engine.CancelRemainingExitOrders(c.Request.Context(), id); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return
	}
	c.JSON(http.StatusOK, gin.H{"ok": true})
}

func (s *Server) handleAnalytics(c *gin.Context) {
	anns, _ := s.store.ListRecentAnnouncements(300)
	replays, _ := s.store.ListReplays(100)
	allPos, _ := s.store.ListPositions("", 500)

	// 1. 多源到达速度对比：按 event_uid 分组对比各源 T1
	type srcTiming struct {
		Source string `json:"source"`
		T1Ms   int64  `json:"t1_ms"`
		DiffMs int64  `json:"diff_ms"`
	}
	type raceItem struct {
		EventUID string      `json:"event_uid"`
		Title    string      `json:"title"`
		Fastest  string      `json:"fastest"`
		Sources  []srcTiming `json:"sources"`
	}
	grouped := make(map[string][]domain.AnnouncementRecord)
	for _, a := range anns {
		if strings.HasPrefix(a.EventUID, "UNPARSED:") || a.Asset == "" {
			continue
		}
		grouped[a.EventUID] = append(grouped[a.EventUID], a)
	}
	races := make([]raceItem, 0)
	winCount := make(map[string]int)
	for uid, items := range grouped {
		if len(items) == 0 {
			continue
		}
		sort.Slice(items, func(i, j int) bool { return items[i].T1ReceivedMs < items[j].T1ReceivedMs })
		baseT1 := items[0].T1ReceivedMs
		winCount[items[0].Source]++
		stList := make([]srcTiming, 0, len(items))
		seenSrc := make(map[string]bool)
		for _, it := range items {
			if seenSrc[it.Source] {
				continue
			}
			seenSrc[it.Source] = true
			stList = append(stList, srcTiming{
				Source: it.Source,
				T1Ms:   it.T1ReceivedMs,
				DiffMs: it.T1ReceivedMs - baseT1,
			})
		}
		races = append(races, raceItem{
			EventUID: uid,
			Title:    items[0].Title,
			Fastest:  items[0].Source,
			Sources:  stList,
		})
	}
	sort.Slice(races, func(i, j int) bool {
		return races[i].Sources[0].T1Ms > races[j].Sources[0].T1Ms
	})
	if len(races) > 30 {
		races = races[:30]
	}

	// 2. 按策略统计账单 & 低延迟阶段分布
	type stratStat struct {
		StrategyName string `json:"strategy_name"`
		Trades       int    `json:"trades"`
		Wins         int    `json:"wins"`
		WinRate      float64 `json:"win_rate"`
		NetPnL       string `json:"net_pnl"`
		TotalFee     string `json:"total_fee"`
		AvgSlipPct   string `json:"avg_slip_pct"`
	}
	statMap := make(map[string]*struct {
		name  string
		cnt   int
		wins  int
		pnl   decimal.Decimal
		fee   decimal.Decimal
		slip  decimal.Decimal
	})
	recentLatencies := make([]map[string]any, 0)
	for _, p := range allPos {
		if p.Timing.InternalTotalMs > 0 && len(recentLatencies) < 50 {
			recentLatencies = append(recentLatencies, map[string]any{
				"account_name":       p.AccountName,
				"symbol":             p.Symbol,
				"opened_at_ms":       p.OpenedAtMs,
				"internal_total_ms":  p.Timing.InternalTotalMs,
				"exchange_ack_ms":    p.Timing.ExchangeAckMs,
				"parse_us":           p.Timing.ParseUs,
				"match_us":           p.Timing.MatchUs,
				"risk_us":            p.Timing.RiskUs,
				"intent_save_us":     p.Timing.IntentSaveUs,
				"order_prep_send_us": p.Timing.OrderPrepSendUs,
			})
		}
		if p.Status != "CLOSED" {
			continue
		}
		st, ok := statMap[p.StrategyID]
		if !ok {
			st = &struct {
				name string
				cnt  int
				wins int
				pnl  decimal.Decimal
				fee  decimal.Decimal
				slip decimal.Decimal
			}{name: p.StrategyName}
			statMap[p.StrategyID] = st
		}
		st.cnt++
		net := p.RealizedPnL.Sub(p.FeeUSDT)
		if net.IsPositive() {
			st.wins++
		}
		st.pnl = st.pnl.Add(net)
		st.fee = st.fee.Add(p.FeeUSDT)
		st.slip = st.slip.Add(p.SlippagePct)
	}
	stratStats := make([]stratStat, 0, len(statMap))
	for _, v := range statMap {
		wr := 0.0
		avgSlip := decimal.Zero
		if v.cnt > 0 {
			wr = float64(v.wins) / float64(v.cnt) * 100
			avgSlip = v.slip.Div(decimal.NewFromInt(int64(v.cnt)))
		}
		stratStats = append(stratStats, stratStat{
			StrategyName: v.name,
			Trades:       v.cnt,
			Wins:         v.wins,
			WinRate:      wr,
			NetPnL:       v.pnl.StringFixed(2),
			TotalFee:     v.fee.StringFixed(2),
			AvgSlipPct:   avgSlip.StringFixed(3),
		})
	}

	c.JSON(http.StatusOK, gin.H{
		"summary":          s.engine.DashboardSummary(),
		"source_win_count": winCount,
		"source_races":     races,
		"replays":          replays,
		"strategy_stats":   stratStats,
		"latencies":        recentLatencies,
		"closed_positions": func() []domain.Position {
			out := make([]domain.Position, 0)
			for _, p := range allPos {
				if p.Status == "CLOSED" {
					out = append(out, p)
				}
			}
			return out
		}(),
	})
}

func (s *Server) handleLogs(c *gin.Context) {
	level := c.Query("level")
	module := c.Query("module")
	kw := c.Query("keyword")
	limit, _ := strconv.Atoi(c.DefaultQuery("limit", "100"))
	offset, _ := strconv.Atoi(c.DefaultQuery("offset", "0"))
	list, total, err := s.store.QueryLogsNewestFirst(level, module, kw, limit, offset)
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
		return
	}
	c.JSON(http.StatusOK, gin.H{
		"items": list,
		"total": total,
	})
}

// ========== 全局设置与安全检测 ==========

func (s *Server) buildAccountStatuses(creds domain.APICredentials) []domain.BinanceAccountStatus {
	rtMap := make(map[string]domain.BinanceAccountStatus)
	for _, st := range s.engine.AccountStatuses() {
		rtMap[st.ID] = st
	}
	out := make([]domain.BinanceAccountStatus, 0, len(creds.BinanceAccounts))
	for _, acc := range creds.BinanceAccounts {
		if rt, ok := rtMap[acc.ID]; ok {
			out = append(out, rt)
			continue
		}
		out = append(out, domain.BinanceAccountStatus{
			ID:               acc.ID,
			Name:             acc.Name,
			Enabled:          acc.Enabled,
			KeyType:          acc.KeyType,
			APIKeyMask:       config.MaskSecret(acc.APIKey),
			HasSecret:        acc.APISecret != "",
			CustomMarginUSDT: acc.CustomMarginUSDT,
			DualSidePosition: acc.DualSidePosition,
			EnableFutures:    acc.EnableFutures,
			EnableSpot:       acc.EnableSpot,
			IPRestrict:       acc.IPRestrict,
			FuturesUSDT:      "0.00",
			SpotUSDT:         "0.00",
			CreatedAtMs:      acc.CreatedAtMs,
		})
	}
	return out
}

func (s *Server) handleGetSettings(c *gin.Context) {
	creds, _ := s.store.GetAPICredentials()
	tg := s.store.GetTelegramSettings()
	fd := s.store.GetFlashDutySettings()
	risk := s.store.GetGlobalRisk()

	maskedPool := make([]string, 0, len(creds.KRProxyPool))
	for _, p := range creds.KRProxyPool {
		maskedPool = append(maskedPool, sources.MaskProxyURL(p))
	}
	c.JSON(http.StatusOK, gin.H{
		"binance_accounts": s.buildAccountStatuses(creds),
		"api": map[string]any{
			"kr_proxy_pool_masked":      maskedPool,
			"kr_proxy_pool_count":       len(creds.KRProxyPool),
			"upbit_per_ip_interval_sec": creds.UpbitPerIPInterval,
			"enable_binance_notice":     creds.EnableBinanceNotice,
			"enable_upbit_notice":       creds.EnableUpbitNotice,
			"enable_bithumb_notice":     creds.EnableBithumbNotice,
		},
		"telegram": map[string]any{
			"enabled":         tg.Enabled,
			"bot_token_mask":  config.MaskSecret(tg.BotToken),
			"has_token":       tg.BotToken != "",
			"chat_id":         tg.ChatID,
			"notify_on_open":  tg.NotifyOnOpen,
			"notify_on_tp":    tg.NotifyOnTP,
			"notify_on_close": tg.NotifyOnClose,
			"notify_on_alert": tg.NotifyOnAlert,
		},
		"flashduty": map[string]any{
			"enabled":          fd.Enabled,
			"webhook_url_mask": config.MaskSecret(fd.WebhookURL),
			"has_webhook":      fd.WebhookURL != "",
			"auto_resolve_sec": fd.AutoResolveSec,
			"title_prefix":     fd.TitlePrefix,
		},
		"risk": risk,
	})
}

func (s *Server) handleSaveAPICredentials(c *gin.Context) {
	var req struct {
		KRProxyPoolText     string  `json:"kr_proxy_pool_text"`
		ClearKRProxyPool    bool    `json:"clear_kr_proxy_pool"`
		UpbitPerIPInterval  float64 `json:"upbit_per_ip_interval_sec"`
		EnableBinanceNotice bool    `json:"enable_binance_notice"`
		EnableUpbitNotice   bool    `json:"enable_upbit_notice"`
		EnableBithumbNotice bool    `json:"enable_bithumb_notice"`
	}
	if err := c.ShouldBindJSON(&req); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": "参数格式错误"})
		return
	}

	cur, _ := s.store.GetAPICredentials()
	if req.ClearKRProxyPool {
		cur.KRProxyPool = []string{}
	} else if strings.TrimSpace(req.KRProxyPoolText) != "" {
		cur.KRProxyPool = sources.ParseProxyLines(req.KRProxyPoolText)
	}
	if req.UpbitPerIPInterval >= 1.0 && req.UpbitPerIPInterval <= 60.0 {
		cur.UpbitPerIPInterval = req.UpbitPerIPInterval
	} else if cur.UpbitPerIPInterval <= 0 {
		cur.UpbitPerIPInterval = 6.3
	}
	cur.EnableBinanceNotice = req.EnableBinanceNotice
	cur.EnableUpbitNotice = req.EnableUpbitNotice
	cur.EnableBithumbNotice = req.EnableBithumbNotice

	if err := s.store.SaveAPICredentials(cur); err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
		return
	}
	s.engine.ApplyNewCredentials(context.Background(), cur)
	s.log.Info("系统", "", "官方信号源与韩所代理池配置已保存并热加载（代理数: %d，Upbit 单 IP 间隔: %.1fs）",
		len(cur.KRProxyPool), cur.UpbitPerIPInterval)
	c.JSON(http.StatusOK, gin.H{"ok": true})
}

func (s *Server) handleTestKRProxyPool(c *gin.Context) {
	var req struct {
		KRProxyPoolText string `json:"kr_proxy_pool_text"`
	}
	_ = c.ShouldBindJSON(&req)

	list := sources.ParseProxyLines(req.KRProxyPoolText)
	if len(list) == 0 {
		cur, _ := s.store.GetAPICredentials()
		list = cur.KRProxyPool
	}
	if len(list) == 0 {
		c.JSON(http.StatusBadRequest, gin.H{"error": "请先输入或保存至少一条代理地址"})
		return
	}
	ctx, cancel := context.WithTimeout(c.Request.Context(), 15*time.Second)
	defer cancel()
	results := sources.TestKRProxyPool(ctx, list)
	c.JSON(http.StatusOK, gin.H{"ok": true, "results": results})
}

// handleSaveBinanceAccount 支持通过“+”新增或编辑任意独立币安实盘账户，并强制执行 DEC-07 提现高危拦截。
func (s *Server) handleSaveBinanceAccount(c *gin.Context) {
	var req struct {
		ID               string          `json:"id"`
		Name             string          `json:"name"`
		Enabled          bool            `json:"enabled"`
		KeyType          string          `json:"key_type"`
		APIKey           string          `json:"api_key"`
		APISecret        string          `json:"api_secret"`
		CustomMarginUSDT decimal.Decimal `json:"custom_margin_usdt"`
	}
	if err := c.ShouldBindJSON(&req); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": "账户参数格式错误: " + err.Error()})
		return
	}
	if idParam := strings.TrimSpace(c.Param("id")); idParam != "" {
		req.ID = idParam
	}

	cur, _ := s.store.GetAPICredentials()
	editIdx := -1
	if req.ID != "" {
		for i := range cur.BinanceAccounts {
			if cur.BinanceAccounts[i].ID == req.ID {
				editIdx = i
				break
			}
		}
	}

	var target domain.BinanceAccount
	if editIdx >= 0 {
		target = cur.BinanceAccounts[editIdx]
	} else {
		target = domain.BinanceAccount{
			ID:          "acc_" + uuid.NewString()[:8],
			Enabled:     true,
			KeyType:     "HMAC",
			CreatedAtMs: time.Now().UTC().UnixMilli(),
		}
	}

	name := strings.TrimSpace(req.Name)
	if name == "" {
		if target.Name != "" {
			name = target.Name
		} else {
			name = "币安账户 " + strconv.Itoa(len(cur.BinanceAccounts)+1)
		}
	}
	target.Name = name
	target.Enabled = req.Enabled
	if kt := strings.ToUpper(strings.TrimSpace(req.KeyType)); kt != "" {
		target.KeyType = kt
	}
	if ak := strings.TrimSpace(req.APIKey); ak != "" {
		target.APIKey = ak
	}
	if as := strings.TrimSpace(req.APISecret); as != "" {
		target.APISecret = as
	}
	if req.CustomMarginUSDT.IsNegative() {
		target.CustomMarginUSDT = decimal.Zero
	} else {
		target.CustomMarginUSDT = req.CustomMarginUSDT
	}

	if target.APIKey == "" || target.APISecret == "" {
		c.JSON(http.StatusBadRequest, gin.H{"error": "请完整填写 Binance API Key 与 Secret / 私钥"})
		return
	}

	// 防止误将同一个 API Key 重复添加为两个账户导致同一账户双倍重开或撤单冲突
	for i, other := range cur.BinanceAccounts {
		if i != editIdx && strings.EqualFold(other.APIKey, target.APIKey) {
			c.JSON(http.StatusBadRequest, gin.H{"error": "该 API Key 已存在于账户 [" + other.Name + "] 中，请勿重复添加同一密钥"})
			return
		}
	}

	ctx, cancel := context.WithTimeout(c.Request.Context(), 10*time.Second)
	rep, err := s.engine.TestBinanceKeys(ctx, target.KeyType, target.APIKey, target.APISecret)
	cancel()
	if err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": "币安 API 连通性校验失败：" + err.Error()})
		return
	}
	// DEC-07 核心铁律：检测到开启提现权限，直接高危警告并阻止保存！
	if rep.EnableWithdrawals {
		s.log.Error("风控", "", "拦截高危币安 API 保存 [%s]：检测到该 Key 开启了提现权限！", target.Name)
		c.JSON(http.StatusBadRequest, gin.H{
			"error":  rep.Message,
			"report": rep,
		})
		return
	}

	target.DualSidePosition = rep.DualSidePosition
	target.EnableFutures = rep.EnableFutures
	target.EnableSpot = rep.EnableSpot
	target.IPRestrict = rep.IPRestrict

	if editIdx >= 0 {
		cur.BinanceAccounts[editIdx] = target
	} else {
		cur.BinanceAccounts = append(cur.BinanceAccounts, target)
	}

	if err := s.store.SaveAPICredentials(cur); err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
		return
	}
	s.engine.ApplyNewCredentials(context.Background(), cur)
	s.log.Info("系统", "", "币安实盘账户 [%s] 已保存并热加载 (启用=%v 密钥类型=%s)", target.Name, target.Enabled, target.KeyType)
	c.JSON(http.StatusOK, gin.H{
		"ok":       true,
		"report":   rep,
		"accounts": s.buildAccountStatuses(cur),
	})
}

func (s *Server) handleToggleBinanceAccount(c *gin.Context) {
	id := strings.TrimSpace(c.Param("id"))
	var req struct {
		Enabled bool `json:"enabled"`
	}
	if err := c.ShouldBindJSON(&req); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": "参数错误"})
		return
	}
	cur, _ := s.store.GetAPICredentials()
	foundIdx := -1
	for i := range cur.BinanceAccounts {
		if cur.BinanceAccounts[i].ID == id {
			foundIdx = i
			break
		}
	}
	if foundIdx < 0 {
		c.JSON(http.StatusNotFound, gin.H{"error": "未找到该币安账户"})
		return
	}
	cur.BinanceAccounts[foundIdx].Enabled = req.Enabled
	if err := s.store.SaveAPICredentials(cur); err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
		return
	}
	s.engine.ApplyNewCredentials(context.Background(), cur)
	s.log.Info("系统", "", "币安实盘账户 [%s] 状态已切换为: 启用=%v", cur.BinanceAccounts[foundIdx].Name, req.Enabled)
	c.JSON(http.StatusOK, gin.H{
		"ok":       true,
		"accounts": s.buildAccountStatuses(cur),
	})
}

func (s *Server) handleDeleteBinanceAccount(c *gin.Context) {
	id := strings.TrimSpace(c.Param("id"))
	if s.engine.AccountHasOpenPosition(id) {
		c.JSON(http.StatusBadRequest, gin.H{"error": "该账户当前仍有未平仓持仓，请先在《持仓与挂单》平仓后再删除！"})
		return
	}
	cur, _ := s.store.GetAPICredentials()
	next := make([]domain.BinanceAccount, 0, len(cur.BinanceAccounts))
	deletedName := ""
	for _, acc := range cur.BinanceAccounts {
		if acc.ID == id {
			deletedName = acc.Name
			continue
		}
		next = append(next, acc)
	}
	if deletedName == "" {
		c.JSON(http.StatusNotFound, gin.H{"error": "未找到该币安账户"})
		return
	}
	cur.BinanceAccounts = next
	if err := s.store.SaveAPICredentials(cur); err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
		return
	}
	s.engine.ApplyNewCredentials(context.Background(), cur)
	s.log.Warn("系统", "", "已删除币安实盘账户 [%s]", deletedName)
	c.JSON(http.StatusOK, gin.H{
		"ok":       true,
		"accounts": s.buildAccountStatuses(cur),
	})
}

func (s *Server) handleGetSymbols(c *gin.Context) {
	rules, updatedMs, errStr := s.engine.SymbolCacheSnapshot()
	c.JSON(http.StatusOK, gin.H{
		"items":         rules,
		"updated_at_ms": updatedMs,
		"last_error":    errStr,
	})
}

func (s *Server) handleRefreshSymbols(c *gin.Context) {
	if err := s.engine.ForceRefreshSymbols(c.Request.Context()); err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
		return
	}
	rules, updatedMs, _ := s.engine.SymbolCacheSnapshot()
	c.JSON(http.StatusOK, gin.H{"items": rules, "updated_at_ms": updatedMs})
}

func (s *Server) handleSaveTelegram(c *gin.Context) {
	var req domain.TelegramSettings
	if err := c.ShouldBindJSON(&req); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": "参数错误"})
		return
	}
	cur := s.store.GetTelegramSettings()
	if strings.TrimSpace(req.BotToken) != "" {
		cur.BotToken = strings.TrimSpace(req.BotToken)
	}
	cur.Enabled = req.Enabled
	cur.ChatID = strings.TrimSpace(req.ChatID)
	cur.NotifyOnOpen = req.NotifyOnOpen
	cur.NotifyOnTP = req.NotifyOnTP
	cur.NotifyOnClose = req.NotifyOnClose
	cur.NotifyOnAlert = req.NotifyOnAlert

	if err := s.store.SaveTelegramSettings(cur); err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
		return
	}
	s.engine.ReloadNotifier()
	c.JSON(http.StatusOK, gin.H{"ok": true})
}

func (s *Server) handleTestTelegram(c *gin.Context) {
	var req struct {
		BotToken string `json:"bot_token"`
		ChatID   string `json:"chat_id"`
	}
	_ = c.ShouldBindJSON(&req)
	cur := s.store.GetTelegramSettings()
	tok := strings.TrimSpace(req.BotToken)
	if tok == "" {
		tok = cur.BotToken
	}
	cid := strings.TrimSpace(req.ChatID)
	if cid == "" {
		cid = cur.ChatID
	}
	if tok == "" || cid == "" {
		c.JSON(http.StatusBadRequest, gin.H{"error": "请先填写 Bot Token 与 Chat ID"})
		return
	}
	if err := s.engine.TestTelegram(tok, cid); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": "发送失败: " + err.Error()})
		return
	}
	c.JSON(http.StatusOK, gin.H{"ok": true})
}

func (s *Server) handleSaveFlashDuty(c *gin.Context) {
	var req domain.FlashDutySettings
	if err := c.ShouldBindJSON(&req); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": "参数错误"})
		return
	}
	cur := s.store.GetFlashDutySettings()
	if strings.TrimSpace(req.WebhookURL) != "" {
		cur.WebhookURL = strings.TrimSpace(req.WebhookURL)
	}
	cur.Enabled = req.Enabled
	cur.AutoResolveSec = req.AutoResolveSec
	cur.TitlePrefix = req.TitlePrefix
	if cur.AutoResolveSec <= 0 {
		cur.AutoResolveSec = 25
	}
	if err := s.store.SaveFlashDutySettings(cur); err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
		return
	}
	s.engine.ReloadNotifier()
	c.JSON(http.StatusOK, gin.H{"ok": true})
}

func (s *Server) handleTestFlashDuty(c *gin.Context) {
	var req domain.FlashDutySettings
	_ = c.ShouldBindJSON(&req)
	cur := s.store.GetFlashDutySettings()
	if strings.TrimSpace(req.WebhookURL) == "" {
		req.WebhookURL = cur.WebhookURL
	}
	if req.AutoResolveSec <= 0 {
		req.AutoResolveSec = cur.AutoResolveSec
	}
	if req.TitlePrefix == "" {
		req.TitlePrefix = cur.TitlePrefix
	}
	if req.WebhookURL == "" {
		c.JSON(http.StatusBadRequest, gin.H{"error": "请先填写 FlashDuty Webhook 地址"})
		return
	}
	if err := s.engine.TestFlashDuty(req); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": "触发失败: " + err.Error()})
		return
	}
	c.JSON(http.StatusOK, gin.H{"ok": true, "auto_resolve_sec": req.AutoResolveSec})
}

func (s *Server) handleSaveGlobalRisk(c *gin.Context) {
	var r domain.GlobalRiskSettings
	if err := c.ShouldBindJSON(&r); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": "风控参数无效"})
		return
	}
	if r.MaxBookTickerAgeMs <= 0 {
		r.MaxBookTickerAgeMs = 10000
	}
	if r.DisplayTimezone == "" {
		r.DisplayTimezone = "Asia/Shanghai"
	}
	if err := s.store.SaveGlobalRisk(r); err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
		return
	}
	s.engine.ReloadGlobalRisk(r)
	s.log.Info("风控", "", "全局风控配置已更新")
	c.JSON(http.StatusOK, r)
}

func (s *Server) handleChangePassword(c *gin.Context) {
	var req struct {
		OldPassword string `json:"old_password"`
		NewPassword string `json:"new_password"`
	}
	if err := c.ShouldBindJSON(&req); err != nil || len(req.NewPassword) < 6 {
		c.JSON(http.StatusBadRequest, gin.H{"error": "新密码长度不能少于 6 位"})
		return
	}
	_, hash, err := s.store.GetAuthCredentials()
	if err != nil || !config.CheckPassword(hash, req.OldPassword) {
		c.JSON(http.StatusBadRequest, gin.H{"error": "当前密码不正确"})
		return
	}
	if err := s.store.UpdatePassword(req.NewPassword); err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
		return
	}
	s.log.Info("系统", "", "网页管理登录密码已修改")
	c.JSON(http.StatusOK, gin.H{"ok": true})
}

func (s *Server) handleEmergencyPause(c *gin.Context) {
	var req struct {
		Paused bool `json:"paused"`
	}
	_ = json.NewDecoder(c.Request.Body).Decode(&req)
	r := s.store.GetGlobalRisk()
	r.PauseNewOrders = req.Paused
	_ = s.store.SaveGlobalRisk(r)
	s.engine.ReloadGlobalRisk(r)
	if req.Paused {
		s.log.Warn("风控", "", "操作员已开启【暂停新开仓】")
	} else {
		s.log.Info("风控", "", "操作员已恢复新开仓")
	}
	c.JSON(http.StatusOK, r)
}

func (s *Server) handleEmergencyStop(c *gin.Context) {
	var req struct {
		Stop bool `json:"stop"`
	}
	_ = json.NewDecoder(c.Request.Body).Decode(&req)
	r := s.store.GetGlobalRisk()
	r.EmergencyStop = req.Stop
	_ = s.store.SaveGlobalRisk(r)
	s.engine.ReloadGlobalRisk(r)
	if req.Stop {
		s.log.Error("风控", "", "操作员已按下【紧急停机】：停止一切新开仓，继续守护已有持仓止损/止盈！")
	} else {
		s.log.Info("风控", "", "操作员已解除紧急停机状态")
	}
	c.JSON(http.StatusOK, r)
}

func (s *Server) handleCloseAll(c *gin.Context) {
	cnt := s.engine.CloseAllPositions(c.Request.Context())
	s.log.Warn("交易", "", "操作员触发【一键全部平仓】，共执行 %d 笔持仓平仓", cnt)
	c.JSON(http.StatusOK, gin.H{"closed": cnt})
}
