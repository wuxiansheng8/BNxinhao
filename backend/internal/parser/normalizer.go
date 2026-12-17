package parser

import (
	"fmt"
	"regexp"
	"sort"
	"strings"
	"time"

	"github.com/wuxiansheng8/BNxinhao/backend/internal/domain"
)

var (
	reParensTicker = regexp.MustCompile(`\(([A-Z0-9]{2,15})\)`)
	rePairQuote    = regexp.MustCompile(`\b([A-Z0-9]{2,15})/(USDT|BTC|ETH|KRW|TRY|BRL|FDUSD|USDC|BNB|EUR)\b`)
	reFuturesPair  = regexp.MustCompile(`\b([A-Z0-9]{2,15})USDT\b`)
	reMarketsWord  = regexp.MustCompile(`\b(KRW|USDT|BTC|ETH)\b`)
	reMultiLineKo  = regexp.MustCompile(`(?i)([A-Z0-9]{2,15})\s*\(([^)]*(?:KRW|USDT|BTC|ETH)[^)]*)\)`)
	reWillListEn   = regexp.MustCompile(`(?i)(?:will\s+list|new\s+cryptocurrency\s+listing|market\s+support\s+for)\s+([A-Z0-9,\s()/-]+)`)
	reWillDelistEn = regexp.MustCompile(`(?i)(?:will\s+delist|notice\s+of\s+delisting|removal\s+of\s+trading\s+pairs|will\s+remove|termination\s+of\s+trading\s+support\s+for)\s+([A-Z0-9,\s()/-]+)`)
	reUpperToken   = regexp.MustCompile(`\b([A-Z][A-Z0-9]{1,14})\b`)
	reClauseSplit  = regexp.MustCompile(`[;；。.\r\n]+`)
	reHTMLTable    = regexp.MustCompile(`(?is)<table\b[^>]*>(.*?)</table>`)
	reHTMLTableRow = regexp.MustCompile(`(?is)<tr\b[^>]*>(.*?)</tr>`)
	reHTMLTableTD  = regexp.MustCompile(`(?is)<td\b[^>]*>(.*?)</td>`)
	reHTMLTagStrip = regexp.MustCompile(`<[^>]+>`)
)

var stopWords = map[string]bool{
	"KRW": true, "USDT": true, "BTC": true, "ETH": true, "USD": true,
	"NEW": true, "THE": true, "AND": true, "FOR": true, "WITH": true,
	"SPOT": true, "FUTURES": true, "PERPETUAL": true, "CONTRACT": true,
	"UPBIT": true, "BINANCE": true, "BITHUMB": true, "MARKET": true,
	"MARKETS": true, "TRADING": true, "PAIR": true, "PAIRS": true,
	"WILL": true, "LIST": true, "DELIST": true, "ADD": true, "ADDS": true,
	"ALPHA": true, "MARGIN": true, "LOAN": true, "EARN": true,
	"UTC": true, "KST": true, "AM": true, "PM": true, "AT": true,
	"ON": true, "IN": true, "TO": true, "BY": true, "OF": true, "FROM": true,
	"SEED": true, "TAG": true, "APPLIED": true, "NOTICE": true, "SUPPORT": true,
}

// Normalize 将任意渠道的 RawMessage 解析并按单币种拆分为标准事件切片。
func Normalize(raw domain.RawMessage) []domain.NormalizedEvent {
	parsedAt := time.Now()
	text := strings.TrimSpace(raw.Title + "\n" + raw.Body)
	lower := strings.ToLower(text)
	titleLower := strings.ToLower(raw.Title)

	venue := detectVenue(raw.VenueHint, lower)
	if venue == "" {
		return nil
	}

	evType, scope, targetType := classifyEvent(venue, titleLower, lower)
	if evType == domain.EventOther || evType == domain.EventMaintenance {
		return []domain.NormalizedEvent{
			buildEvent(raw, venue, evType, scope, targetType, "", nil, false, parsedAt),
		}
	}

	// 尝试针对“多币种各自对应不同市场”的场景独立拆分（如 AAA(KRW), BBB(KRW, USDT)）
	coinMarkets := extractPerAssetMarkets(raw.Title, raw.Body, raw.CoinsHint, evType, targetType)
	if len(coinMarkets) == 0 {
		return []domain.NormalizedEvent{
			buildEvent(raw, venue, evType, scope, targetType, "", extractGlobalMarkets(text), false, parsedAt),
		}
	}

	out := make([]domain.NormalizedEvent, 0, len(coinMarkets))
	for _, cm := range coinMarkets {
		complete := true
		if evType == domain.EventListing && len(cm.Markets) == 0 {
			complete = false
		}
		out = append(out, buildEvent(raw, venue, evType, scope, targetType, cm.Asset, cm.Markets, complete, parsedAt))
	}
	return out
}

func buildEvent(
	raw domain.RawMessage,
	venue string,
	evType domain.EventType,
	scope, targetType, asset string,
	markets []string,
	marketComplete bool,
	parsedAt time.Time,
) domain.NormalizedEvent {
	pub := raw.PublishedAt.UTC()
	if pub.IsZero() {
		pub = raw.ReceivedAt.UTC()
	}
	// 采用 30 分钟时间窗口指纹替代自然日拼接，防止跨午夜重复触发且避免同日两次不同公告误合并
	bucket := pub.Unix() / 1800
	uid := fmt.Sprintf("%s:%s:%s:%s:%d", venue, evType, scope, asset, bucket)
	if asset == "" {
		uid = fmt.Sprintf("%s:%s:%s:NOASSET:%d", venue, evType, scope, pub.UnixMilli())
	}
	return domain.NormalizedEvent{
		EventUID:        uid,
		SourceMessageID: raw.SourceMessageID,
		Source:          raw.Source,
		Venue:           venue,
		EventType:       evType,
		MarketScope:     scope,
		TargetType:      targetType,
		QuoteMarkets:    markets,
		Asset:           asset,
		EventStatus:     raw.EventStatus,
		Title:           raw.Title,
		URL:             raw.URL,
		MarketComplete:  marketComplete,
		PublishedAt:     pub,
		ReceivedAt:      raw.ReceivedAt,
		ParsedAt:        parsedAt,
	}
}

func detectVenue(hint, lower string) string {
	if hint != "" {
		return strings.ToUpper(hint)
	}
	switch {
	case strings.Contains(lower, "upbit"):
		return "UPBIT"
	case strings.Contains(lower, "bithumb"):
		return "BITHUMB"
	case strings.Contains(lower, "binance"):
		return "BINANCE"
	default:
		return ""
	}
}

func classifyEvent(venue, titleLower, fullLower string) (domain.EventType, string, string) {
	// 0. 优先排除上币纪念空投、交易大赛、营销活动及传统金融/股票类产品（TradFi / bStocks）
	promoKw := []string{
		"이벤트", "에어드랍", "기념", "airdrop", "competition", "campaign",
		"giveaway", "learn & earn", "learn and earn", "tournament", "promotion",
		"空投", "竞赛", "瓜分", "锦标赛", "抽奖", "tradfi", "bstocks", "tokenized securities",
	}
	for _, kw := range promoKw {
		if strings.Contains(titleLower, kw) {
			return domain.EventOther, "ASSET_WIDE", "ASSET_WIDE"
		}
	}
	if strings.Contains(fullLower, "categories:") && strings.Contains(fullLower, "이벤트") && !strings.Contains(fullLower, "마켓추가") {
		return domain.EventOther, "ASSET_WIDE", "ASSET_WIDE"
	}

	// 0.5 币安仅杠杆/借币下架（非现货/合约/全面下架），按策略规范排除（覆盖英/中双语）
	if venue == "BINANCE" && (strings.Contains(titleLower, "margin will delist") ||
		strings.Contains(titleLower, "margin and loans will delist") ||
		strings.Contains(titleLower, "loans will delist") ||
		strings.Contains(titleLower, "vip loan will delist") ||
		((strings.Contains(titleLower, "杠杆") || strings.Contains(titleLower, "借币") || strings.Contains(titleLower, "借贷")) &&
			(strings.Contains(titleLower, "下架") || strings.Contains(titleLower, "移除") || strings.Contains(titleLower, "delist")))) {
		return domain.EventMaintenance, "ASSET_WIDE", "ASSET_WIDE"
	}

	// 1. 排除维护、充提暂停、理财、观察标签等干扰公告
	maintenanceKw := []string{
		"maintenance", "suspend", "suspension", "deposit", "withdrawal",
		"입출금", "점검", "네트워크", "업그레이드", "margin", "earn", "simple earn",
		"loan", "vip loan", "leverage", "funding rate", "adds ", "will add",
		"monitoring tag", "유의종목", "투자유의", "warning",
		"充提暂停", "暂停充值", "暂停提现", "恢复提现", "恢复充提", "网络升级", "钱包维护",
	}
	// 注意：仅当不是明确上新/下架时拦截；若标题明确包含 투자유의 / monitoring tag 归为 WARNING
	if strings.Contains(titleLower, "monitoring tag") || strings.Contains(titleLower, "투자유의") || strings.Contains(titleLower, "거래유의") {
		return domain.EventWarning, "ASSET_WIDE", "ASSET_WIDE"
	}
	// Binance Adds ABC/TRY 等非首次上新明确忽略
	if venue == "BINANCE" && (strings.Contains(titleLower, "adds ") || strings.Contains(titleLower, "new trading pair")) &&
		!strings.Contains(titleLower, "will list") && !strings.Contains(titleLower, "will launch") {
		return domain.EventOther, "SPOT", "SPOT_PAIR"
	}
	for _, kw := range maintenanceKw {
		if strings.Contains(titleLower, kw) &&
			!strings.Contains(titleLower, "will list") &&
			!strings.Contains(titleLower, "will delist") &&
			!(strings.Contains(titleLower, "신규") && strings.Contains(titleLower, "거래지원")) &&
			!(strings.Contains(titleLower, "거래지원") && strings.Contains(titleLower, "종료")) &&
			!strings.Contains(titleLower, "新增数字资产") &&
			!strings.Contains(titleLower, "新增交易支持") &&
			!strings.Contains(titleLower, "新币上线") &&
			!strings.Contains(titleLower, "新增市场") &&
			!strings.Contains(titleLower, "终止交易支持") {
			return domain.EventMaintenance, "ASSET_WIDE", "ASSET_WIDE"
		}
	}

	// 2. 下架判定（先判仅删个别交易对 vs 全面/合约下架）
	if strings.Contains(titleLower, "remove trading pair") ||
		strings.Contains(titleLower, "removal of spot trading pair") ||
		strings.Contains(titleLower, "will remove") {
		// 仅移除如 ABC/BTC 等个别现货交易对，除非明确写 delist token/contract
		if !strings.Contains(titleLower, "delist") && !strings.Contains(titleLower, "perpetual") {
			return domain.EventDelistPair, "SPOT", "SPOT_PAIR"
		}
	}
	if strings.Contains(titleLower, "delist") ||
		(strings.Contains(titleLower, "거래지원") && strings.Contains(titleLower, "종료")) ||
		strings.Contains(titleLower, "상장폐지") ||
		strings.Contains(titleLower, "termination of trading support") ||
		strings.Contains(titleLower, "trading support to end") ||
		strings.Contains(titleLower, "终止交易支持") ||
		strings.Contains(titleLower, "停止交易支持") ||
		strings.Contains(titleLower, "即将下架") ||
		strings.Contains(fullLower, "will delist") {
		if strings.Contains(titleLower, "futures") || strings.Contains(titleLower, "perpetual") || strings.Contains(titleLower, "usdt-m") || strings.Contains(titleLower, "usdⓢ-m") {
			return domain.EventDelisting, "FUTURES", "FUTURES_CONTRACT"
		}
		if strings.Contains(titleLower, "spot") || rePairQuote.MatchString(titleLower) {
			return domain.EventDelisting, "SPOT", "SPOT_PAIR"
		}
		return domain.EventDelisting, "ASSET_WIDE", "ASSET_WIDE"
	}

	// 3. 上新判定（兼容英/韩/中三语，包括 EQN 韩所频道无英文仅推中文标题的场景）
	if !strings.Contains(titleLower, "resume listing") && (strings.Contains(titleLower, "will list") ||
		strings.Contains(titleLower, "new cryptocurrency listing") ||
		(strings.Contains(titleLower, "신규") && strings.Contains(titleLower, "거래지원")) ||
		strings.Contains(titleLower, "마켓 추가") ||
		strings.Contains(titleLower, "디지털 자산 추가") ||
		strings.Contains(titleLower, "market support") ||
		strings.Contains(titleLower, "will launch") ||
		strings.Contains(titleLower, "新增数字资产") ||
		strings.Contains(titleLower, "新增交易支持") ||
		strings.Contains(titleLower, "新币上线") ||
		strings.Contains(titleLower, "新增市场") ||
		strings.Contains(titleLower, "上线交易")) {
		if strings.Contains(titleLower, "futures") || strings.Contains(titleLower, "perpetual") || strings.Contains(titleLower, "永续合约") {
			return domain.EventListing, "FUTURES", "FUTURES_CONTRACT"
		}
		return domain.EventListing, "SPOT", "SPOT_PAIR"
	}

	return domain.EventOther, "ASSET_WIDE", "ASSET_WIDE"
}

type assetMarket struct {
	Asset   string
	Markets []string
}

func extractPerAssetMarkets(title, body string, hints []string, evType domain.EventType, targetType string) []assetMarket {
	combined := title + "\n" + body

	// 0. 最高优先级：Upbit 官方公告正文结构化 HTML <table> 表格（如 <tr><td>낫코인(NOT)</td><td>KRW, USDT</td>...</tr>）
	if evType == domain.EventListing && strings.Contains(strings.ToLower(body), "<td") {
		if tbl := extractHTMLTableAssetMarkets(body); len(tbl) > 0 {
			return tbl
		}
	}

	// 1. 优先尝试匹配多币种显式对应格式，例如 "XYZ (KRW, USDT), ABC (KRW)"
	if matches := reMultiLineKo.FindAllStringSubmatch(combined, -1); len(matches) > 0 {
		seen := make(map[string]map[string]bool)
		order := make([]string, 0)
		for _, m := range matches {
			asset := strings.ToUpper(strings.TrimSpace(m[1]))
			if stopWords[asset] {
				continue
			}
			mkts := extractGlobalMarkets(m[2])
			if _, ok := seen[asset]; !ok {
				seen[asset] = make(map[string]bool)
				order = append(order, asset)
			}
			for _, mk := range mkts {
				seen[asset][mk] = true
			}
		}
		if len(order) > 0 {
			res := make([]assetMarket, 0, len(order))
			for _, a := range order {
				mkList := make([]string, 0, len(seen[a]))
				for mk := range seen[a] {
					mkList = append(mkList, mk)
				}
				sort.Strings(mkList)
				res = append(res, assetMarket{Asset: a, Markets: mkList})
			}
			return res
		}
	}

	// 2. 提取单/多币种
	assets := extractAssets(title, body, hints, evType, targetType)
	if len(assets) == 0 {
		return nil
	}

	// 2.1 标题优先原则：若标题已明确写明计价市场，直接只采信标题市场，避免正文“单次提现限额 KRW 100 million”等噪声污染
	if titleMarkets := extractGlobalMarkets(title); len(titleMarkets) > 0 {
		res := make([]assetMarket, 0, len(assets))
		for _, a := range assets {
			res = append(res, assetMarket{Asset: a, Markets: titleMarkets})
		}
		return res
	}

	// 2.2 分句「币种组 — 市场组」精准配对：专治多币种汇总上新（如 EQN #22745: BNB 上线 KRW/BTC/USDT；BANK/ZEST 上线 BTC/USDT）
	if evType == domain.EventListing && strings.TrimSpace(body) != "" {
		if grouped := extractClauseAssetMarkets(body, assets); len(grouped) > 0 {
			res := make([]assetMarket, 0, len(assets))
			for _, a := range assets {
				res = append(res, assetMarket{Asset: a, Markets: grouped[a]})
			}
			return res
		}
	}

	// 2.3 原兜底逻辑：关联整篇市场
	markets := extractGlobalMarkets(combined)
	res := make([]assetMarket, 0, len(assets))
	for _, a := range assets {
		res = append(res, assetMarket{Asset: a, Markets: markets})
	}
	return res
}

// extractHTMLTableAssetMarkets 解析 Upbit 官方正文中的 HTML 表格，优先仅解析表头含「마켓 / Market」的市场表，
// 自动跳过同页的「前日参考价表(전일 종가)」与「合约地址表(컨트랙트 주소)」，按行精准提取第 1 列币种与第 2 列市场。
func extractHTMLTableAssetMarkets(body string) []assetMarket {
	scanTarget := body
	if tables := reHTMLTable.FindAllStringSubmatch(body, -1); len(tables) > 0 {
		var marketTables []string
		for _, tb := range tables {
			rows := reHTMLTableRow.FindAllStringSubmatch(tb[1], 1)
			if len(rows) > 0 {
				hdr := strings.ToLower(reHTMLTagStrip.ReplaceAllString(rows[0][1], " "))
				if strings.Contains(hdr, "마켓") || strings.Contains(hdr, "market") {
					marketTables = append(marketTables, tb[1])
				}
			}
		}
		if len(marketTables) > 0 {
			scanTarget = strings.Join(marketTables, "\n")
		}
	}

	seen := make(map[string]map[string]bool)
	order := make([]string, 0)
	for _, rowMatch := range reHTMLTableRow.FindAllStringSubmatch(scanTarget, -1) {
		tds := reHTMLTableTD.FindAllStringSubmatch(rowMatch[1], -1)
		if len(tds) < 2 {
			continue
		}
		col0 := strings.TrimSpace(reHTMLTagStrip.ReplaceAllString(tds[0][1], " "))
		col1 := strings.TrimSpace(reHTMLTagStrip.ReplaceAllString(tds[1][1], " "))
		mkts := extractGlobalMarkets(col1)
		if len(mkts) == 0 {
			continue
		}
		// 第 1 列优先取括号内英文 Ticker（如 "낫코인(NOT)" -> "NOT"），其次取独立纯大写 Token
		var assets []string
		for _, m := range reParensTicker.FindAllStringSubmatch(col0, -1) {
			a := strings.ToUpper(strings.TrimSpace(m[1]))
			if a != "" && !stopWords[a] {
				assets = append(assets, a)
			}
		}
		if len(assets) == 0 {
			for _, m := range reUpperToken.FindAllStringSubmatch(col0, -1) {
				a := strings.ToUpper(strings.TrimSpace(m[1]))
				if a != "" && !stopWords[a] {
					assets = append(assets, a)
				}
			}
		}
		for _, a := range assets {
			if _, ok := seen[a]; !ok {
				seen[a] = make(map[string]bool)
				order = append(order, a)
			}
			for _, mk := range mkts {
				seen[a][mk] = true
			}
		}
	}
	if len(order) == 0 {
		return nil
	}
	out := make([]assetMarket, 0, len(order))
	for _, a := range order {
		mkList := make([]string, 0, len(seen[a]))
		for mk := range seen[a] {
			mkList = append(mkList, mk)
		}
		sort.Strings(mkList)
		out = append(out, assetMarket{Asset: a, Markets: mkList})
	}
	return out
}

// extractClauseAssetMarkets 按分句拆解正文，仅从包含明确上币市场语义的子句中提取“币种组 -> 市场组”映射，
// 自动过滤充提时间、禁买规则、1亿韩元(KRW 100 million)提现限额等无关条款。
func extractClauseAssetMarkets(body string, targetAssets []string) map[string][]string {
	targetSet := make(map[string]bool, len(targetAssets))
	for _, a := range targetAssets {
		targetSet[strings.ToUpper(a)] = true
	}

	rawClauses := reClauseSplit.Split(body, -1)
	clauses := make([]string, 0, len(rawClauses))
	for _, c := range rawClauses {
		c = strings.TrimSpace(c)
		if c == "" {
			continue
		}
		// 若中文单句内用中文逗号连接了多个“上线”子句（如 "BNB 上线 KRW、BTC、USDT 市场，BANK、ZEST 于...上线 BTC、USDT 市场"），进一步拆分
		if strings.Count(c, "上线") >= 2 || strings.Count(c, "新增") >= 2 {
			for _, sub := range strings.Split(c, "，") {
				if s := strings.TrimSpace(sub); s != "" {
					clauses = append(clauses, s)
				}
			}
			continue
		}
		clauses = append(clauses, c)
	}

	listingVerbs := []string{"listed on", "will list", "market support", "trading support", "上线", "新增", "마켓", "거래지원"}
	noiseKw := []string{"withdrawal", "withdraw", "deposit", "提现", "充提", "充值", "입출금", "prohibited", "禁止买入"}

	assetMkts := make(map[string]map[string]bool)
	for _, cl := range clauses {
		clLower := strings.ToLower(cl)
		hasNoise := false
		for _, nk := range noiseKw {
			if strings.Contains(clLower, nk) {
				hasNoise = true
				break
			}
		}
		if hasNoise {
			continue
		}
		hasVerb := false
		for _, lv := range listingVerbs {
			if strings.Contains(clLower, lv) {
				hasVerb = true
				break
			}
		}
		if !hasVerb {
			continue
		}
		mkts := extractGlobalMarkets(cl)
		if len(mkts) == 0 {
			continue
		}
		// 提取本子句中出现的目标币种
		clAssets := make([]string, 0)
		seenInClause := make(map[string]bool)
		for _, m := range reUpperToken.FindAllStringSubmatch(cl, -1) {
			tok := strings.ToUpper(m[1])
			if targetSet[tok] && !seenInClause[tok] {
				seenInClause[tok] = true
				clAssets = append(clAssets, tok)
			}
		}
		if len(clAssets) == 0 {
			continue
		}
		for _, a := range clAssets {
			if _, ok := assetMkts[a]; !ok {
				assetMkts[a] = make(map[string]bool)
			}
			for _, mk := range mkts {
				assetMkts[a][mk] = true
			}
		}
	}

	if len(assetMkts) == 0 {
		return nil
	}
	out := make(map[string][]string, len(assetMkts))
	for a, mset := range assetMkts {
		list := make([]string, 0, len(mset))
		for mk := range mset {
			list = append(list, mk)
		}
		sort.Strings(list)
		out[a] = list
	}
	return out
}

func hasLetter(s string) bool {
	for i := 0; i < len(s); i++ {
		if s[i] >= 'A' && s[i] <= 'Z' {
			return true
		}
	}
	return false
}

func hasCJK(s string) bool {
	for _, r := range s {
		if r >= 0x4E00 && r <= 0x9FFF {
			return true
		}
	}
	return false
}

func extractAssets(title, body string, hints []string, evType domain.EventType, targetType string) []string {
	seen := make(map[string]bool)
	var out []string
	add := func(sym string) {
		sym = strings.ToUpper(strings.TrimSpace(sym))
		if sym == "" || stopWords[sym] || len(sym) < 2 || len(sym) > 15 || !hasLetter(sym) {
			return
		}
		for i := 0; i < len(sym); i++ {
			c := sym[i]
			if !((c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9')) {
				return
			}
		}
		if !seen[sym] {
			seen[sym] = true
			out = append(out, sym)
		}
	}

	// 括号内的 Ticker，如 "Binance Will List XYZ (XYZ)" 或 "신규 거래지원 안내 (XYZ)"
	for _, m := range reParensTicker.FindAllStringSubmatch(title, -1) {
		add(m[1])
	}
	// 交易对如 ABC/USDT 或 ABCUSDT
	for _, m := range rePairQuote.FindAllStringSubmatch(title, -1) {
		add(m[1])
	}
	if targetType == "FUTURES_CONTRACT" {
		for _, m := range reFuturesPair.FindAllStringSubmatch(title, -1) {
			add(m[1])
		}
	}
	// 中文标题中经常出现裸大写币种（如 "IOTX KRW、USDT 市场新增数字资产" 或 "BNB、Lorenzo Protocol(BANK)" 或 "新增 MEME、QNT 韩元市场"）
	if hasCJK(title) {
		for _, m := range reUpperToken.FindAllStringSubmatch(title, -1) {
			add(m[1])
		}
	}
	// 仅当括号和明确交易对未提取到币种时，才走无括号英文标题兜底切词（避免扫入后续句子大写词或年份数字）
	if len(out) == 0 {
		var reTitle *regexp.Regexp
		if evType == domain.EventListing {
			reTitle = reWillListEn
		} else if evType == domain.EventDelisting {
			reTitle = reWillDelistEn
		}
		if reTitle != nil {
			if m := reTitle.FindStringSubmatch(title); len(m) > 1 {
				parts := regexp.MustCompile(`[\s,/()\-:]+`).Split(m[1], -1)
				for _, p := range parts {
					if p != "" && p == strings.ToUpper(p) {
						add(p)
					}
				}
			}
		}
	}

	// 若标题未匹配到，补充正文中的永续合约对（如币安批量下架公告正文）、正文括号或 EQN coins_included
	if len(out) == 0 {
		if targetType == "FUTURES_CONTRACT" {
			if evType == domain.EventDelisting {
				extractDelistFuturesAssetsFromBody(body, add)
			} else {
				for _, m := range reFuturesPair.FindAllStringSubmatch(body, 20) {
					add(m[1])
				}
			}
		}
		for _, m := range reParensTicker.FindAllStringSubmatch(body, 5) {
			add(m[1])
		}
		for _, h := range hints {
			add(h)
		}
	}
	return out
}

// extractDelistFuturesAssetsFromBody 按分句切分下架公告正文，仅从含下架/平仓/结算语义且不含“保留/不受影响”的子句提取 XXXUSDT，
// 防止正文提及“SOLUSDT will remain available”等保留币种时误做空。
func extractDelistFuturesAssetsFromBody(body string, add func(string)) {
	delistKw := []string{
		"delist", "close", "settlement", "settle", "remove", "terminate",
		"下架", "平仓", "结算", "停止", "终止",
	}
	keepKw := []string{
		"remain", "continue", "not affected", "unaffected", "still available", "will not be",
		"保留", "不受影响", "继续交易", "照常", "不会下架",
	}
	for _, cl := range reClauseSplit.Split(body, -1) {
		clLower := strings.ToLower(strings.TrimSpace(cl))
		if clLower == "" {
			continue
		}
		hasKeep := false
		for _, kw := range keepKw {
			if strings.Contains(clLower, kw) {
				hasKeep = true
				break
			}
		}
		if hasKeep {
			continue
		}
		hasDelist := false
		for _, kw := range delistKw {
			if strings.Contains(clLower, kw) {
				hasDelist = true
				break
			}
		}
		if !hasDelist {
			continue
		}
		for _, m := range reFuturesPair.FindAllStringSubmatch(cl, 20) {
			add(m[1])
		}
	}
}

func extractGlobalMarkets(text string) []string {
	seen := make(map[string]bool)
	up := strings.ToUpper(text)
	for _, m := range reMarketsWord.FindAllString(up, -1) {
		seen[m] = true
	}
	if strings.Contains(text, "원화") || strings.Contains(text, "韩元") {
		seen["KRW"] = true
	}
	if strings.Contains(text, "테더") || strings.Contains(text, "泰达") {
		seen["USDT"] = true
	}
	out := make([]string, 0, len(seen))
	for k := range seen {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}
