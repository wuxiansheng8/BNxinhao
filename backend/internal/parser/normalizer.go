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
	reParensTicker       = regexp.MustCompile(`\(([A-Z0-9]{2,15})\)`)
	reParensTickerList   = regexp.MustCompile(`\(([A-Z0-9]{2,15}(?:\s*,\s*[A-Z0-9]{2,15})+)\)`)
	reExactBareTicker    = regexp.MustCompile(`^[A-Z0-9]{2,15}$`)
	reLeadingBracketTag  = regexp.MustCompile(`^(?:\[[^\]]+\]\s*)+`)
	reKoMktParens        = regexp.MustCompile(`(?i)\([^)]*(?:\b(?:KRW|BTC|USDT|ETH)\b|(?:원화|한화|테더)\s*마켓)[^)]*\)`)
	reTrailingKoMktLabel = regexp.MustCompile(`(?i)(?:[\s(]+(?:KRW|BTC|USDT|ETH|원화|한화|테더)(?:[\s,/]+(?:KRW|BTC|USDT|ETH|원화|한화|테더))*\s*(?:마켓|market)?\)?\s*)+$`)
	rePairQuote          = regexp.MustCompile(`\b([A-Z0-9]{2,15})/(USDT|BTC|ETH|KRW|TRY|BRL|FDUSD|USDC|BNB|EUR|UAH)\b`)
	reFuturesPair        = regexp.MustCompile(`\b([A-Z0-9]{2,15})(?:USDT|USDC)\b`)
	reMarketsWord        = regexp.MustCompile(`\b(KRW|USDT|BTC|ETH)\b`)
	reMultiLineKo        = regexp.MustCompile(`\b([A-Z0-9]{2,15})(\))?\s*\(([^)]*(?i:\b(?:KRW|USDT|BTC|ETH)\b)[^)]*)\)`)
	reWillListEn         = regexp.MustCompile(`(?i)(?:will\s+list|new\s+cryptocurrency\s+listing|market\s+support\s+for)\s+([A-Z0-9,\s()/-]+)`)
	reWillDelistEn       = regexp.MustCompile(`(?i)(?:will\s+delist|notice\s+of\s+delisting|removal\s+of\s+trading\s+pairs|will\s+remove|termination\s+of\s+trading\s+support\s+for)\s+([A-Z0-9,\s()/-]+)`)
	reUpperToken         = regexp.MustCompile(`\b([A-Z][A-Z0-9]{1,14})\b`)
	reClauseSplit        = regexp.MustCompile(`[;.\r\n]+`)
	reKoWarnCommaStrip   = regexp.MustCompile(`^.*?(?:거래\s*유의|투자\s*유의|유의\s*촉구)[^,]*,\s*`)
	reHTMLTable          = regexp.MustCompile(`(?is)<table\b[^>]*>(.*?)</table>`)
	reHTMLTableRow       = regexp.MustCompile(`(?is)<tr\b[^>]*>(.*?)</tr>`)
	reHTMLTableTD        = regexp.MustCompile(`(?is)<td\b[^>]*>(.*?)</td>`)
	reHTMLTagStrip       = regexp.MustCompile(`<[^>]+>`)
)

var koEventAnchors = []string{
	"신규 거래지원", "신규거래지원",
	"디지털 자산 추가", "디지털자산 추가",
	"마켓 추가", "마켓추가",
	"거래지원 종료", "거래지원종료",
	"상장폐지",
}

// hardStopWords 即使出现在括号内也绝不是代币 Ticker 的词（计价币、时区、交易所名、链标准等）
var hardStopWords = map[string]bool{
	"KRW": true, "USDT": true, "BTC": true, "ETH": true, "USD": true, "UAH": true,
	"UTC": true, "KST": true, "AM": true, "PM": true,
	"SPOT": true, "FUTURES": true, "PERPETUAL": true, "CONTRACT": true, "CONTRACTS": true,
	"UPBIT": true, "BINANCE": true, "BITHUMB": true, "MARKET": true, "MARKETS": true,
	"TRADING": true, "PAIR": true, "PAIRS": true, "ALPHA": true, "MARGIN": true,
	"LOAN": true, "LOANS": true, "EARN": true, "SEED": true, "TAG": true,
	"NOTICE": true, "SUPPORT": true, "ERC20": true, "TRC20": true, "BEP20": true,
}

// stopWords 仅用于无括号英文标题切词兜底，防止把英文介词/动词当成币种；
// 括号内显式标注的真实币种（如 오로치네트워크(ON)）不受此表误滤。
var stopWords = map[string]bool{
	"NEW": true, "THE": true, "AND": true, "FOR": true, "WITH": true,
	"WILL": true, "LIST": true, "DELIST": true, "ADD": true, "ADDS": true,
	"AT": true, "ON": true, "IN": true, "TO": true, "BY": true, "OF": true, "FROM": true,
	"APPLIED": true, "MULTIPLE": true, "SELECTED": true, "TOKEN": true, "TOKENS": true,
}

func isStopWord(sym string, fromParens bool) bool {
	if hardStopWords[sym] {
		return true
	}
	if fromParens {
		return false
	}
	return stopWords[sym]
}

// Normalize 将币安官方 WS、Upbit 官方 REST、Bithumb 官方 REST 的 RawMessage 解析并按单币种拆分为标准事件切片。
func Normalize(raw domain.RawMessage) []domain.NormalizedEvent {
	parsedAt := time.Now()
	text := strings.TrimSpace(raw.Title + "\n" + raw.Body)
	lower := strings.ToLower(text)
	titleLower := strings.ToLower(raw.Title)

	venue := detectVenue(raw.VenueHint, lower)
	if venue == "" {
		return nil
	}

	evType, scope, targetType := classifyEvent(venue, raw.Title, titleLower, lower)
	if evType == domain.EventOther || evType == domain.EventMaintenance || evType == domain.EventWarning {
		return []domain.NormalizedEvent{
			buildEvent(raw, venue, evType, scope, targetType, "", nil, false, parsedAt),
		}
	}

	// 按币种独立拆分并绑定各自计价市场（优先 Upbit 官方 HTML 表格，其次显式映射与标题市场）
	coinMarkets := extractPerAssetMarkets(raw.Title, raw.Body, evType, targetType)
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

func classifyEvent(venue, title, titleLower, fullLower string) (domain.EventType, string, string) {
	// 0. 优先排除上币纪念空投、交易大赛、营销活动、Binance Alpha、股票期权及传统金融/股票类产品（TradFi / bStocks）
	promoKw := []string{
		"이벤트", "에어드랍", "기념", "airdrop", "competition", "campaign",
		"giveaway", "learn & earn", "learn and earn", "tournament", "promotion",
		"tradfi", "bstocks", "tokenized securities", "stock options", "stock trading",
		"binance alpha",
	}
	for _, kw := range promoKw {
		if strings.Contains(titleLower, kw) {
			return domain.EventOther, "ASSET_WIDE", "ASSET_WIDE"
		}
	}
	if strings.Contains(fullLower, "categories:") && strings.Contains(fullLower, "이벤트") && !strings.Contains(fullLower, "마켓추가") && !strings.Contains(fullLower, "마켓 추가") {
		return domain.EventOther, "ASSET_WIDE", "ASSET_WIDE"
	}

	// 0.5 币安仅杠杆/借币下架（含 Margin Will Delist / Margin And Loans Will Delist / Delisting Postponed / Token Delist），排除
	if venue == "BINANCE" && (strings.Contains(titleLower, "margin") || strings.Contains(titleLower, "loan")) && strings.Contains(titleLower, "delist") {
		return domain.EventMaintenance, "ASSET_WIDE", "ASSET_WIDE"
	}

	// 1. 观察/风险警示标签（Upbit/Bithumb 거래유의 / 거래 유의 / 유의 촉구、币安 Monitoring Tag）
	// 若同标题同时包含下架语义（如 Bithumb 合并公告「사이버(CYBER) 거래유의종목 지정 해제 및 이니시아(INIT) 거래지원 종료」），
	// 不得归为 WARNING，放行至下方 DELISTING 判定并仅提取下架子句中的币种。
	hasExplicitDelist := strings.Contains(titleLower, "delist") ||
		(strings.Contains(titleLower, "거래지원") && strings.Contains(titleLower, "종료")) ||
		strings.Contains(titleLower, "상장폐지")
	if !hasExplicitDelist && (strings.Contains(titleLower, "monitoring tag") ||
		strings.Contains(titleLower, "투자유의") ||
		strings.Contains(titleLower, "거래유의") ||
		strings.Contains(titleLower, "거래 유의") ||
		strings.Contains(titleLower, "유의 촉구")) {
		return domain.EventWarning, "ASSET_WIDE", "ASSET_WIDE"
	}

	// 币安非首次上新（如 Binance Adds ABC/TRY）明确忽略
	if venue == "BINANCE" && (strings.Contains(titleLower, "adds ") || strings.Contains(titleLower, "new trading pair")) &&
		!strings.Contains(titleLower, "will list") && !strings.Contains(titleLower, "will launch") {
		return domain.EventOther, "SPOT", "SPOT_PAIR"
	}

	// 排除维护、充提暂停、理财、杠杆参数调整等干扰公告
	// 注意：豁免明确的上新/下架表达（含韩所「마켓 추가 / 디지털 자산 추가」防止币种名带「네트워크」被误杀，
	// 以及币安合约「USDⓈ-Margined / will launch」防止被子串「margin」误杀）
	isExplicitListingOrDelisting := strings.Contains(titleLower, "will list") ||
		strings.Contains(titleLower, "will delist") ||
		(strings.Contains(titleLower, "will launch") && (strings.Contains(titleLower, "perpetual") || strings.Contains(titleLower, "futures") || strings.Contains(titleLower, "contract"))) ||
		(strings.Contains(titleLower, "신규") && strings.Contains(titleLower, "거래지원")) ||
		(strings.Contains(titleLower, "거래지원") && strings.Contains(titleLower, "종료")) ||
		strings.Contains(titleLower, "마켓 추가") ||
		strings.Contains(titleLower, "마켓추가") ||
		strings.Contains(titleLower, "디지털 자산 추가")

	maintenanceKw := []string{
		"maintenance", "suspend", "suspension", "deposit", "withdrawal",
		"입출금", "점검", "네트워크", "업그레이드", "margin", "earn", "simple earn",
		"loan", "vip loan", "leverage", "funding rate", "adds ", "will add",
		"유의종목", "warning",
	}
	if !isExplicitListingOrDelisting {
		for _, kw := range maintenanceKw {
			if strings.Contains(titleLower, kw) {
				if kw == "margin" && (strings.Contains(titleLower, "usdⓢ-margined") || strings.Contains(titleLower, "usds-margined") || strings.Contains(titleLower, "coin-margined")) {
					continue
				}
				return domain.EventMaintenance, "ASSET_WIDE", "ASSET_WIDE"
			}
		}
	}

	// 2. 下架判定（先区分仅删个别交易对 / Alpha 移除 vs 真正的币种/合约下架）
	if strings.Contains(titleLower, "remove trading pair") ||
		strings.Contains(titleLower, "removal of spot trading pair") ||
		strings.Contains(titleLower, "removal of margin trading pair") ||
		strings.Contains(titleLower, "will remove") {
		if !strings.Contains(titleLower, "delist") && !strings.Contains(titleLower, "perpetual") {
			return domain.EventDelistPair, "SPOT", "SPOT_PAIR"
		}
	}
	if strings.Contains(titleLower, "delist") ||
		(strings.Contains(titleLower, "거래지원") && strings.Contains(titleLower, "종료")) ||
		strings.Contains(titleLower, "상장폐지") ||
		strings.Contains(titleLower, "termination of trading support") ||
		strings.Contains(titleLower, "trading support to end") ||
		strings.Contains(fullLower, "will delist") {
		if strings.Contains(titleLower, "futures") || strings.Contains(titleLower, "perpetual") || strings.Contains(titleLower, "usdt-m") || strings.Contains(titleLower, "usdⓢ-m") {
			return domain.EventDelisting, "FUTURES", "FUTURES_CONTRACT"
		}
		if strings.Contains(titleLower, "spot") || rePairQuote.MatchString(title) {
			return domain.EventDelisting, "SPOT", "SPOT_PAIR"
		}
		return domain.EventDelisting, "ASSET_WIDE", "ASSET_WIDE"
	}

	// 3. 上新判定（英/韩双语官方格式；will launch 仅限明确合约上新，防止匹配股票期权/活动）
	isFuturesLaunch := strings.Contains(titleLower, "will launch") &&
		(strings.Contains(titleLower, "futures") || strings.Contains(titleLower, "perpetual") || strings.Contains(titleLower, "contract"))
	if !strings.Contains(titleLower, "resume listing") && (strings.Contains(titleLower, "will list") ||
		strings.Contains(titleLower, "new cryptocurrency listing") ||
		(strings.Contains(titleLower, "신규") && strings.Contains(titleLower, "거래지원")) ||
		strings.Contains(titleLower, "마켓 추가") ||
		strings.Contains(titleLower, "마켓추가") ||
		strings.Contains(titleLower, "디지털 자산 추가") ||
		strings.Contains(titleLower, "market support") ||
		isFuturesLaunch) {
		if strings.Contains(titleLower, "futures") || strings.Contains(titleLower, "perpetual") {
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

func extractPerAssetMarkets(title, body string, evType domain.EventType, targetType string) []assetMarket {
	combined := title + "\n" + body

	// 0. 最高优先级：Upbit 官方公告正文结构化 HTML <table> 表格（如 <tr><td>낫코인(NOT)</td><td>KRW, USDT</td>...</tr>）
	if evType == domain.EventListing && strings.Contains(strings.ToLower(body), "<td") {
		if tbl := extractHTMLTableAssetMarkets(body); len(tbl) > 0 {
			return tbl
		}
	}

	assets := extractAssets(title, body, evType, targetType)
	titleMarkets := extractGlobalMarkets(title)

	// 1. 尝试匹配多币种显式逐币对应市场格式，例如 "XYZ (KRW, USDT), ABC (KRW)"。
	// 防护约束：
	//   a) 必须匹配到 >= 2 个独立币种各自携带市场括号（防止 "AAA, BBB (BTC, USDT 마켓)" 仅匹配末尾 BBB 而漏掉 AAA）；
	//   b) 不得漏掉 extractAssets 已识别出的任何币种；
	//   c) 若标题本身已写明市场，仅在标题内判定逐币映射，防止正文噪声覆盖标题市场。
	multiScanText := combined
	if len(titleMarkets) > 0 {
		multiScanText = title
	}
	if matches := reMultiLineKo.FindAllStringSubmatch(multiScanText, -1); len(matches) >= 2 {
		seen := make(map[string]map[string]bool)
		order := make([]string, 0)
		for _, m := range matches {
			asset := strings.ToUpper(strings.TrimSpace(m[1]))
			fromParens := m[2] == ")"
			if isStopWord(asset, fromParens) || !hasLetter(asset) {
				continue
			}
			mkts := extractGlobalMarkets(m[3])
			if len(mkts) == 0 {
				continue
			}
			if _, ok := seen[asset]; !ok {
				seen[asset] = make(map[string]bool)
				order = append(order, asset)
			}
			for _, mk := range mkts {
				seen[asset][mk] = true
			}
		}
		allCovered := true
		for _, a := range assets {
			if _, ok := seen[a]; !ok {
				allCovered = false
				break
			}
		}
		if len(order) >= 2 && allCovered {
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
	if len(assets) == 0 {
		return nil
	}

	// 2.1 标题优先原则：若标题已明确写明计价市场，直接只采信标题市场，避免正文噪声污染
	if len(titleMarkets) > 0 {
		res := make([]assetMarket, 0, len(assets))
		for _, a := range assets {
			res = append(res, assetMarket{Asset: a, Markets: titleMarkets})
		}
		return res
	}

	// 2.2 兜底逻辑：关联整篇市场
	markets := extractGlobalMarkets(combined)
	res := make([]assetMarket, 0, len(assets))
	for _, a := range assets {
		res = append(res, assetMarket{Asset: a, Markets: markets})
	}
	return res
}

// extractHTMLTableAssetMarkets 解析 Upbit 官方正文中的 HTML 表格，仅解析表头含「마켓 / Market」的支持市场表，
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
		// 第 1 列优先取括号内英文 Ticker（如 "낫코인(NOT)"、"오로치네트워크(ON)"），其次取独立纯大写 Token
		var assets []string
		for _, m := range reParensTicker.FindAllStringSubmatch(col0, -1) {
			a := strings.ToUpper(strings.TrimSpace(m[1]))
			if a != "" && !isStopWord(a, true) {
				assets = append(assets, a)
			}
		}
		if len(assets) == 0 {
			for _, m := range reUpperToken.FindAllStringSubmatch(col0, -1) {
				a := strings.ToUpper(strings.TrimSpace(m[1]))
				if a != "" && !isStopWord(a, false) {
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

func hasLetter(s string) bool {
	for i := 0; i < len(s); i++ {
		if s[i] >= 'A' && s[i] <= 'Z' {
			return true
		}
	}
	return false
}

func extractAssets(title, body string, evType domain.EventType, targetType string) []string {
	seen := make(map[string]bool)
	var out []string
	add := func(sym string, fromParens bool) {
		sym = strings.ToUpper(strings.TrimSpace(sym))
		if sym == "" || isStopWord(sym, fromParens) || len(sym) < 2 || len(sym) > 15 || !hasLetter(sym) {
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

	// 专治韩所合并公告（如 Bithumb「사이버(CYBER) 거래유의종목 지정 해제 및 이니시아(INIT) 거래지원 종료」或逗号拼接变体）：
	// 当下架标题同时混有「交易留意解除/延长」子句时，仅从含下架语义的子句提取币种，防止误做空被解除留意的利好币种。
	extractTitle := title
	if evType == domain.EventDelisting &&
		(strings.Contains(title, "거래유의") || strings.Contains(title, "거래 유의") || strings.Contains(title, "투자유의") || strings.Contains(title, "유의 촉구")) {
		if strings.Contains(title, "및") {
			var delistParts []string
			for _, seg := range strings.Split(title, "및") {
				if (strings.Contains(seg, "거래지원") && strings.Contains(seg, "종료")) || strings.Contains(seg, "상장폐지") {
					delistParts = append(delistParts, seg)
				}
			}
			if len(delistParts) > 0 {
				extractTitle = strings.Join(delistParts, " ")
			}
		}
		extractTitle = reKoWarnCommaStrip.ReplaceAllString(extractTitle, "")
	}

	// 韩文标题主语区逐段提取：按原始顺序同时兼容「한글명(TICKER)」与裸大写「AAA, BBB (BTC, USDT 마켓)」，
	// 若某段已含括号 Ticker（如 "STEPN(GMT)"、"IO.NET(IO)"）则只取括号内 Ticker，绝不误提项目名。
	extractKoSubjectAssets(extractTitle, add)

	// 括号内的单个或多个逗号分隔 Ticker，如 "Binance Will List XYZ (XYZ)"、"낫코인(NOT)"、"신규 거래지원 안내 (AAA, BBB)"
	for _, m := range reParensTicker.FindAllStringSubmatch(extractTitle, -1) {
		add(m[1], true)
	}
	for _, m := range reParensTickerList.FindAllStringSubmatch(extractTitle, -1) {
		for _, part := range strings.Split(m[1], ",") {
			add(part, false)
		}
	}
	// 交易对如 ABC/USDT 或 ABCUSDT
	for _, m := range rePairQuote.FindAllStringSubmatch(extractTitle, -1) {
		add(m[1], false)
	}
	if targetType == "FUTURES_CONTRACT" {
		for _, m := range reFuturesPair.FindAllStringSubmatch(extractTitle, -1) {
			add(m[1], false)
		}
	}
	// 仅当括号和明确交易对未提取到币种时，才走无括号英文标题兜底切词（如 "Binance Will Delist GLMR, GNS, HEI, MOVR on 2026-12-22"）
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
						add(p, false)
					}
				}
			}
		}
	}

	// 若标题未匹配到，补充正文中的永续合约对（如币安批量合约下架公告正文）或正文括号
	if len(out) == 0 {
		if targetType == "FUTURES_CONTRACT" {
			if evType == domain.EventDelisting {
				extractDelistFuturesAssetsFromBody(body, func(s string) { add(s, false) })
			} else {
				for _, m := range reFuturesPair.FindAllStringSubmatch(body, 20) {
					add(m[1], false)
				}
			}
		}
		for _, m := range reParensTicker.FindAllStringSubmatch(body, 5) {
			add(m[1], true)
		}
	}
	return out
}

func extractKoSubjectAssets(extractTitle string, add func(sym string, fromParens bool)) {
	cutIdx := -1
	for _, anchor := range koEventAnchors {
		if idx := strings.Index(extractTitle, anchor); idx > 0 && (cutIdx == -1 || idx < cutIdx) {
			cutIdx = idx
		}
	}
	if cutIdx <= 0 {
		return
	}
	prefix := strings.TrimSpace(extractTitle[:cutIdx])
	prefix = strings.TrimSpace(reLeadingBracketTag.ReplaceAllString(prefix, ""))
	prefix = strings.TrimSpace(reKoMktParens.ReplaceAllString(prefix, ""))
	prefix = strings.TrimSpace(reTrailingKoMktLabel.ReplaceAllString(prefix, ""))
	if prefix == "" {
		return
	}
	for _, seg := range strings.Split(prefix, ",") {
		seg = strings.TrimSpace(reTrailingKoMktLabel.ReplaceAllString(strings.TrimSpace(seg), ""))
		if seg == "" {
			continue
		}
		if pMatches := reParensTicker.FindAllStringSubmatch(seg, -1); len(pMatches) > 0 {
			for _, pm := range pMatches {
				add(pm[1], true)
			}
			continue
		}
		if reExactBareTicker.MatchString(seg) {
			add(seg, false)
		}
	}
}

// extractDelistFuturesAssetsFromBody 按分句切分币安批量合约下架正文，仅从含下架/平仓/结算语义且不含“保留/不受影响”的子句提取 XXXUSDT，
// 防止正文提及“SOLUSDT will remain available”等保留币种时误做空。
func extractDelistFuturesAssetsFromBody(body string, add func(string)) {
	delistKw := []string{"delist", "close", "settlement", "settle", "remove", "terminate"}
	keepKw := []string{"remain", "continue", "not affected", "unaffected", "still available", "will not be"}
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
	if strings.Contains(text, "원화") {
		seen["KRW"] = true
	}
	if strings.Contains(text, "테더") {
		seen["USDT"] = true
	}
	out := make([]string, 0, len(seen))
	for k := range seen {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}
