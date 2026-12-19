package sources

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// ParseProxyLines 将多行代理文本解析为去重后的有效代理地址列表（支持 http/https/socks5，自动去除 # 备注与空行）。
func ParseProxyLines(raw string) []string {
	lines := strings.Split(strings.ReplaceAll(raw, "\r\n", "\n"), "\n")
	seen := make(map[string]struct{}, len(lines))
	out := make([]string, 0, len(lines))
	for _, line := range lines {
		line = strings.TrimSpace(line)
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		if idx := strings.Index(line, "#"); idx >= 0 {
			line = strings.TrimSpace(line[:idx])
		}
		if line == "" {
			continue
		}
		if _, dup := seen[line]; dup {
			continue
		}
		seen[line] = struct{}{}
		out = append(out, line)
	}
	return out
}

// MaskProxyURL 脱敏隐藏代理认证账号密码，仅保留协议与主机端口（如 http://***@103.19.50.180:58822）。
func MaskProxyURL(raw string) string {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return ""
	}
	u, err := url.Parse(raw)
	if err != nil || u.Host == "" {
		return "***"
	}
	if u.User != nil {
		return fmt.Sprintf("%s://***@%s", u.Scheme, u.Host)
	}
	return fmt.Sprintf("%s://%s", u.Scheme, u.Host)
}

func newProxyHTTPClient(proxyURL string, timeout time.Duration) (*http.Client, string, error) {
	proxyURL = strings.TrimSpace(proxyURL)
	if proxyURL == "" {
		return nil, "", fmt.Errorf("代理地址为空")
	}
	if idx := strings.Index(proxyURL, "#"); idx >= 0 {
		proxyURL = strings.TrimSpace(proxyURL[:idx])
	}
	u, err := url.Parse(proxyURL)
	if err != nil || u.Scheme == "" || u.Host == "" {
		return nil, "", fmt.Errorf("代理地址格式无效，请使用 http:// 或 socks5://")
	}
	scheme := strings.ToLower(u.Scheme)
	if scheme != "http" && scheme != "https" && scheme != "socks5" && scheme != "socks5h" {
		return nil, "", fmt.Errorf("不支持的代理协议 %q，仅支持 http/https/socks5", u.Scheme)
	}
	tr := &http.Transport{
		Proxy:               http.ProxyURL(u),
		MaxIdleConns:        8,
		MaxIdleConnsPerHost: 4,
		IdleConnTimeout:     60 * time.Second,
		TLSHandshakeTimeout: timeout,
	}
	return &http.Client{
		Transport: tr,
		Timeout:   timeout,
	}, u.Host, nil
}

// ProxyNode 表示韩所代理池中的单个出口节点，独立维护冷却与 200/429 统计。
type ProxyNode struct {
	Index  int    // 1-based 序号，方便日志核对
	RawURL string
	Masked string
	Host   string
	Client *http.Client

	mu                   sync.Mutex
	lastUpbitUsed        time.Time
	upbitCooldownUntil   time.Time
	lastBithumbUsed      time.Time
	bithumbCooldownUntil time.Time

	upbitOK    atomic.Int64
	upbit429   atomic.Int64
	upbit403   atomic.Int64
	upbitErr   atomic.Int64
	bithumbOK  atomic.Int64
	bithumb429 atomic.Int64
	bithumbErr atomic.Int64
}

// KRProxyPool 供 Upbit 官方 REST 与 Bithumb 官方 REST 共享的多 IP 错峰轮询代理池。
type KRProxyPool struct {
	mu         sync.Mutex
	nodes      []*ProxyNode
	bithumbIdx atomic.Uint64
}

func NewKRProxyPool(rawList []string, timeout time.Duration) *KRProxyPool {
	if timeout <= 0 {
		timeout = 4 * time.Second
	}
	nodes := make([]*ProxyNode, 0, len(rawList))
	for _, raw := range rawList {
		cli, host, err := newProxyHTTPClient(raw, timeout)
		if err != nil {
			continue
		}
		nodes = append(nodes, &ProxyNode{
			Index:  len(nodes) + 1,
			RawURL: raw,
			Masked: MaskProxyURL(raw),
			Host:   host,
			Client: cli,
		})
	}
	return &KRProxyPool{nodes: nodes}
}

func (p *KRProxyPool) Len() int {
	if p == nil {
		return 0
	}
	return len(p.nodes)
}

func (p *KRProxyPool) Close() {
	if p == nil {
		return
	}
	for _, n := range p.nodes {
		if n.Client != nil {
			n.Client.CloseIdleConnections()
		}
	}
}

// PickForUpbit 挑选距离上次请求 Upbit 最久且未处于冷却期的节点（实现严格单 IP 最小间隔 + 详情换 IP 接力）。
// 使用池级互斥锁保证并发轮询与详情接力绝不撞车选中同一节点。
func (p *KRProxyPool) PickForUpbit(excludeIdx int, minInterval time.Duration) (*ProxyNode, time.Duration) {
	if p == nil || len(p.nodes) == 0 {
		return nil, 0
	}
	p.mu.Lock()
	defer p.mu.Unlock()

	now := time.Now()
	var best *ProxyNode
	var bestLast time.Time
	var earliestReady time.Time

	for _, n := range p.nodes {
		if excludeIdx > 0 && len(p.nodes) > 1 && n.Index == excludeIdx {
			continue
		}
		n.mu.Lock()
		cd := n.upbitCooldownUntil
		last := n.lastUpbitUsed
		n.mu.Unlock()

		if now.Before(cd) {
			if earliestReady.IsZero() || cd.Before(earliestReady) {
				earliestReady = cd
			}
			continue
		}
		if best == nil || last.Before(bestLast) {
			best = n
			bestLast = last
		}
	}

	if best == nil {
		if !earliestReady.IsZero() && earliestReady.After(now) {
			return nil, earliestReady.Sub(now)
		}
		return nil, time.Second
	}

	best.mu.Lock()
	defer best.mu.Unlock()
	if minInterval > 0 && !best.lastUpbitUsed.IsZero() {
		nextAllowed := best.lastUpbitUsed.Add(minInterval)
		if now.Before(nextAllowed) {
			return nil, nextAllowed.Sub(now)
		}
	}
	best.lastUpbitUsed = now
	return best, 0
}

// RecordUpbitResult 记录单次 Upbit 请求结果，并在网络失效(60s)/429(8s)/403(60s)时自动冷却该节点。
func (p *KRProxyPool) RecordUpbitResult(n *ProxyNode, statusCode int, err error) (count429 int64, count403 int64, countErr int64) {
	if n == nil {
		return 0, 0, 0
	}
	now := time.Now()
	switch {
	case err != nil:
		c := n.upbitErr.Add(1)
		n.mu.Lock()
		n.upbitCooldownUntil = now.Add(60 * time.Second)
		n.mu.Unlock()
		return n.upbit429.Load(), n.upbit403.Load(), c
	case statusCode == http.StatusOK:
		n.upbitOK.Add(1)
	case statusCode == http.StatusTooManyRequests:
		c := n.upbit429.Add(1)
		n.mu.Lock()
		n.upbitCooldownUntil = now.Add(8 * time.Second)
		n.mu.Unlock()
		return c, n.upbit403.Load(), n.upbitErr.Load()
	case statusCode == http.StatusForbidden:
		c := n.upbit403.Add(1)
		n.mu.Lock()
		n.upbitCooldownUntil = now.Add(60 * time.Second)
		n.mu.Unlock()
		return n.upbit429.Load(), c, n.upbitErr.Load()
	default:
		c := n.upbitErr.Add(1)
		return n.upbit429.Load(), n.upbit403.Load(), c
	}
	return n.upbit429.Load(), n.upbit403.Load(), n.upbitErr.Load()
}

// PickForBithumb 轮询挑选一个未冷却的节点访问 Bithumb。
func (p *KRProxyPool) PickForBithumb() *ProxyNode {
	if p == nil || len(p.nodes) == 0 {
		return nil
	}
	total := len(p.nodes)
	start := int(p.bithumbIdx.Add(1)-1) % total
	now := time.Now()
	for i := 0; i < total; i++ {
		n := p.nodes[(start+i)%total]
		n.mu.Lock()
		cd := n.bithumbCooldownUntil
		if !now.Before(cd) {
			n.lastBithumbUsed = now
			n.mu.Unlock()
			return n
		}
		n.mu.Unlock()
	}
	return p.nodes[start]
}

// RecordBithumbResult 记录单次 Bithumb 请求结果并在网络失效(60s)/429(5s)时自动冷却该节点。
func (p *KRProxyPool) RecordBithumbResult(n *ProxyNode, statusCode int, err error) (count429 int64, countErr int64) {
	if n == nil {
		return 0, 0
	}
	if err != nil {
		c := n.bithumbErr.Add(1)
		n.mu.Lock()
		n.bithumbCooldownUntil = time.Now().Add(60 * time.Second)
		n.mu.Unlock()
		return n.bithumb429.Load(), c
	}
	if statusCode == http.StatusOK {
		n.bithumbOK.Add(1)
		return n.bithumb429.Load(), n.bithumbErr.Load()
	}
	if statusCode == http.StatusTooManyRequests {
		c := n.bithumb429.Add(1)
		n.mu.Lock()
		n.bithumbCooldownUntil = time.Now().Add(5 * time.Second)
		n.mu.Unlock()
		return c, n.bithumbErr.Load()
	}
	return n.bithumb429.Load(), n.bithumbErr.Load()
}

// ProxyTestResult 供前端《全局设置》一键并发检测代理池（出口 IP + Upbit 200 + Bithumb 200）。
type ProxyTestResult struct {
	Index            int    `json:"index"`
	Masked           string `json:"masked"`
	Host             string `json:"host"`
	ExitIP           string `json:"exit_ip"`
	ExitIPErr        string `json:"exit_ip_err,omitempty"`
	UpbitOK          bool   `json:"upbit_ok"`
	UpbitStatus      int    `json:"upbit_status"`
	UpbitLatencyMs   int64  `json:"upbit_latency_ms"`
	UpbitMsg         string `json:"upbit_msg"`
	BithumbOK        bool   `json:"bithumb_ok"`
	BithumbStatus    int    `json:"bithumb_status"`
	BithumbLatencyMs int64  `json:"bithumb_latency_ms"`
	BithumbMsg       string `json:"bithumb_msg"`
}

// TestKRProxyPool 并发对每个代理仅发 1 次探测（出口 IP + Upbit + Bithumb），绝不触发 429。
func TestKRProxyPool(ctx context.Context, rawList []string) []ProxyTestResult {
	results := make([]ProxyTestResult, len(rawList))
	var wg sync.WaitGroup
	sem := make(chan struct{}, 16)

	for i, raw := range rawList {
		idx := i
		proxyURL := raw
		wg.Add(1)
		go func() {
			defer wg.Done()
			sem <- struct{}{}
			defer func() { <-sem }()
			results[idx] = testSingleProxy(ctx, idx+1, proxyURL)
		}()
	}
	wg.Wait()
	return results
}

func testSingleProxy(ctx context.Context, idx int, proxyURL string) ProxyTestResult {
	res := ProxyTestResult{
		Index:  idx,
		Masked: MaskProxyURL(proxyURL),
	}
	client, host, err := newProxyHTTPClient(proxyURL, 7*time.Second)
	if err != nil {
		res.UpbitMsg = err.Error()
		res.BithumbMsg = err.Error()
		res.ExitIPErr = err.Error()
		return res
	}
	defer client.CloseIdleConnections()
	res.Host = host

	var wg sync.WaitGroup
	wg.Add(3)

	// 1. 检测出口 IP
	go func() {
		defer wg.Done()
		ip, ipErr := probeExitIP(ctx, client)
		if ipErr != nil {
			res.ExitIPErr = ipErr.Error()
		} else {
			res.ExitIP = ip
		}
	}()

	// 2. 检测 Upbit 官方公告接口（单次请求）
	go func() {
		defer wg.Done()
		t0 := time.Now()
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, "https://api-manager.upbit.com/api/v1/announcements?os=web&page=1&per_page=1&category=trade", nil)
		if err != nil {
			res.UpbitMsg = err.Error()
			return
		}
		req.Header.Set("Accept", "application/json")
		req.Header.Set("User-Agent", "Mozilla/5.0")
		resp, err := client.Do(req)
		res.UpbitLatencyMs = time.Since(t0).Milliseconds()
		if err != nil {
			res.UpbitMsg = err.Error()
			return
		}
		defer resp.Body.Close()
		res.UpbitStatus = resp.StatusCode
		raw, _ := io.ReadAll(io.LimitReader(resp.Body, 256<<10))
		if resp.StatusCode != http.StatusOK {
			switch resp.StatusCode {
			case http.StatusForbidden:
				res.UpbitMsg = "HTTP 403 (IP被盾拦截)"
			case http.StatusTooManyRequests:
				res.UpbitMsg = "HTTP 429 (触发限流)"
			default:
				res.UpbitMsg = fmt.Sprintf("HTTP %d", resp.StatusCode)
			}
			return
		}
		var parsed struct {
			Success bool `json:"success"`
		}
		if err := json.Unmarshal(raw, &parsed); err != nil || !parsed.Success {
			res.UpbitMsg = "返回格式异常"
			return
		}
		res.UpbitOK = true
		res.UpbitMsg = "200 OK"
	}()

	// 3. 检测 Bithumb 官方公告接口（单次请求）
	go func() {
		defer wg.Done()
		t0 := time.Now()
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, "https://api.bithumb.com/v1/notices?count=1", nil)
		if err != nil {
			res.BithumbMsg = err.Error()
			return
		}
		req.Header.Set("Accept", "application/json")
		req.Header.Set("User-Agent", "Mozilla/5.0")
		resp, err := client.Do(req)
		res.BithumbLatencyMs = time.Since(t0).Milliseconds()
		if err != nil {
			res.BithumbMsg = err.Error()
			return
		}
		defer resp.Body.Close()
		res.BithumbStatus = resp.StatusCode
		raw, _ := io.ReadAll(io.LimitReader(resp.Body, 256<<10))
		if resp.StatusCode != http.StatusOK {
			if resp.StatusCode == http.StatusTooManyRequests {
				res.BithumbMsg = "HTTP 429 (触发限流)"
			} else {
				res.BithumbMsg = fmt.Sprintf("HTTP %d", resp.StatusCode)
			}
			return
		}
		var items []bithumbNotice
		if err := json.Unmarshal(raw, &items); err != nil {
			res.BithumbMsg = "返回格式异常"
			return
		}
		res.BithumbOK = true
		res.BithumbMsg = "200 OK"
	}()

	wg.Wait()
	return res
}

func probeExitIP(ctx context.Context, client *http.Client) (string, error) {
	endpoints := []string{
		"https://api.ipify.org?format=text",
		"https://ifconfig.me/ip",
	}
	var lastErr error
	for _, ep := range endpoints {
		pCtx, cancel := context.WithTimeout(ctx, 4*time.Second)
		req, err := http.NewRequestWithContext(pCtx, http.MethodGet, ep, nil)
		if err != nil {
			cancel()
			lastErr = err
			continue
		}
		req.Header.Set("User-Agent", "curl/8.0")
		resp, err := client.Do(req)
		if err != nil {
			cancel()
			lastErr = err
			continue
		}
		raw, rErr := io.ReadAll(io.LimitReader(resp.Body, 128))
		resp.Body.Close()
		cancel()
		if rErr != nil || resp.StatusCode != http.StatusOK {
			lastErr = fmt.Errorf("HTTP %d", resp.StatusCode)
			continue
		}
		ip := strings.TrimSpace(string(raw))
		if ip != "" && len(ip) <= 64 && !strings.ContainsAny(ip, "<>\r\n") {
			return ip, nil
		}
	}
	if lastErr != nil {
		return "", lastErr
	}
	return "", fmt.Errorf("出口 IP 探测失败")
}
