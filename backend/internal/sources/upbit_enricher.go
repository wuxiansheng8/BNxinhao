package sources

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"regexp"
	"strings"
	"time"
)

var reUpbitNoticeID = regexp.MustCompile(`(?i)[?&]id=([a-zA-Z0-9_-]+)`)

// newUpbitProxyClient 为单次按需 Upbit 官方正文拉取构建独立代理客户端（绝不影响币安直连通道）。
func newUpbitProxyClient(proxyURL string, timeout time.Duration) (*http.Client, error) {
	proxyURL = strings.TrimSpace(proxyURL)
	if proxyURL == "" {
		return nil, fmt.Errorf("未配置 Upbit 正文代理地址")
	}
	// 去除用户可能随手复制的 #备注 片段
	if idx := strings.Index(proxyURL, "#"); idx >= 0 {
		proxyURL = strings.TrimSpace(proxyURL[:idx])
	}
	u, err := url.Parse(proxyURL)
	if err != nil || u.Scheme == "" || u.Host == "" {
		return nil, fmt.Errorf("代理地址格式无效，请使用如 http://user:pass@ip:port")
	}
	tr := &http.Transport{
		Proxy:               http.ProxyURL(u),
		MaxIdleConns:        2,
		IdleConnTimeout:     15 * time.Second,
		TLSHandshakeTimeout: timeout,
	}
	return &http.Client{
		Transport: tr,
		Timeout:   timeout,
	}, nil
}

// ExtractUpbitNoticeID 从 EQN 的 source_url (如 https://upbit.com/service_center/notice?id=6908) 提取公告 ID。
func ExtractUpbitNoticeID(rawURL string) string {
	if m := reUpbitNoticeID.FindStringSubmatch(rawURL); len(m) > 1 {
		return strings.TrimSpace(m[1])
	}
	return ""
}

// FetchUpbitNoticeBody 仅在收到“Upbit 标题无市场”的多币上新公告时按需调用 1 次，
// 通过配置的干净代理拉取 Upbit 官方正文 JSON（内含结构化 <table> 市场表格），平时 0 请求防 429。
func FetchUpbitNoticeBody(ctx context.Context, proxyURL, rawURL string) (body string, noticeID string, latencyMs int64, err error) {
	client, err := newUpbitProxyClient(proxyURL, 3*time.Second)
	if err != nil {
		return "", "", 0, err
	}
	defer client.CloseIdleConnections()

	t0 := time.Now()
	noticeID = ExtractUpbitNoticeID(rawURL)
	if noticeID == "" {
		// 若消息源未附带 Upbit 公告 ID（如 eqn_ws 仅给 eqn.news 链接），查 1 次最新交易公告列表取 5 分钟内新公告 ID
		id, lErr := fetchLatestUpbitTradeNoticeID(ctx, client)
		if lErr != nil {
			return "", "", time.Since(t0).Milliseconds(), lErr
		}
		noticeID = id
	}

	detailURL := fmt.Sprintf("https://api-manager.upbit.com/api/v1/announcements/%s", url.PathEscape(noticeID))
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, detailURL, nil)
	if err != nil {
		return "", noticeID, 0, err
	}
	req.Header.Set("Accept", "application/json")
	req.Header.Set("User-Agent", "Mozilla/5.0")

	resp, err := client.Do(req)
	if err != nil {
		return "", noticeID, time.Since(t0).Milliseconds(), err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return "", noticeID, time.Since(t0).Milliseconds(), fmt.Errorf("Upbit 详情接口返回 HTTP %d", resp.StatusCode)
	}
	raw, err := io.ReadAll(io.LimitReader(resp.Body, 2<<20))
	if err != nil {
		return "", noticeID, time.Since(t0).Milliseconds(), err
	}

	var parsed struct {
		Success bool `json:"success"`
		Data    struct {
			Title string `json:"title"`
			Body  string `json:"body"`
		} `json:"data"`
	}
	if err := json.Unmarshal(raw, &parsed); err != nil || !parsed.Success || parsed.Data.Body == "" {
		return "", noticeID, time.Since(t0).Milliseconds(), fmt.Errorf("Upbit 详情响应缺少 body")
	}
	return parsed.Data.Body, noticeID, time.Since(t0).Milliseconds(), nil
}

func fetchLatestUpbitTradeNoticeID(ctx context.Context, client *http.Client) (string, error) {
	listURL := "https://api-manager.upbit.com/api/v1/announcements?os=web&page=1&per_page=3&category=trade"
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, listURL, nil)
	if err != nil {
		return "", err
	}
	req.Header.Set("Accept", "application/json")
	req.Header.Set("User-Agent", "Mozilla/5.0")

	resp, err := client.Do(req)
	if err != nil {
		return "", err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return "", fmt.Errorf("Upbit 列表接口返回 HTTP %d", resp.StatusCode)
	}
	raw, err := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if err != nil {
		return "", err
	}
	var parsed struct {
		Success bool `json:"success"`
		Data    struct {
			Notices []struct {
				ID            int64  `json:"id"`
				FirstListedAt string `json:"first_listed_at"`
			} `json:"notices"`
		} `json:"data"`
	}
	if err := json.Unmarshal(raw, &parsed); err != nil || !parsed.Success || len(parsed.Data.Notices) == 0 {
		return "", fmt.Errorf("Upbit 列表响应为空")
	}
	now := time.Now().UTC()
	for _, n := range parsed.Data.Notices {
		if n.ID <= 0 {
			continue
		}
		if n.FirstListedAt != "" {
			if t, err := time.Parse(time.RFC3339, n.FirstListedAt); err == nil {
				if now.Sub(t.UTC()) > 5*time.Minute {
					continue
				}
			}
		}
		return fmt.Sprintf("%d", n.ID), nil
	}
	return "", fmt.Errorf("最近 5 分钟内无新的 Upbit 交易公告")
}

// TestUpbitProxy 供前端《全局设置》一键测试干净代理是否能 HTTP 200 连通 Upbit 官方公告接口。
func TestUpbitProxy(ctx context.Context, proxyURL string) (latencyMs int64, latestTitle string, err error) {
	client, err := newUpbitProxyClient(proxyURL, 6*time.Second)
	if err != nil {
		return 0, "", err
	}
	defer client.CloseIdleConnections()

	t0 := time.Now()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, "https://api-manager.upbit.com/api/v1/announcements?os=web&page=1&per_page=1&category=trade", nil)
	if err != nil {
		return 0, "", err
	}
	req.Header.Set("Accept", "application/json")
	req.Header.Set("User-Agent", "Mozilla/5.0")

	resp, err := client.Do(req)
	latencyMs = time.Since(t0).Milliseconds()
	if err != nil {
		return latencyMs, "", err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return latencyMs, "", fmt.Errorf("HTTP %d（403=IP被盾拦截，429=IP触发限流）", resp.StatusCode)
	}
	raw, err := io.ReadAll(io.LimitReader(resp.Body, 512<<10))
	if err != nil {
		return latencyMs, "", err
	}
	var parsed struct {
		Success bool `json:"success"`
		Data    struct {
			Notices []struct {
				Title string `json:"title"`
			} `json:"notices"`
		} `json:"data"`
	}
	if err := json.Unmarshal(raw, &parsed); err != nil || !parsed.Success || len(parsed.Data.Notices) == 0 {
		return latencyMs, "", fmt.Errorf("Upbit 返回内容格式异常")
	}
	return latencyMs, parsed.Data.Notices[0].Title, nil
}
