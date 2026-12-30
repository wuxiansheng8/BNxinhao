package sources

import (
	"net/http"
	"testing"
	"time"
)

func TestParseAndMaskProxyLines(t *testing.T) {
	raw := `
# 注释行应忽略
http://user1:pass1@1.2.3.4:8080#日本节点1
socks5://u2:p2@5.6.7.8:1080
http://user1:pass1@1.2.3.4:8080 # 重复项应去重
`
	list := ParseProxyLines(raw)
	if len(list) != 2 {
		t.Fatalf("expected 2 unique proxies, got %d: %v", len(list), list)
	}
	if list[0] != "http://user1:pass1@1.2.3.4:8080" || list[1] != "socks5://u2:p2@5.6.7.8:1080" {
		t.Fatalf("unexpected parsed proxies: %v", list)
	}
	if got := MaskProxyURL(list[0]); got != "http://***@1.2.3.4:8080" {
		t.Fatalf("unexpected masked proxy: %s", got)
	}
}

func TestKRProxyPool_UpbitRoundRobinAndRelay(t *testing.T) {
	pool := NewKRProxyPool([]string{
		"http://u:p@10.0.0.1:8080",
		"http://u:p@10.0.0.2:8080",
		"http://u:p@10.0.0.3:8080",
	}, 2*time.Second)
	defer pool.Close()

	if pool.Len() != 3 {
		t.Fatalf("expected 3 nodes, got %d", pool.Len())
	}

	// 依次取出 3 个空闲节点
	n1, w1 := pool.PickForUpbit(0, 6*time.Second)
	if n1 == nil || w1 != 0 || n1.Index != 1 {
		t.Fatalf("expected node #1 ready, got node=%v wait=%v", n1, w1)
	}
	// 模拟节点 #1 刚查到列表新公告，详情接力必须避开节点 #1
	relay, wRelay := pool.PickForUpbit(n1.Index, 0)
	if relay == nil || wRelay != 0 || relay.Index == n1.Index {
		t.Fatalf("relay should exclude node #1, got node=%v wait=%v", relay, wRelay)
	}

	// 节点 #3 尚未使用，应可立刻取出
	n3, w3 := pool.PickForUpbit(0, 6*time.Second)
	if n3 == nil || w3 != 0 || n3.Index != 3 {
		t.Fatalf("expected node #3 ready, got node=%v wait=%v", n3, w3)
	}

	// 此时 3 个节点都刚用过，再次请求必须被最小间隔挡住
	nBlocked, waitDur := pool.PickForUpbit(0, 6*time.Second)
	if nBlocked != nil || waitDur <= 0 {
		t.Fatalf("expected wait when all nodes within minInterval, got node=%v wait=%v", nBlocked, waitDur)
	}

	// 模拟节点 #1 触发 429 冷却，429 计数递增
	c429, _, _ := pool.RecordUpbitResult(n1, http.StatusTooManyRequests, nil)
	if c429 != 1 {
		t.Fatalf("expected 429 count 1, got %d", c429)
	}
}

func TestUpbitNeedsDetailFetch(t *testing.T) {
	cases := []struct {
		title string
		want  bool
	}{
		{"낫코인(NOT), 이온(AEON), 쿠키다오(COOKIE) 신규 거래지원 안내", true},
		{"비앤비(BNB), 로렌조프로토콜(BANK), 제스트프로토콜(ZEST) 신규 거래지원 안내", true},
		{"마그마파이낸스(MAGMA), 프랙스(FRAX) 신규 거래지원 안내 (BTC, USDT 마켓)", false},
		{"오르카(ORCA) 신규 거래지원 안내 (KRW, BTC, USDT 마켓)", false},
		{"임파서블클라우드네트워크(ICNT) KRW 마켓 디지털 자산 추가", false},
		{"에이셔(ATH) KRW 마켓 추가 안내", false},
		{"디지털 자산 입출금 일시 중단 안내", false},
	}
	for _, tc := range cases {
		if got := upbitNeedsDetailFetch(tc.title); got != tc.want {
			t.Errorf("upbitNeedsDetailFetch(%q) = %v, want %v", tc.title, got, tc.want)
		}
	}
}
