package strategy

import (
	"testing"
	"time"

	"github.com/shopspring/decimal"
	"github.com/wuxiansheng8/BNxinhao/backend/internal/domain"
)

func TestMatcher_Strategy1AndPriority(t *testing.T) {
	s1 := domain.Strategy{
		ID:       "s1",
		Name:     "策略1 Upbit KRW+USDT",
		Enabled:  true,
		Priority: 10,
		Trigger: domain.TriggerRule{
			Venue:              "UPBIT",
			EventType:          "LISTING",
			MarketScopes:       []string{"SPOT"},
			RequiredMarkets:    []string{"KRW", "USDT"},
			AllowExtraMarkets:  true,
			AllowedEventStatus: []string{"CREATED", "FIRST_SEEN"},
			MaxNewsAgeSeconds:  30,
		},
	}
	s3 := domain.Strategy{
		ID:       "s3",
		Name:     "策略3 Upbit 仅KRW",
		Enabled:  true,
		Priority: 20,
		Trigger: domain.TriggerRule{
			Venue:              "UPBIT",
			EventType:          "LISTING",
			MarketScopes:       []string{"SPOT"},
			RequiredMarkets:    []string{"KRW"},
			AllowExtraMarkets:  true,
			AllowedEventStatus: []string{"CREATED", "FIRST_SEEN"},
			MaxNewsAgeSeconds:  30,
		},
	}

	m := NewMatcher([]domain.Strategy{s3, s1}, domain.GlobalRiskSettings{})

	ev1 := domain.NormalizedEvent{
		Venue:          "UPBIT",
		EventType:      domain.EventListing,
		MarketScope:    "SPOT",
		TargetType:     "SPOT_PAIR",
		Asset:          "XYZ",
		QuoteMarkets:   []string{"KRW", "USDT", "BTC"},
		MarketComplete: true,
		EventStatus:    "CREATED",
		PublishedAt:    time.Now().UTC(),
	}
	res := m.Match(ev1)
	if res.Winner == nil || res.Winner.ID != "s1" {
		t.Fatalf("应优先命中 s1，实际: %+v", res)
	}

	// 仅含 KRW 不含 USDT 不得命中 s1
	ev2 := ev1
	ev2.QuoteMarkets = []string{"KRW"}
	res2 := m.Match(ev2)
	if res2.Winner == nil || res2.Winner.ID != "s3" {
		t.Fatalf("仅 KRW 应命中 s3，实际: %+v", res2)
	}

	// 验证追涨拦截
	ok, _ := CheckChaseLimit("LONG", decimal.NewFromFloat(1.15), decimal.NewFromFloat(1.0), decimal.NewFromInt(10))
	if ok {
		t.Fatal("涨幅 15% 超过 10% 阈值应当拦截")
	}
}
