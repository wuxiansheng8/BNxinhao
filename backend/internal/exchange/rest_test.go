package exchange

import "testing"

func TestIsAllowedCryptoUSDTPerp(t *testing.T) {
	// 正常加密货币 USDT 永续合约 -> 放行
	if !isAllowedCryptoUSDTPerp("USDT", "USDT", "PERPETUAL", "TRADING", "COIN", []string{"Layer-1", "Crypto"}) {
		t.Fatal("expected normal crypto USDT perpetual to be allowed")
	}
	// 股票 / TradFi 永续合约 (EQUITY / STOCK) -> 必须拦截
	if isAllowedCryptoUSDTPerp("USDT", "USDT", "PERPETUAL", "TRADING", "EQUITY", []string{"US_EQUITY"}) {
		t.Fatal("expected EQUITY stock perpetual to be rejected")
	}
	if isAllowedCryptoUSDTPerp("USDT", "USDT", "PERPETUAL", "TRADING", "STOCK", []string{"TradFi"}) {
		t.Fatal("expected STOCK perpetual to be rejected")
	}
	// 即使 underlyingType 标为 COIN 但带 TradFi/Stock 子标签 -> 必须拦截
	if isAllowedCryptoUSDTPerp("USDT", "USDT", "PERPETUAL", "TRADING", "COIN", []string{"TradFi"}) {
		t.Fatal("expected TradFi subtype contract to be rejected")
	}
	// 指数合约 (BTCDOMUSDT / ALLUSDT) -> 必须拦截
	if isAllowedCryptoUSDTPerp("USDT", "USDT", "PERPETUAL", "TRADING", "INDEX", []string{"Index", "Crypto"}) {
		t.Fatal("expected INDEX contract to be rejected")
	}
	// 非 USDT / 非永续 -> 必须拦截
	if isAllowedCryptoUSDTPerp("USDC", "USDC", "PERPETUAL", "TRADING", "COIN", []string{"Crypto"}) {
		t.Fatal("expected USDC contract to be rejected")
	}
	if isAllowedCryptoUSDTPerp("USDT", "USDT", "CURRENT_QUARTER", "TRADING", "COIN", []string{"Crypto"}) {
		t.Fatal("expected delivery contract to be rejected")
	}
}
