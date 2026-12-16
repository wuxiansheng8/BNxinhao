import { defineStore } from 'pinia'
import { ref } from 'vue'
import api from '@/api/client'

export interface SourceHealth {
  name: string
  label: string
  connected: boolean
  enabled: boolean
  latency_ms: number
  last_message_at_ms: number
  last_error: string
  message_count: number
}

export interface LogEntry {
  id: number
  ts_ms: number
  level: string
  module: string
  trace_id: string
  message: string
}

export interface ExitOrder {
  id: string
  position_id: string
  tier_index: number
  trigger_profit_pct: string
  close_ratio_pct: string
  target_price: string
  order_qty: string
  filled_qty: string
  binance_order_id: string
  order_type: string
  status: string
  error_msg?: string
}

export interface Position {
  id: string
  account_id: string
  account_name: string
  symbol: string
  base_asset: string
  market_type: string
  side: string
  margin_type: string
  margin_usdt: string
  leverage: number
  entry_price: string
  entry_qty: string
  remaining_qty: string
  liquidation_price: string
  mark_price: string
  unrealized_pnl: string
  unrealized_pct: string
  status: string
  opened_at_ms: number
  closed_at_ms: number
  realized_pnl: string
  strategy_name: string
  exit_orders: ExitOrder[]
}

export interface BinanceAccountStatus {
  id: string
  name: string
  enabled: boolean
  key_type: string
  api_key_mask: string
  has_secret: boolean
  custom_margin_usdt: string
  dual_side_position: boolean
  enable_futures: boolean
  enable_spot: boolean
  ip_restrict: boolean
  futures_usdt: string
  spot_usdt: string
  futures_ws_connected: boolean
  spot_ws_connected: boolean
  open_positions_count: number
  created_at_ms: number
}

export interface AnnouncementRecord {
  id: number
  event_uid: string
  source: string
  venue: string
  event_type: string
  market_scope: string
  quote_markets: string[]
  asset: string
  event_status: string
  title: string
  url: string
  t0_published_ms: number
  t1_received_ms: number
  decision: string
  decision_reason: string
}

export const useDashboardStore = defineStore('dashboard', () => {
  const theme = ref<'dark' | 'light'>((localStorage.getItem('bnx_theme') as 'dark' | 'light') || 'dark')
  const wsConnected = ref(false)
  const lastUpdatedMs = ref(0)
  const nowMs = ref(Date.now())

  // 实时变更序列号，驱动各子页面（历史平仓、复盘图表、交易对缓存、策略列表）零刷新自动渲染
  const positionSeq = ref(0)
  const analyticsSeq = ref(0)
  const strategySeq = ref(0)
  const symbolSeq = ref(0)
  const accountSeq = ref(0)

  const summary = ref<any>({
    today_pnl: '0.00',
    today_triggers: 0,
    open_positions: 0,
    win_rate_7d: 0,
    futures_usdt: '0.00',
    spot_usdt: '0.00',
    enabled_accounts_count: 0,
    total_accounts_count: 0,
    latency_p50_ms: 0,
    latency_p95_ms: 0,
    latency_p99_ms: 0,
    risk: {
      pause_new_orders: false,
      emergency_stop: false,
      display_timezone: 'Asia/Shanghai'
    }
  })

  const sources = ref<SourceHealth[]>([])
  const announcements = ref<AnnouncementRecord[]>([])
  const positions = ref<Position[]>([])
  const accounts = ref<BinanceAccountStatus[]>([])
  const logs = ref<LogEntry[]>([])

  let ws: WebSocket | null = null
  let reconnectTimer: number | null = null
  let clockTimer: number | null = null

  function startClock() {
    if (clockTimer) return
    clockTimer = window.setInterval(() => {
      nowMs.value = Date.now()
    }, 1000)
  }

  function stopClock() {
    if (clockTimer) {
      clearInterval(clockTimer)
      clockTimer = null
    }
  }

  function applyTheme(t: 'dark' | 'light') {
    theme.value = t
    localStorage.setItem('bnx_theme', t)
    document.documentElement.setAttribute('data-theme', t)
    if (t === 'dark') {
      document.documentElement.classList.add('dark')
    } else {
      document.documentElement.classList.remove('dark')
    }
  }

  function toggleTheme() {
    applyTheme(theme.value === 'dark' ? 'light' : 'dark')
  }

  function formatTime(ms: number, withMs = false): string {
    if (!ms) return '—'
    const tz = summary.value?.risk?.display_timezone || 'Asia/Shanghai'
    const d = new Date(ms)
    const fmt = new Intl.DateTimeFormat('zh-CN', {
      timeZone: tz,
      year: 'numeric',
      month: '2-digit',
      day: '2-digit',
      hour: '2-digit',
      minute: '2-digit',
      second: '2-digit',
      hour12: false
    }).format(d)
    if (!withMs) return fmt
    const milli = String(ms % 1000).padStart(3, '0')
    return `${fmt}.${milli}`
  }

  async function refreshSnapshot() {
    try {
      const { data } = await api.get('/dashboard')
      if (data.summary) summary.value = data.summary
      if (data.sources) sources.value = data.sources
      if (data.announcements) announcements.value = data.announcements
      if (data.positions) positions.value = data.positions
      lastUpdatedMs.value = Date.now()
    } catch {
      // 忽略瞬时错误，等待 WS 重连
    }
  }

  function connectWS() {
    const token = localStorage.getItem('bnx_token')
    if (!token) return
    disconnectWS()
    startClock()

    const proto = window.location.protocol === 'https:' ? 'wss:' : 'ws:'
    const url = `${proto}//${window.location.host}/ws/dashboard?token=${encodeURIComponent(token)}`
    ws = new WebSocket(url)

    ws.onopen = () => {
      wsConnected.value = true
    }

    ws.onmessage = (ev) => {
      try {
        const msg = JSON.parse(ev.data)
        lastUpdatedMs.value = msg.ts_ms || Date.now()
        if (msg.topic === 'snapshot' && msg.data) {
          summary.value = msg.data.summary || summary.value
          sources.value = msg.data.sources || []
          announcements.value = msg.data.announcements || []
          positions.value = msg.data.positions || []
          if (Array.isArray(msg.data.accounts)) accounts.value = msg.data.accounts
          logs.value = msg.data.logs || []
        } else if (msg.topic === 'accounts' && Array.isArray(msg.data)) {
          accounts.value = msg.data
          accountSeq.value++
        } else if (msg.topic === 'heartbeat' && msg.data) {
          if (msg.data.summary) summary.value = msg.data.summary
          if (msg.data.sources) sources.value = msg.data.sources
        } else if (msg.topic === 'positions_tick' && Array.isArray(msg.data)) {
          positions.value = msg.data
        } else if (msg.topic === 'position') {
          positionSeq.value++
          analyticsSeq.value++
          refreshSnapshot()
        } else if (msg.topic === 'announcement') {
          analyticsSeq.value++
          api.get('/dashboard').then(({ data }) => {
            if (data.announcements) announcements.value = data.announcements
          }).catch(() => {})
        } else if (msg.topic === 'replay') {
          analyticsSeq.value++
        } else if (msg.topic === 'strategies') {
          strategySeq.value++
        } else if (msg.topic === 'symbols') {
          symbolSeq.value++
        } else if (msg.topic === 'risk' && msg.data) {
          summary.value.risk = msg.data
        } else if (msg.topic === 'log' && msg.data) {
          // 最新日志永远置顶
          logs.value = [msg.data, ...logs.value.slice(0, 499)]
        }
      } catch {
        // 忽略非法帧
      }
    }

    ws.onclose = () => {
      wsConnected.value = false
      if (localStorage.getItem('bnx_token')) {
        reconnectTimer = window.setTimeout(connectWS, 2000)
      }
    }
  }

  function disconnectWS() {
    stopClock()
    if (reconnectTimer) {
      clearTimeout(reconnectTimer)
      reconnectTimer = null
    }
    if (ws) {
      ws.onclose = null
      ws.close()
      ws = null
    }
    wsConnected.value = false
  }

  return {
    theme,
    wsConnected,
    lastUpdatedMs,
    nowMs,
    positionSeq,
    analyticsSeq,
    strategySeq,
    symbolSeq,
    accountSeq,
    summary,
    sources,
    announcements,
    positions,
    accounts,
    logs,
    applyTheme,
    toggleTheme,
    formatTime,
    refreshSnapshot,
    connectWS,
    disconnectWS
  }
})
