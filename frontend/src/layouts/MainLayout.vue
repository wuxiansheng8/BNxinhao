<template>
  <div class="shell">
    <!-- 左侧液态玻璃导航栏 -->
    <aside class="sidebar liquid-card-strong">
      <div class="logo">
        <div class="logo-dot"></div>
        <div>
          <div class="logo-title">BNxinhao</div>
          <div class="logo-sub">极速公告狙击 · 实盘</div>
        </div>
      </div>

      <nav class="nav-list">
        <router-link v-for="item in menus" :key="item.path" :to="item.path" class="nav-item" active-class="active">
          <span class="nav-icon">{{ item.icon }}</span>
          <span>{{ item.label }}</span>
        </router-link>
      </nav>

      <div class="sidebar-footer">
        <div class="ws-pill" :class="store.wsConnected ? 'ok' : 'down'">
          <span class="dot"></span>
          <span>{{ store.wsConnected ? '实时流已连接' : '重连中(陈旧数据)' }}</span>
        </div>
        <el-button text size="small" @click="logout" style="margin-top: 8px; width: 100%">退出登录</el-button>
      </div>
    </aside>

    <!-- 右侧主区 -->
    <div class="main-area">
      <!-- 顶部常驻状态与极简液态玻璃控制栏 -->
      <header class="topbar liquid-card">
        <div class="topbar-metrics">
          <div class="live-status-pill" :class="liveStatusClass">
            <span class="live-dot"></span>
            <span>{{ liveStatusText }}</span>
          </div>
          <span class="topbar-sep"></span>
          <div class="metric-chip">
            <span class="label">账户</span>
            <span class="val">{{ store.summary.enabled_accounts_count || 0 }}/{{ store.summary.total_accounts_count || 0 }}</span>
          </div>
          <span class="topbar-sep"></span>
          <div class="metric-chip">
            <span class="label">合约</span>
            <span class="val">{{ store.summary.futures_usdt }} U</span>
          </div>
          <span class="topbar-sep"></span>
          <div class="metric-chip">
            <span class="label">现货</span>
            <span class="val">{{ store.summary.spot_usdt }} U</span>
          </div>
          <span class="topbar-sep"></span>
          <div class="metric-chip">
            <span class="label">今日</span>
            <span class="val" :class="Number(store.summary.today_pnl) >= 0 ? 'text-green' : 'text-red'">
              {{ Number(store.summary.today_pnl) >= 0 ? '+' : '' }}{{ store.summary.today_pnl }} U
            </span>
          </div>
        </div>

        <div class="topbar-actions">
          <button
            type="button"
            class="theme-pill-switch"
            @click="store.toggleTheme"
            :title="store.theme === 'dark' ? '切换浅色液态玻璃' : '切换暗夜液态玻璃'"
          >
            <span class="theme-opt" :class="{ active: store.theme === 'light' }">☀</span>
            <span class="theme-opt" :class="{ active: store.theme === 'dark' }">☾</span>
          </button>

          <button
            type="button"
            class="glass-pill-btn"
            :class="store.summary.risk?.pause_new_orders ? 'is-resume' : 'hover-amber'"
            @click="togglePause"
          >
            {{ store.summary.risk?.pause_new_orders ? '恢复新开仓' : '暂停新开仓' }}
          </button>

          <button type="button" class="glass-pill-btn hover-rose" @click="closeAll">
            一键全部平仓
          </button>

          <button
            type="button"
            class="glass-pill-btn"
            :class="store.summary.risk?.emergency_stop ? 'is-stopped' : 'is-danger-focus'"
            @click="toggleEmergencyStop"
          >
            {{ store.summary.risk?.emergency_stop ? '解除紧急停机' : '紧急停机' }}
          </button>
        </div>
      </header>

      <!-- 正文卡片内容区 -->
      <main class="content-wrap">
        <router-view />
      </main>
    </div>
  </div>
</template>

<script setup lang="ts">
import { computed, onMounted, onUnmounted } from 'vue'
import { useRouter } from 'vue-router'
import { ElMessage, ElMessageBox } from 'element-plus'
import api from '@/api/client'
import { useDashboardStore } from '@/stores/dashboard'

const store = useDashboardStore()
const router = useRouter()

const liveStatusClass = computed(() => {
  if (store.summary.risk?.emergency_stop) return 'is-stop'
  if (store.summary.risk?.pause_new_orders) return 'is-paused'
  return 'is-live'
})

const liveStatusText = computed(() => {
  if (store.summary.risk?.emergency_stop) return '紧急停机'
  if (store.summary.risk?.pause_new_orders) return '已暂停'
  return '实盘'
})

const menus = [
  { path: '/dashboard', icon: '📊', label: '监控总览' },
  { path: '/strategies', icon: '⚡', label: '策略管理' },
  { path: '/positions', icon: '💰', label: '持仓与挂单' },
  { path: '/analytics', icon: '📈', label: '复盘与数据分析' },
  { path: '/settings', icon: '⚙', label: '全局设置' },
  { path: '/logs', icon: '📜', label: '日志' }
]

onMounted(() => {
  store.connectWS()
})

onUnmounted(() => {
  store.disconnectWS()
})

async function togglePause() {
  const next = !store.summary.risk?.pause_new_orders
  await ElMessageBox.confirm(
    next ? '确认暂停所有策略的新开仓吗？（已有持仓仍受止盈止损保护）' : '确认恢复允许新开仓吗？',
    '操作确认',
    { type: 'warning' }
  )
  await api.post('/emergency/pause', { paused: next })
  ElMessage.success(next ? '已暂停新开仓' : '已恢复新开仓')
}

async function closeAll() {
  await ElMessageBox.confirm('⚠️ 危险操作：将立即撤销所有未成交止盈挂单并市价平掉全部当前持仓！是否继续？', '一键全部平仓', {
    type: 'error',
    confirmButtonText: '确认全平',
    cancelButtonText: '取消'
  })
  const { data } = await api.post('/emergency/close-all')
  ElMessage.success(`已下发全部平仓指令，共 ${data.closed} 笔`)
}

async function toggleEmergencyStop() {
  const next = !store.summary.risk?.emergency_stop
  await ElMessageBox.confirm(
    next
      ? '确认触发【紧急停机】？将立刻禁止一切新开仓，但继续守护已有持仓的止损/移动止盈/超时平仓！'
      : '确认解除紧急停机状态吗？',
    '紧急停机确认',
    { type: 'error' }
  )
  await api.post('/emergency/stop', { stop: next })
  ElMessage.success(next ? '已进入紧急停机保护状态' : '已解除紧急停机')
}

function logout() {
  localStorage.removeItem('bnx_token')
  store.disconnectWS()
  router.push('/login')
}
</script>

<style scoped>
.shell {
  display: flex;
  min-height: 100vh;
  padding: 16px;
  gap: 16px;
}
.sidebar {
  width: 228px;
  flex-shrink: 0;
  display: flex;
  flex-direction: column;
  padding: 20px 14px;
  position: sticky;
  top: 16px;
  height: calc(100vh - 32px);
}
.logo {
  display: flex;
  align-items: center;
  gap: 10px;
  padding: 4px 8px 20px;
  border-bottom: 1px solid var(--glass-border);
}
.logo-dot {
  width: 12px;
  height: 12px;
  border-radius: 50%;
  background: var(--accent);
  box-shadow: 0 0 12px var(--accent);
}
.logo-title {
  font-weight: 800;
  font-size: 17px;
  letter-spacing: 0.4px;
}
.logo-sub {
  font-size: 11px;
  color: var(--text-secondary);
}
.nav-list {
  flex: 1;
  display: flex;
  flex-direction: column;
  gap: 6px;
  padding-top: 16px;
}
.nav-item {
  display: flex;
  align-items: center;
  gap: 10px;
  padding: 11px 14px;
  border-radius: 12px;
  color: var(--text-secondary);
  text-decoration: none;
  font-size: 14px;
  font-weight: 500;
  transition: all 0.2s ease;
}
.nav-item:hover {
  background: var(--glass-bg-hover);
  color: var(--text-primary);
}
.nav-item.active {
  background: var(--accent-soft);
  color: var(--accent);
  border: 1px solid var(--glass-border);
  font-weight: 700;
}
.nav-icon {
  font-size: 16px;
}
.sidebar-footer {
  padding-top: 14px;
  border-top: 1px solid var(--glass-border);
}
.ws-pill {
  display: flex;
  align-items: center;
  gap: 8px;
  font-size: 12px;
  padding: 7px 10px;
  border-radius: 10px;
  background: rgba(128, 128, 128, 0.1);
}
.ws-pill .dot {
  width: 8px;
  height: 8px;
  border-radius: 50%;
}
.ws-pill.ok .dot {
  background: var(--green);
  box-shadow: 0 0 8px var(--green);
}
.ws-pill.down .dot {
  background: var(--red);
}
.main-area {
  flex: 1;
  min-width: 0;
  display: flex;
  flex-direction: column;
  gap: 16px;
}
.topbar {
  display: flex;
  align-items: center;
  justify-content: space-between;
  flex-wrap: wrap;
  gap: 12px;
  padding: 10px 18px;
}
.topbar-metrics {
  display: flex;
  align-items: center;
  gap: 14px;
  flex-wrap: wrap;
}
.topbar-sep {
  width: 1px;
  height: 14px;
  background: var(--divider-hairline);
}
.live-status-pill {
  display: inline-flex;
  align-items: center;
  gap: 7px;
  padding: 5px 12px;
  border-radius: 999px;
  font-size: 12px;
  font-weight: 700;
  background: var(--pill-bg);
  border: 1px solid var(--pill-border);
  color: var(--text-primary);
}
.live-dot {
  width: 7px;
  height: 7px;
  border-radius: 50%;
}
.live-status-pill.is-live .live-dot {
  background: var(--green);
  box-shadow: 0 0 8px var(--green);
}
.live-status-pill.is-paused .live-dot {
  background: var(--amber);
  box-shadow: 0 0 8px var(--amber);
}
.live-status-pill.is-stop .live-dot {
  background: var(--red);
  box-shadow: 0 0 8px var(--red);
}
.metric-chip {
  display: flex;
  align-items: center;
  gap: 6px;
  font-size: 13px;
}
.metric-chip .label {
  color: var(--text-secondary);
}
.metric-chip .val {
  font-weight: 700;
}
.topbar-actions {
  display: flex;
  align-items: center;
  gap: 9px;
  flex-wrap: wrap;
}
.theme-pill-switch {
  display: inline-flex;
  align-items: center;
  gap: 2px;
  padding: 3px;
  height: 34px;
  border-radius: 999px;
  background: var(--segment-bg);
  border: 1px solid var(--pill-border);
  cursor: pointer;
  color: var(--text-secondary);
}
.theme-opt {
  width: 26px;
  height: 26px;
  border-radius: 50%;
  display: inline-flex;
  align-items: center;
  justify-content: center;
  font-size: 13px;
  transition: all 0.2s ease;
}
.theme-opt.active {
  background: var(--segment-active-bg);
  color: var(--text-primary);
  box-shadow: 0 1px 6px rgba(15, 23, 42, 0.12);
}
.glass-pill-btn {
  height: 34px;
  padding: 0 16px;
  border-radius: 999px;
  border: 1px solid var(--pill-border);
  background: var(--pill-bg);
  color: var(--text-primary);
  font-size: 13px;
  font-weight: 600;
  cursor: pointer;
  box-shadow: inset 0 1px 0 rgba(255, 255, 255, 0.4);
  transition: all 0.2s ease;
}
.glass-pill-btn:hover {
  background: var(--pill-bg-hover);
  transform: translateY(-0.5px);
}
.glass-pill-btn.hover-amber:hover {
  border-color: rgba(245, 158, 11, 0.45);
  color: var(--amber);
}
.glass-pill-btn.hover-rose:hover {
  border-color: rgba(239, 68, 68, 0.42);
  color: var(--red);
}
.glass-pill-btn.is-resume {
  border-color: rgba(16, 185, 129, 0.45);
  color: var(--green);
}
.glass-pill-btn.is-danger-focus {
  background: var(--danger-glass-bg);
  border-color: rgba(255, 255, 255, 0.32);
  color: #ffffff;
  box-shadow: inset 0 1px 0 rgba(255, 255, 255, 0.35), 0 4px 14px rgba(235, 87, 97, 0.28);
}
.glass-pill-btn.is-danger-focus:hover {
  background: var(--danger-glass-hover);
  color: #ffffff;
}
.glass-pill-btn.is-stopped {
  background: var(--segment-bg);
  border-color: rgba(239, 68, 68, 0.5);
  color: var(--red);
}
.content-wrap {
  flex: 1;
}
</style>
