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
      <!-- 顶部常驻状态与保命控制栏 -->
      <header class="topbar liquid-card">
        <div class="topbar-metrics">
          <div class="metric-chip">
            <span class="label">模式</span>
            <el-tag type="danger" effect="dark" size="small">纯实盘运行</el-tag>
          </div>
          <div class="metric-chip">
            <span class="label">实盘账户</span>
            <span class="val">{{ store.summary.enabled_accounts_count || 0 }} / {{ store.summary.total_accounts_count || 0 }}</span>
          </div>
          <div class="metric-chip">
            <span class="label">合约可用(合)</span>
            <span class="val">{{ store.summary.futures_usdt }} U</span>
          </div>
          <div class="metric-chip">
            <span class="label">现货可用(合)</span>
            <span class="val">{{ store.summary.spot_usdt }} U</span>
          </div>
          <div class="metric-chip">
            <span class="label">今日盈亏</span>
            <span class="val" :class="Number(store.summary.today_pnl) >= 0 ? 'text-green' : 'text-red'">
              {{ Number(store.summary.today_pnl) >= 0 ? '+' : '' }}{{ store.summary.today_pnl }} U
            </span>
          </div>
        </div>

        <div class="topbar-actions">
          <el-button circle @click="store.toggleTheme" :title="store.theme === 'dark' ? '切换浅色液态玻璃' : '切换暗夜液态玻璃'">
            {{ store.theme === 'dark' ? '☀️' : '🌙' }}
          </el-button>

          <el-button
            :type="store.summary.risk?.pause_new_orders ? 'success' : 'warning'"
            plain
            @click="togglePause"
          >
            {{ store.summary.risk?.pause_new_orders ? '恢复新开仓' : '暂停新开仓' }}
          </el-button>

          <el-button type="danger" plain @click="closeAll">一键全部平仓</el-button>

          <el-button
            :type="store.summary.risk?.emergency_stop ? 'info' : 'danger'"
            @click="toggleEmergencyStop"
          >
            {{ store.summary.risk?.emergency_stop ? '解除紧急停机' : '紧急停机' }}
          </el-button>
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
import { onMounted, onUnmounted } from 'vue'
import { useRouter } from 'vue-router'
import { ElMessage, ElMessageBox } from 'element-plus'
import api from '@/api/client'
import { useDashboardStore } from '@/stores/dashboard'

const store = useDashboardStore()
const router = useRouter()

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
  padding: 12px 18px;
}
.topbar-metrics {
  display: flex;
  align-items: center;
  gap: 20px;
  flex-wrap: wrap;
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
  gap: 8px;
  flex-wrap: wrap;
}
.content-wrap {
  flex: 1;
}
</style>
