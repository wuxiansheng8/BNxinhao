<template>
  <div class="page-stack">
    <!-- 1. 核心指标 -->
    <div class="kpi-grid">
      <div class="liquid-card kpi-card">
        <div class="kpi-label">今日已实现盈亏</div>
        <div class="kpi-val" :class="Number(store.summary.today_pnl) >= 0 ? 'text-green' : 'text-red'">
          {{ Number(store.summary.today_pnl) >= 0 ? '+' : '' }}{{ store.summary.today_pnl }} USDT
        </div>
      </div>
      <div class="liquid-card kpi-card">
        <div class="kpi-label">今日策略触发次数</div>
        <div class="kpi-val">{{ store.summary.today_triggers }}</div>
      </div>
      <div class="liquid-card kpi-card">
        <div class="kpi-label">当前持仓数</div>
        <div class="kpi-val">{{ store.summary.open_positions }}</div>
      </div>
      <div class="liquid-card kpi-card">
        <div class="kpi-label">近 7 日胜率 (P50内部延迟)</div>
        <div class="kpi-val">
          {{ store.summary.win_rate_7d }}%
          <span class="sub-tag">{{ store.summary.latency_p50_ms }}ms</span>
        </div>
      </div>
    </div>

    <!-- 2. 数据源健康状态卡片 -->
    <div class="liquid-card">
      <div class="card-head">
        <h3>📡 数据源实时状态（绿/红灯与心跳延迟）</h3>
        <span class="text-muted" style="font-size: 12px">自动实时刷新 · 无需手动刷新页面</span>
      </div>
      <div class="source-grid">
        <div v-for="src in store.sources" :key="src.name" class="source-item">
          <div class="src-top">
            <div class="src-title">
              <span class="status-led" :class="ledClass(src)"></span>
              <span>{{ src.label }}</span>
            </div>
            <el-tag size="small" :type="src.connected ? 'success' : src.enabled ? 'danger' : 'info'">
              {{ src.connected ? '在线' : src.enabled ? '断开' : '未启用' }}
            </el-tag>
          </div>
          <div class="src-meta">
            <span>心跳延迟: <b>{{ src.latency_ms }} ms</b></span>
            <span>累计消息: <b>{{ src.message_count }}</b></span>
          </div>
          <div class="src-sub text-muted">
            最近收到: {{ store.formatTime(src.last_message_at_ms) }}
          </div>
          <div v-if="src.last_error" class="src-err text-amber">{{ src.last_error }}</div>
        </div>
      </div>
    </div>

    <!-- 3. 最近 10 条实时公告动态流 -->
    <div class="liquid-card">
      <div class="card-head">
        <h3>📰 最近 10 条实时公告与系统决策流</h3>
      </div>
      <el-table :data="store.announcements.slice(0, 10)" style="width: 100%">
        <el-table-column label="到达时间" width="185">
          <template #default="{ row }">{{ store.formatTime(row.t1_received_ms, true) }}</template>
        </el-table-column>
        <el-table-column prop="source" label="来源" width="120" />
        <el-table-column prop="venue" label="交易所" width="95" />
        <el-table-column prop="asset" label="币种" width="90" />
        <el-table-column label="市场" width="130">
          <template #default="{ row }">{{ (row.quote_markets || []).join(', ') || '—' }}</template>
        </el-table-column>
        <el-table-column prop="title" label="公告标题" min-width="240" show-overflow-tooltip />
        <el-table-column label="系统动作" width="105">
          <template #default="{ row }">
            <el-tag
              size="small"
              :type="row.decision === 'ORDERED' ? 'success' : row.decision === 'BLOCKED' ? 'danger' : 'info'"
            >
              {{ decisionText(row.decision) }}
            </el-tag>
          </template>
        </el-table-column>
        <el-table-column prop="decision_reason" label="决策/忽略原因" min-width="220" show-overflow-tooltip />
      </el-table>
    </div>
  </div>
</template>

<script setup lang="ts">
import { useDashboardStore, type SourceHealth } from '@/stores/dashboard'

const store = useDashboardStore()

function ledClass(src: SourceHealth) {
  if (!src.enabled) return 'off'
  return src.connected ? 'green' : 'red'
}

function decisionText(d: string) {
  switch (d) {
    case 'ORDERED': return '已下单'
    case 'BLOCKED': return '风控拦截'
    case 'DUPLICATE': return '去重跳过'
    default: return '已忽略'
  }
}
</script>

<style scoped>
.page-stack {
  display: flex;
  flex-direction: column;
  gap: 16px;
}
.kpi-grid {
  display: grid;
  grid-template-columns: repeat(auto-fit, minmax(210px, 1fr));
  gap: 14px;
}
.kpi-label {
  font-size: 13px;
  color: var(--text-secondary);
  margin-bottom: 8px;
}
.kpi-val {
  font-size: 24px;
  font-weight: 800;
}
.sub-tag {
  font-size: 13px;
  font-weight: 500;
  color: var(--accent);
  margin-left: 8px;
}
.card-head {
  display: flex;
  align-items: center;
  justify-content: space-between;
  margin-bottom: 14px;
}
.card-head h3 {
  margin: 0;
  font-size: 16px;
}
.source-grid {
  display: grid;
  grid-template-columns: repeat(auto-fill, minmax(260px, 1fr));
  gap: 12px;
}
.source-item {
  padding: 12px 14px;
  border-radius: 14px;
  background: rgba(128, 128, 128, 0.08);
  border: 1px solid var(--glass-border);
}
.src-top {
  display: flex;
  justify-content: space-between;
  align-items: center;
  margin-bottom: 8px;
}
.src-title {
  display: flex;
  align-items: center;
  gap: 8px;
  font-weight: 600;
  font-size: 14px;
}
.status-led {
  width: 9px;
  height: 9px;
  border-radius: 50%;
}
.status-led.green { background: var(--green); box-shadow: 0 0 8px var(--green); }
.status-led.red { background: var(--red); box-shadow: 0 0 8px var(--red); }
.status-led.off { background: #64748b; }
.src-meta {
  display: flex;
  justify-content: space-between;
  font-size: 12px;
  margin-bottom: 4px;
}
.src-sub, .src-err {
  font-size: 11px;
  margin-top: 4px;
}
</style>
