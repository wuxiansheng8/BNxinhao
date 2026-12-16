<template>
  <div class="page-stack">
    <!-- 1. 低延迟性能验收 P50 / P95 / P99 -->
    <div class="kpi-grid">
      <div class="liquid-card">
        <div class="text-muted" style="font-size: 13px">内部热路径耗时 P50 (T1→T6)</div>
        <div style="font-size: 24px; font-weight: 800; margin-top: 6px">{{ data.summary?.latency_p50_ms || 0 }} ms</div>
      </div>
      <div class="liquid-card">
        <div class="text-muted" style="font-size: 13px">内部热路径耗时 P95</div>
        <div style="font-size: 24px; font-weight: 800; margin-top: 6px">{{ data.summary?.latency_p95_ms || 0 }} ms</div>
      </div>
      <div class="liquid-card">
        <div class="text-muted" style="font-size: 13px">内部热路径耗时 P99</div>
        <div style="font-size: 24px; font-weight: 800; margin-top: 6px">{{ data.summary?.latency_p99_ms || 0 }} ms</div>
      </div>
      <div class="liquid-card" style="display: flex; align-items: center; justify-content: center">
        <el-button type="primary" @click="load">刷新统计数据</el-button>
      </div>
    </div>

    <!-- 2. 多源速度排行 + 公告后 1s~300s 复盘图 -->
    <div class="chart-grid">
      <div class="liquid-card">
        <h3 style="margin: 0 0 10px">🏎 多消息源首次夺冠次数对比</h3>
        <div ref="winChartRef" style="height: 260px"></div>
      </div>

      <div class="liquid-card">
        <div style="display: flex; justify-content: space-between; align-items: center; margin-bottom: 10px">
          <h3 style="margin: 0">📊 公告后 1s~300s 价格走势复盘</h3>
          <el-select v-model="selectedReplayIdx" size="small" style="width: 170px" @change="renderReplayChart">
            <el-option v-for="(r, idx) in data.replays || []" :key="r.id" :label="`${r.symbol} (峰值+${Number(r.max_gain_pct).toFixed(1)}%)`" :value="idx" />
          </el-select>
        </div>
        <div ref="replayChartRef" style="height: 260px"></div>
      </div>
    </div>

    <!-- 3. 多源速度详情排行榜 -->
    <div class="liquid-card">
      <h3 style="margin: 0 0 12px">⚡ 同一公告各消息源到达时间差排行</h3>
      <el-table :data="data.source_races || []" size="small">
        <el-table-column prop="title" label="公告标题" min-width="240" show-overflow-tooltip />
        <el-table-column prop="fastest" label="最快通道" width="125">
          <template #default="{ row }">
            <el-tag size="small" type="success">{{ row.fastest }}</el-tag>
          </template>
        </el-table-column>
        <el-table-column label="各通道到达时间差" min-width="320">
          <template #default="{ row }">
            <span v-for="s in row.sources" :key="s.source" style="margin-right: 12px; font-size: 12px">
              <b>{{ s.source }}</b>: +{{ s.diff_ms }}ms
            </span>
          </template>
        </el-table-column>
      </el-table>
    </div>

    <!-- 4. 按策略统计历史账单 -->
    <div class="liquid-card">
      <h3 style="margin: 0 0 12px">📒 按策略统计盈亏与胜率</h3>
      <el-table :data="data.strategy_stats || []" size="small">
        <el-table-column prop="strategy_name" label="策略名称" min-width="220" />
        <el-table-column prop="trades" label="平仓笔数" width="100" />
        <el-table-column prop="wins" label="盈利笔数" width="100" />
        <el-table-column label="胜率" width="100">
          <template #default="{ row }">{{ Number(row.win_rate).toFixed(1) }}%</template>
        </el-table-column>
        <el-table-column prop="avg_slip_pct" label="平均滑点(%)" width="120" />
        <el-table-column prop="total_fee" label="累计手续费(U)" width="120" />
        <el-table-column label="净收益(USDT)" width="140">
          <template #default="{ row }">
            <span :class="Number(row.net_pnl) >= 0 ? 'text-green' : 'text-red'" style="font-weight: 700">
              {{ Number(row.net_pnl) >= 0 ? '+' : '' }}{{ row.net_pnl }}
            </span>
          </template>
        </el-table-column>
      </el-table>
    </div>
  </div>
</template>

<script setup lang="ts">
import { nextTick, onMounted, onUnmounted, ref, watch } from 'vue'
import * as echarts from 'echarts'
import api from '@/api/client'
import { useDashboardStore } from '@/stores/dashboard'

const store = useDashboardStore()

const data = ref<any>({})
const winChartRef = ref<HTMLElement>()
const replayChartRef = ref<HTMLElement>()
const selectedReplayIdx = ref(0)

let winChart: echarts.ECharts | null = null
let replayChart: echarts.ECharts | null = null

async function load() {
  const resp = await api.get('/analytics')
  data.value = resp.data
  await nextTick()
  renderWinChart()
  renderReplayChart()
}

function renderWinChart() {
  if (!winChartRef.value) return
  if (!winChart) winChart = echarts.init(winChartRef.value)
  const wc = data.value.source_win_count || {}
  const keys = Object.keys(wc)
  winChart.setOption({
    tooltip: { trigger: 'axis' },
    xAxis: { type: 'category', data: keys.length ? keys : ['暂无数据'] },
    yAxis: { type: 'value', minInterval: 1 },
    series: [{ type: 'bar', data: keys.length ? keys.map((k) => wc[k]) : [0], itemStyle: { color: '#38bdf8', borderRadius: [6, 6, 0, 0] } }]
  })
}

function renderReplayChart() {
  if (!replayChartRef.value) return
  if (!replayChart) replayChart = echarts.init(replayChartRef.value)
  const list = data.value.replays || []
  const r = list[selectedReplayIdx.value]
  if (!r) {
    replayChart.setOption({
      xAxis: { type: 'category', data: ['1s', '3s', '5s', '10s', '30s', '60s', '300s'] },
      yAxis: { type: 'value' },
      series: [{ type: 'line', data: [0, 0, 0, 0, 0, 0, 0] }]
    })
    return
  }
  const base = Number(r.base_price) || 1
  const calc = (p: any) => Number((((Number(p) - base) / base) * 100).toFixed(2))
  replayChart.setOption({
    tooltip: { trigger: 'axis', valueFormatter: (v: any) => `${v}%` },
    xAxis: { type: 'category', data: ['1s', '3s', '5s', '10s', '30s', '60s', '300s'] },
    yAxis: { type: 'value', axisLabel: { formatter: '{value}%' } },
    series: [{
      type: 'line',
      smooth: true,
      data: [calc(r.p_1s), calc(r.p_3s), calc(r.p_5s), calc(r.p_10s), calc(r.p_30s), calc(r.p_60s), calc(r.p_300s)],
      itemStyle: { color: '#10b981' },
      areaStyle: { color: 'rgba(16, 185, 129, 0.16)' }
    }]
  })
}

let debounceTimer: number | null = null
watch(() => store.analyticsSeq, () => {
  if (debounceTimer) clearTimeout(debounceTimer)
  debounceTimer = window.setTimeout(load, 800)
})

onMounted(load)
onUnmounted(() => {
  if (debounceTimer) clearTimeout(debounceTimer)
  winChart?.dispose()
  replayChart?.dispose()
})
</script>

<style scoped>
.page-stack { display: flex; flex-direction: column; gap: 16px; }
.kpi-grid { display: grid; grid-template-columns: repeat(auto-fit, minmax(200px, 1fr)); gap: 14px; }
.chart-grid { display: grid; grid-template-columns: repeat(auto-fit, minmax(360px, 1fr)); gap: 16px; }
</style>
