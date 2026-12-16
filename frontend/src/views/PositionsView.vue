<template>
  <div class="liquid-card">
    <div style="display: flex; justify-content: space-between; align-items: center; margin-bottom: 14px">
      <div>
        <h3 style="margin: 0">💰 持仓与挂单（展开查看分批止盈进度）</h3>
        <span class="text-muted" style="font-size: 12px">盘口实时更新自动渲染浮盈与进度，现货不适用强平价/杠杆显示“—”</span>
      </div>
      <el-button size="small" @click="refresh">同步历史已平仓</el-button>
    </div>

    <el-table :data="store.positions" row-key="id" style="width: 100%">
      <el-table-column type="expand">
        <template #default="{ row }">
          <div style="padding: 8px 18px">
            <div style="font-weight: 600; margin-bottom: 8px">🎯 分批止盈限价单进度（方案一：价格变动比例）</div>
            <el-table :data="row.exit_orders || []" size="small">
              <el-table-column label="档位" width="70">
                <template #default="scope">第 {{ scope.row.tier_index }} 档</template>
              </el-table-column>
              <el-table-column label="目标涨幅" width="95">
                <template #default="scope">+{{ scope.row.trigger_profit_pct }}%</template>
              </el-table-column>
              <el-table-column label="比例" width="80">
                <template #default="scope">{{ scope.row.close_ratio_pct }}%</template>
              </el-table-column>
              <el-table-column prop="target_price" label="目标限价" width="120" />
              <el-table-column prop="order_qty" label="计划数量" width="120" />
              <el-table-column prop="filled_qty" label="已成交量" width="120" />
              <el-table-column label="状态" width="130">
                <template #default="scope">
                  <el-tag size="small" :type="tpTagType(scope.row.status)">
                    {{ tpText(scope.row.status) }}
                  </el-tag>
                </template>
              </el-table-column>
              <el-table-column prop="error_msg" label="备注/错误信息" show-overflow-tooltip />
            </el-table>
          </div>
        </template>
      </el-table-column>

      <el-table-column label="账户" width="110">
        <template #default="{ row }">
          <el-tag size="small" effect="plain">{{ row.account_name || '主账户' }}</el-tag>
        </template>
      </el-table-column>
      <el-table-column label="交易对" width="160">
        <template #default="{ row }">
          <span>{{ row.symbol }}</span>
          <el-tag v-if="row.status === 'CLOSING'" size="small" type="danger" style="margin-left: 6px">平仓中</el-tag>
        </template>
      </el-table-column>
      <el-table-column label="市场" width="80">
        <template #default="{ row }">
          <el-tag size="small" :type="row.market_type === 'FUTURES' ? 'warning' : 'info'">
            {{ row.market_type === 'FUTURES' ? '合约' : '现货' }}
          </el-tag>
        </template>
      </el-table-column>
      <el-table-column label="方向" width="75">
        <template #default="{ row }">
          <el-tag size="small" :type="row.side === 'LONG' ? 'success' : 'danger'">
            {{ row.side === 'LONG' ? '做多' : '做空' }}
          </el-tag>
        </template>
      </el-table-column>
      <el-table-column label="模式/杠杆" width="110">
        <template #default="{ row }">
          {{ row.market_type === 'SPOT' ? '—' : `${row.margin_type === 'ISOLATED' ? '逐仓' : '全仓'} ${row.leverage}x` }}
        </template>
      </el-table-column>
      <el-table-column prop="remaining_qty" label="剩余数量" width="110" />
      <el-table-column prop="entry_price" label="开仓均价" width="110" />
      <el-table-column prop="mark_price" label="最新价" width="110" />
      <el-table-column label="强平价" width="105">
        <template #default="{ row }">
          {{ row.market_type === 'SPOT' || !Number(row.liquidation_price) ? '—' : row.liquidation_price }}
        </template>
      </el-table-column>
      <el-table-column label="实时浮盈" width="150">
        <template #default="{ row }">
          <span :class="Number(row.unrealized_pnl) >= 0 ? 'text-green' : 'text-red'" style="font-weight: 700">
            {{ Number(row.unrealized_pnl) >= 0 ? '+' : '' }}{{ Number(row.unrealized_pnl || 0).toFixed(2) }} U
            ({{ Number(row.unrealized_pct || 0).toFixed(2) }}%)
          </span>
        </template>
      </el-table-column>
      <el-table-column label="已持仓时间" width="105">
        <template #default="{ row }">{{ holdDuration(row.opened_at_ms) }}</template>
      </el-table-column>
      <el-table-column label="手动干预" width="175" fixed="right">
        <template #default="{ row }">
          <el-button link type="danger" :disabled="row.status === 'CLOSING'" @click="closeOne(row)">
            {{ row.status === 'CLOSING' ? '平仓中...' : '市价全平' }}
          </el-button>
          <el-button link type="warning" :disabled="row.status === 'CLOSING'" @click="cancelExits(row)">撤止盈单</el-button>
        </template>
      </el-table-column>
    </el-table>

    <h4 style="margin: 24px 0 10px">最近已平仓记录</h4>
    <el-table :data="closedPositions" size="small" style="width: 100%">
      <el-table-column label="账户" width="110">
        <template #default="{ row }">
          <el-tag size="small" effect="plain">{{ row.account_name || '主账户' }}</el-tag>
        </template>
      </el-table-column>
      <el-table-column prop="symbol" label="交易对" width="120" />
      <el-table-column prop="strategy_name" label="策略" min-width="180" />
      <el-table-column prop="side" label="方向" width="80" />
      <el-table-column prop="entry_price" label="开仓均价" width="110" />
      <el-table-column prop="entry_qty" label="数量" width="105" />
      <el-table-column label="已实现盈亏" width="130">
        <template #default="{ row }">
          <span :class="Number(row.realized_pnl) >= 0 ? 'text-green' : 'text-red'" style="font-weight: 700">
            {{ Number(row.realized_pnl) >= 0 ? '+' : '' }}{{ Number(row.realized_pnl).toFixed(2) }} U
          </span>
        </template>
      </el-table-column>
      <el-table-column label="平仓时间" width="175">
        <template #default="{ row }">{{ store.formatTime(row.closed_at_ms) }}</template>
      </el-table-column>
    </el-table>
  </div>
</template>

<script setup lang="ts">
import { onMounted, ref, watch } from 'vue'
import { ElMessage, ElMessageBox } from 'element-plus'
import api from '@/api/client'
import { useDashboardStore } from '@/stores/dashboard'

const store = useDashboardStore()
const closedPositions = ref<any[]>([])

async function refresh() {
  const { data } = await api.get('/positions')
  closedPositions.value = data.closed || []
}

onMounted(refresh)
watch(() => store.positionSeq, () => {
  refresh()
})

function tpTagType(st: string) {
  if (st === 'FILLED') return 'success'
  if (st === 'CANCELED') return 'info'
  if (st === 'FAILED') return 'danger'
  return 'warning'
}

function tpText(st: string) {
  switch (st) {
    case 'FILLED': return '✅ 已成交'
    case 'PARTIALLY_FILLED': return '⏳ 部分成交'
    case 'CANCELED': return '❌ 已撤销'
    case 'FAILED': return '⚠ 挂单失败'
    default: return '⏳ 挂单中'
  }
}

function holdDuration(openedMs: number) {
  if (!openedMs) return '—'
  const sec = Math.max(0, Math.floor((store.nowMs - openedMs) / 1000))
  if (sec < 60) return `${sec} 秒`
  return `${Math.floor(sec / 60)}分${sec % 60}秒`
}

async function closeOne(row: any) {
  const accLabel = row.account_name || '主账户'
  await ElMessageBox.confirm(`确认撤销 [${accLabel}] ${row.symbol} 剩余止盈单并市价全平吗？`, '手动平仓', { type: 'warning' })
  await api.post(`/positions/${row.id}/close`)
  ElMessage.success(`[${accLabel}] ${row.symbol} 已发送市价全平指令`)
  refresh()
}

async function cancelExits(row: any) {
  const accLabel = row.account_name || '主账户'
  await ElMessageBox.confirm(`确认撤销 [${accLabel}] ${row.symbol} 所有未成交止盈限价单吗？`, '撤单确认', { type: 'warning' })
  await api.post(`/positions/${row.id}/cancel-exits`)
  ElMessage.success('已撤销剩余止盈挂单')
}
</script>
