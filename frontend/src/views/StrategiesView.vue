<template>
  <div class="liquid-card">
    <div class="head-bar">
      <div>
        <h3 style="margin: 0">⚡ 策略管理</h3>
        <span class="text-muted" style="font-size: 12px">多策略同时命中时按优先级数字从小到大胜出；支持新增策略 3/4/5 无需改代码</span>
      </div>
      <el-button type="primary" @click="openCreate">+ 新增策略</el-button>
    </div>

    <el-table :data="strategies" style="width: 100%; margin-top: 14px">
      <el-table-column prop="priority" label="优先级" width="85" />
      <el-table-column prop="name" label="策略名称" min-width="220" />
      <el-table-column label="触发条件" min-width="200">
        <template #default="{ row }">
          {{ row.trigger.venue }} · {{ row.trigger.event_type }}
          <span v-if="row.trigger.required_markets?.length">
            (必含 {{ row.trigger.required_markets.join('+') }})
          </span>
        </template>
      </el-table-column>
      <el-table-column label="方向 / 保证金 / 杠杆" width="180">
        <template #default="{ row }">
          <el-tag size="small" :type="row.execution.direction === 'SHORT' ? 'danger' : 'success'">
            {{ row.execution.direction }}
          </el-tag>
          {{ row.execution.margin_usdt }}U × {{ row.execution.leverage }}x
        </template>
      </el-table-column>
      <el-table-column label="方案一分批止盈" min-width="200">
        <template #default="{ row }">
          <span v-for="(t, i) in row.take_profit_tiers" :key="i" style="margin-right: 8px; font-size: 12px">
            +{{ t.profit_pct }}%卖{{ t.close_pct }}%
          </span>
        </template>
      </el-table-column>
      <el-table-column label="开关" width="90">
        <template #default="{ row }">
          <el-switch v-model="row.enabled" @change="quickSave(row)" />
        </template>
      </el-table-column>
      <el-table-column label="操作" width="150" fixed="right">
        <template #default="{ row }">
          <el-button link type="primary" @click="openEdit(row)">编辑</el-button>
          <el-button link type="danger" @click="removeStrategy(row)">删除</el-button>
        </template>
      </el-table-column>
    </el-table>

    <!-- 4-Tab 策略编辑居中大对话框（append-to-body 避免受液态玻璃 backdrop-filter 裁切） -->
    <el-dialog
      v-model="drawerVisible"
      :title="editing.id ? '编辑策略' : '新增策略'"
      width="740px"
      top="6vh"
      append-to-body
      destroy-on-close
    >
      <el-form label-width="155px" label-position="left">
        <el-form-item label="策略名称">
          <el-input v-model="editing.name" placeholder="例如：策略3 Upbit 仅 KRW 上新" />
        </el-form-item>
        <div style="display: flex; gap: 16px">
          <el-form-item label="启用开关" style="flex: 1">
            <el-switch v-model="editing.enabled" />
          </el-form-item>
          <el-form-item label="优先级(小优先)" style="flex: 1">
            <el-input-number v-model="editing.priority" :min="1" :max="999" />
          </el-form-item>
        </div>

        <el-tabs v-model="activeTab">
          <!-- Tab 1: 触发条件 -->
          <el-tab-pane label="1. 触发条件" name="trigger">
            <el-form-item label="公告交易所">
              <el-select v-model="editing.trigger.venue" style="width: 100%">
                <el-option label="UPBIT" value="UPBIT" />
                <el-option label="BINANCE" value="BINANCE" />
                <el-option label="BITHUMB" value="BITHUMB" />
              </el-select>
            </el-form-item>
            <el-form-item label="事件类型">
              <el-select v-model="editing.trigger.event_type" style="width: 100%">
                <el-option label="上新 (LISTING)" value="LISTING" />
                <el-option label="下架 (DELISTING)" value="DELISTING" />
                <el-option label="投资警告 (WARNING)" value="WARNING" />
              </el-select>
            </el-form-item>
            <el-form-item label="产品范围">
              <el-checkbox-group v-model="editing.trigger.market_scopes">
                <el-checkbox value="SPOT">SPOT (现货)</el-checkbox>
                <el-checkbox value="FUTURES">FUTURES (合约)</el-checkbox>
                <el-checkbox value="ASSET_WIDE">ASSET_WIDE (资产整体)</el-checkbox>
              </el-checkbox-group>
            </el-form-item>
            <el-form-item label="必含市场(AND)">
              <el-checkbox-group v-model="editing.trigger.required_markets">
                <el-checkbox value="KRW">KRW</el-checkbox>
                <el-checkbox value="USDT">USDT</el-checkbox>
                <el-checkbox value="BTC">BTC</el-checkbox>
              </el-checkbox-group>
            </el-form-item>
            <el-form-item label="允许额外市场">
              <el-switch v-model="editing.trigger.allow_extra_markets" />
            </el-form-item>
            <el-form-item label="允许状态">
              <el-checkbox-group v-model="editing.trigger.allowed_event_status">
                <el-checkbox value="CREATED">CREATED (官方新公告)</el-checkbox>
                <el-checkbox value="FIRST_SEEN">FIRST_SEEN (EQN/Bithumb首见)</el-checkbox>
              </el-checkbox-group>
            </el-form-item>
            <el-form-item label="允许消息源(空=全部)">
              <el-checkbox-group v-model="editing.trigger.allowed_sources">
                <el-checkbox value="upbit_ws">Upbit WS</el-checkbox>
                <el-checkbox value="binance_ws">币安公告 WS</el-checkbox>
                <el-checkbox value="bithumb_rest">Bithumb REST</el-checkbox>
                <el-checkbox value="eqn_ws">EQN WS</el-checkbox>
                <el-checkbox value="eqn_rest">EQN REST</el-checkbox>
              </el-checkbox-group>
            </el-form-item>
            <el-form-item label="公告过期拦截(秒)">
              <el-input-number v-model="editing.trigger.max_news_age_seconds" :min="0" :max="600" />
            </el-form-item>
          </el-tab-pane>

          <!-- Tab 2: 开仓执行 -->
          <el-tab-pane label="2. 开仓执行" name="exec">
            <el-form-item label="开仓方向">
              <el-radio-group v-model="editing.execution.direction">
                <el-radio-button value="LONG">做多</el-radio-button>
                <el-radio-button value="SHORT">做空</el-radio-button>
                <el-radio-button value="AUTO">自动(按事件)</el-radio-button>
              </el-radio-group>
            </el-form-item>
            <el-form-item label="保证金金额(USDT)">
              <el-input v-model="editing.execution.margin_usdt" type="number" />
              <div class="text-muted" style="font-size: 12px; margin-top: 4px">
                预计合约名义仓位 = <b>{{ estimatedNotional }} USDT</b>（保证金 × 杠杆）
              </div>
            </el-form-item>
            <el-form-item label="杠杆倍数">
              <el-input-number v-model="editing.execution.leverage" :min="1" :max="50" />
            </el-form-item>
            <el-form-item label="保证金模式">
              <el-radio-group v-model="editing.execution.margin_type">
                <el-radio-button value="CROSSED">全仓</el-radio-button>
                <el-radio-button value="ISOLATED">逐仓</el-radio-button>
              </el-radio-group>
            </el-form-item>
            <el-form-item label="无合约降级现货">
              <el-switch
                v-model="editing.execution.fallback_to_spot"
                :disabled="editing.execution.direction === 'SHORT'"
              />
              <span class="text-muted" style="font-size: 12px; margin-left: 10px">
                {{ editing.execution.direction === 'SHORT' ? '做空不支持普通现货降级' : '无USDT永续合约时降级买USDT现货' }}
              </span>
            </el-form-item>
            <el-form-item label="降级现货金额(U)" v-if="editing.execution.fallback_to_spot && editing.execution.direction !== 'SHORT'">
              <el-input v-model="editing.execution.spot_amount_usdt" type="number" />
            </el-form-item>
            <el-form-item label="开仓单类型">
              <el-radio-group v-model="editing.execution.order_type">
                <el-radio-button value="IOC">保护限价 (IOC)</el-radio-button>
                <el-radio-button value="MARKET">市价单 (MARKET)</el-radio-button>
              </el-radio-group>
            </el-form-item>
            <el-form-item label="最大允许滑点(%)">
              <el-input
                v-model="editing.execution.max_slippage_pct"
                type="number"
                :disabled="editing.execution.order_type === 'MARKET'"
              />
              <div
                v-if="editing.execution.order_type === 'MARKET'"
                class="text-muted"
                style="font-size: 12px; margin-top: 4px"
              >
                市价单不限滑点，优先按币安盘口深度吃满成交（不会触发 -4016 限价上限拒单）
              </div>
            </el-form-item>

            <!-- 防追涨跌拦截内嵌组合卡片 -->
            <div class="chase-guard-group">
              <div class="chase-guard-header">
                <span class="chase-guard-icon">🛡</span>
                <span>防追涨跌拦截（组合条件）</span>
              </div>
              <div class="chase-guard-grid">
                <div class="chase-guard-field">
                  <span class="chase-guard-label">回看窗口 (秒)</span>
                  <el-input-number
                    v-model="editing.execution.chase_window_sec"
                    :min="0"
                    :max="90"
                    style="width: 148px"
                  />
                </div>
                <div class="chase-guard-field">
                  <span class="chase-guard-label">最大允许波动 (%)</span>
                  <el-input
                    v-model="editing.execution.max_chase_pct"
                    type="number"
                    style="flex: 1"
                  />
                </div>
              </div>
              <div class="chase-guard-preview">
                {{ chaseGuardPreview }}
              </div>
            </div>
          </el-tab-pane>

          <!-- Tab 3: 分批止盈与退出 (方案一：价格变动比例) -->
          <el-tab-pane label="3. 分批止盈与退出" name="exit">
            <el-alert type="info" :closable="false" style="margin-bottom: 12px">
              口径已锁定为【方案一：价格变动比例】（合约与现货统一），平仓比例之和必须等于 100%。
            </el-alert>
            <div style="display: flex; justify-content: space-between; align-items: center; margin-bottom: 8px">
              <span>当前比例合计：<b :class="tierSum === 100 ? 'text-green' : 'text-red'">{{ tierSum }}%</b></span>
              <el-button size="small" @click="addTier">+ 增加一档</el-button>
            </div>
            <el-table :data="editing.take_profit_tiers" size="small" style="margin-bottom: 14px">
              <el-table-column label="档位" width="60">
                <template #default="{ $index }">#{{ $index + 1 }}</template>
              </el-table-column>
              <el-table-column label="价格变动盈利 (%)">
                <template #default="{ row }">
                  <el-input v-model="row.profit_pct" type="number" size="small" />
                </template>
              </el-table-column>
              <el-table-column label="卖出/平仓比例 (%)">
                <template #default="{ row }">
                  <el-input v-model="row.close_pct" type="number" size="small" />
                </template>
              </el-table-column>
              <el-table-column label="删" width="60">
                <template #default="{ $index }">
                  <el-button link type="danger" @click="editing.take_profit_tiers.splice($index, 1)">移除</el-button>
                </template>
              </el-table-column>
            </el-table>

            <el-form-item label="固定止损(%，0关)">
              <el-input v-model="editing.exit.stop_loss_pct" type="number" />
            </el-form-item>
            <el-form-item label="移动止盈回撤(%，0关)">
              <el-input v-model="editing.exit.trailing_callback_pct" type="number" />
            </el-form-item>
            <el-form-item label="超时强平(秒，0关)">
              <el-input-number v-model="editing.exit.max_hold_seconds" :min="0" :max="86400" />
            </el-form-item>
          </el-tab-pane>

          <!-- Tab 4: 策略风控 -->
          <el-tab-pane label="4. 策略风控" name="risk">
            <el-form-item label="同币种冷却(秒)">
              <el-input-number v-model="editing.risk.cooldown_seconds" :min="0" :max="86400" />
            </el-form-item>
            <el-form-item label="策略白名单(逗号分)">
              <el-input v-model="whitelistText" placeholder="留空表示不限制，例如：BTC,ETH,SOL" />
            </el-form-item>
            <el-form-item label="策略黑名单(逗号分)">
              <el-input v-model="blacklistText" placeholder="例如：LUNA,USTC" />
            </el-form-item>
          </el-tab-pane>
        </el-tabs>
      </el-form>

      <template #footer>
        <el-button @click="drawerVisible = false">取消</el-button>
        <el-button type="primary" @click="saveDrawer">保存策略</el-button>
      </template>
    </el-dialog>
  </div>
</template>

<script setup lang="ts">
import { computed, onMounted, ref, watch } from 'vue'
import { ElMessage, ElMessageBox } from 'element-plus'
import api from '@/api/client'
import { useDashboardStore } from '@/stores/dashboard'

const store = useDashboardStore()
const strategies = ref<any[]>([])
const drawerVisible = ref(false)
const activeTab = ref('trigger')
const editing = ref<any>(emptyStrategy())
const whitelistText = ref('')
const blacklistText = ref('')

function emptyStrategy() {
  return {
    id: '',
    name: '',
    enabled: false,
    priority: 30,
    trigger: {
      venue: 'UPBIT',
      event_type: 'LISTING',
      market_scopes: ['SPOT'],
      target_types: ['SPOT_PAIR', 'ASSET_WIDE'],
      required_markets: ['KRW'],
      allow_extra_markets: true,
      allowed_event_status: ['CREATED', 'FIRST_SEEN'],
      allowed_sources: [],
      max_news_age_seconds: 30
    },
    execution: {
      direction: 'LONG',
      margin_usdt: '100',
      leverage: 3,
      margin_type: 'CROSSED',
      fallback_to_spot: true,
      spot_amount_usdt: '100',
      order_type: 'IOC',
      max_slippage_pct: '2.0',
      chase_window_sec: 10,
      max_chase_pct: '10.0'
    },
    take_profit_tiers: [
      { profit_pct: '20', close_pct: '50' },
      { profit_pct: '50', close_pct: '50' }
    ],
    exit: {
      stop_loss_pct: '5.0',
      trailing_callback_pct: '0',
      max_hold_seconds: 180
    },
    risk: {
      cooldown_seconds: 120,
      whitelist_assets: [],
      blacklist_assets: []
    }
  }
}

const estimatedNotional = computed(() => {
  const m = Number(editing.value.execution.margin_usdt || 0)
  const l = Number(editing.value.execution.leverage || 1)
  return (m * l).toFixed(2)
})

const chaseGuardPreview = computed(() => {
  const win = Number(editing.value.execution.chase_window_sec || 0)
  const pct = Number(editing.value.execution.max_chase_pct || 0)
  if (win <= 0 || pct <= 0) {
    return '规则预览：已关闭防追涨跌拦截（回看窗口或最大波动为 0）'
  }
  return `规则预览：开仓前若过去 ${win} 秒内涨跌幅超过 ${editing.value.execution.max_chase_pct}%，自动放弃开仓`
})

const tierSum = computed(() => {
  return editing.value.take_profit_tiers.reduce((acc: number, t: any) => acc + Number(t.close_pct || 0), 0)
})

async function load() {
  const { data } = await api.get('/strategies')
  strategies.value = data
}

onMounted(load)
watch(() => store.strategySeq, () => {
  if (!drawerVisible.value) load()
})

function openCreate() {
  editing.value = emptyStrategy()
  whitelistText.value = ''
  blacklistText.value = ''
  activeTab.value = 'trigger'
  drawerVisible.value = true
}

function openEdit(row: any) {
  editing.value = JSON.parse(JSON.stringify(row))
  if (!editing.value.execution.order_type) {
    editing.value.execution.order_type = 'IOC'
  }
  whitelistText.value = (row.risk?.whitelist_assets || []).join(',')
  blacklistText.value = (row.risk?.blacklist_assets || []).join(',')
  activeTab.value = 'trigger'
  drawerVisible.value = true
}

function addTier() {
  editing.value.take_profit_tiers.push({ profit_pct: '60', close_pct: '0' })
}

async function quickSave(row: any) {
  try {
    await api.put(`/strategies/${row.id}`, row)
    ElMessage.success(`策略 [${row.name}] 已${row.enabled ? '开启' : '关闭'}`)
    await load()
  } catch (err: any) {
    ElMessage.error(err.response?.data?.error || '保存失败')
    await load()
  }
}

async function saveDrawer() {
  if (tierSum.value !== 100) {
    ElMessage.error(`分批止盈比例之和必须等于 100%，当前为 ${tierSum.value}%`)
    return
  }
  editing.value.risk.whitelist_assets = whitelistText.value.split(',').map((s) => s.trim().toUpperCase()).filter(Boolean)
  editing.value.risk.blacklist_assets = blacklistText.value.split(',').map((s) => s.trim().toUpperCase()).filter(Boolean)
  // 自动同步 target_types 与所选产品范围一致
  const scopes: string[] = editing.value.trigger.market_scopes || []
  const tt = new Set<string>()
  if (scopes.includes('SPOT')) { tt.add('SPOT_PAIR'); tt.add('ASSET_WIDE') }
  if (scopes.includes('FUTURES')) { tt.add('FUTURES_CONTRACT') }
  if (scopes.includes('ASSET_WIDE')) { tt.add('ASSET_WIDE') }
  editing.value.trigger.target_types = Array.from(tt)
  try {
    await api.post('/strategies', editing.value)
    ElMessage.success('策略已保存并热更新')
    drawerVisible.value = false
    await load()
  } catch (err: any) {
    ElMessage.error(err.response?.data?.error || '保存失败')
  }
}

async function removeStrategy(row: any) {
  await ElMessageBox.confirm(`确定删除策略 [${row.name}] 吗？`, '确认删除', { type: 'warning' })
  await api.delete(`/strategies/${row.id}`)
  ElMessage.success('已删除')
  await load()
}
</script>

<style scoped>
.head-bar {
  display: flex;
  justify-content: space-between;
  align-items: center;
}
</style>
