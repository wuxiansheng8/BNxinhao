<template>
  <div class="liquid-card">
    <h3 style="margin: 0 0 14px">⚙ 全局设置</h3>

    <el-tabs v-model="activeTab">
      <!-- Tab 1: 多币安账户动态管理与信号源 -->
      <el-tab-pane label="1. API 密钥与信号源" name="api">
        <div class="acc-header">
          <div>
            <div style="font-weight: 700; font-size: 15px">🔑 币安实盘账户列表（支持单账户或多账户同时并发开单）</div>
            <div class="text-muted" style="font-size: 12px; margin-top: 2px">
              平时可只添加 1 个主账户运行；需要接入朋友或子账户跟单时点击右侧「+ 添加币安账户」，随时可独立停用或删除
            </div>
          </div>
          <el-button type="primary" @click="openAddAccount">＋ 添加币安账户</el-button>
        </div>

        <div v-if="binanceAccounts.length === 0" class="empty-acc-box">
          尚未添加任何币安实盘账户。点击右上角 <b>「＋ 添加币安账户」</b> 填入 API Key 后即可自动校验权限并热加载连接。
        </div>

        <div v-else class="acc-grid">
          <div v-for="acc in binanceAccounts" :key="acc.id" class="acc-card" :class="{ disabled: !acc.enabled }">
            <div class="acc-card-top">
              <div style="display: flex; align-items: center; gap: 8px; flex-wrap: wrap">
                <span style="font-weight: 800; font-size: 15px">{{ acc.name }}</span>
                <el-tag size="small" effect="plain">{{ acc.key_type }}</el-tag>
                <el-tag size="small" :type="acc.dual_side_position ? 'warning' : 'success'">
                  {{ acc.dual_side_position ? '双向持仓' : '单向持仓' }}
                </el-tag>
              </div>
              <div style="display: flex; align-items: center; gap: 8px">
                <el-switch
                  v-model="acc.enabled"
                  inline-prompt
                  active-text="启用"
                  inactive-text="停用"
                  @change="(val: any) => toggleAccount(acc, !!val)"
                />
              </div>
            </div>

            <div class="acc-key-row text-muted">
              <span>API Key: <code>{{ acc.api_key_mask || '—' }}</code></span>
              <span>
                保证金模式:
                <b style="color: var(--text-primary)">
                  {{ Number(acc.custom_margin_usdt) > 0 ? `独立固定 ${acc.custom_margin_usdt} U` : '跟随策略保证金' }}
                </b>
              </span>
            </div>

            <div class="acc-tags-row">
              <el-tag size="small" :type="acc.enable_futures ? 'success' : 'info'">
                合约 {{ acc.enable_futures ? '✅' : '未开' }}
              </el-tag>
              <el-tag size="small" :type="acc.enable_spot ? 'success' : 'info'">
                现货 {{ acc.enable_spot ? '✅' : '未开' }}
              </el-tag>
              <el-tag size="small" :type="acc.ip_restrict ? 'success' : 'warning'">
                {{ acc.ip_restrict ? 'IP白名单✅' : '未绑IP⚠' }}
              </el-tag>
              <el-tag size="small" type="success">提现已关✅</el-tag>
            </div>

            <div class="acc-metrics-row">
              <div>合约可用: <b>{{ acc.futures_usdt || '0.00' }} U</b></div>
              <div>现货可用: <b>{{ acc.spot_usdt || '0.00' }} U</b></div>
              <div>在途持仓: <b>{{ acc.open_positions_count || 0 }}</b></div>
            </div>

            <div class="acc-card-foot">
              <div class="ws-mini-status">
                <span class="mini-dot" :class="acc.futures_ws_connected ? 'on' : 'off'"></span>
                <span>合约WS</span>
                <span class="mini-dot" :class="acc.spot_ws_connected ? 'on' : 'off'" style="margin-left: 8px"></span>
                <span>现货WS</span>
              </div>
              <div>
                <el-button link type="primary" size="small" @click="openEditAccount(acc)">编辑</el-button>
                <el-button link type="danger" size="small" @click="removeAccount(acc)">删除</el-button>
              </div>
            </div>
          </div>
        </div>

        <el-divider />

        <div style="font-weight: 700; font-size: 14px; margin-bottom: 12px">📡 官方直连信号源与韩所多 IP 代理池（所有账户共享）</div>
        <el-form label-width="160px" style="max-width: 820px">
          <el-form-item label="启用信号源开关">
            <div style="display: flex; flex-wrap: wrap; gap: 16px">
              <el-checkbox v-model="apiForm.enable_binance_notice">币安官方公告 WS</el-checkbox>
              <el-checkbox v-model="apiForm.enable_upbit_notice">Upbit 官方 REST</el-checkbox>
              <el-checkbox v-model="apiForm.enable_bithumb_notice">Bithumb 官方 REST</el-checkbox>
            </div>
          </el-form-item>

          <el-form-item label="Upbit 单 IP 间隔(秒)">
            <div style="display: flex; align-items: center; gap: 12px; flex-wrap: wrap">
              <el-input-number
                v-model="apiForm.upbit_per_ip_interval_sec"
                :min="1"
                :max="60"
                :step="0.1"
                :precision="1"
                style="width: 145px"
              />
              <span class="text-muted" style="font-size: 12px">
                推荐 6.3~6.5s（防 429，可手动下压至 6.1s 观察日志）
                <template v-if="effectivePoolCount > 0">
                  · 当前 {{ effectivePoolCount }} 个 IP，预计合计每 <b>{{ (apiForm.upbit_per_ip_interval_sec / effectivePoolCount).toFixed(2) }}s</b> 轮询 1 次
                </template>
              </span>
            </div>
          </el-form-item>

          <el-form-item label="韩所代理池 (多行)">
            <div style="width: 100%">
              <el-input
                v-model="apiForm.kr_proxy_pool_text"
                type="textarea"
                :rows="5"
                :placeholder="apiMask.kr_proxy_pool_count > 0
                  ? `已加密保存 ${apiMask.kr_proxy_pool_count} 个代理节点（留空保存将保持不变；粘贴新列表将覆盖保存）\n每行一条：http://账号:密码@IP:端口 或 socks5://账号:密码@IP:端口`
                  : '每行一条代理，支持 http:// 或 socks5://（可带 #备注），Upbit 与 Bithumb 自动错峰共享：\nhttp://user:pass@1.2.3.4:8080\nsocks5://user:pass@5.6.7.8:1080'"
              />
              <div v-if="apiMask.kr_proxy_pool_count > 0" class="text-muted" style="font-size: 12px; margin-top: 6px; line-height: 1.6">
                已保存节点（{{ apiMask.kr_proxy_pool_count }} 个）：
                <span v-for="(m, idx) in (apiMask.kr_proxy_pool_masked || [])" :key="idx" style="margin-right: 10px; font-family: monospace">
                  #{{ idx + 1 }} {{ m }}
                </span>
              </div>
              <div class="text-muted" style="font-size: 12px; margin-top: 4px; line-height: 1.5">
                Upbit 列表发现无市场标题的多币上新时，自动换下一个空闲 IP 接力秒拉官方正文表格；触发 429 会在《日志》告警并自动冷却该节点。
              </div>
            </div>
          </el-form-item>

          <el-form-item>
            <div style="display: flex; gap: 10px; flex-wrap: wrap">
              <el-button type="primary" :loading="savingAPI" @click="saveSourcesAndProxyPool">保存信号源与代理池</el-button>
              <el-button :loading="testingProxyPool" @click="testProxyPool">一键检测代理池 (出口IP / Upbit / Bithumb)</el-button>
              <el-button v-if="apiMask.kr_proxy_pool_count > 0" type="danger" plain @click="clearProxyPool">清空代理池</el-button>
            </div>
          </el-form-item>

          <el-form-item v-if="proxyTestResults.length > 0" label="代理池检测结果">
            <el-table :data="proxyTestResults" size="small" border style="width: 100%">
              <el-table-column prop="index" label="#" width="46" align="center" />
              <el-table-column prop="masked" label="代理节点" min-width="180" show-overflow-tooltip />
              <el-table-column label="出口 IP" width="145">
                <template #default="{ row }">
                  <span v-if="row.exit_ip" style="font-family: monospace; font-weight: 600">{{ row.exit_ip }}</span>
                  <el-tag v-else size="small" type="danger">探测失败</el-tag>
                </template>
              </el-table-column>
              <el-table-column label="Upbit 检测" min-width="155">
                <template #default="{ row }">
                  <el-tag size="small" :type="row.upbit_ok ? 'success' : 'danger'">
                    {{ row.upbit_msg }}<template v-if="row.upbit_latency_ms > 0"> · {{ row.upbit_latency_ms }}ms</template>
                  </el-tag>
                </template>
              </el-table-column>
              <el-table-column label="Bithumb 检测" min-width="155">
                <template #default="{ row }">
                  <el-tag size="small" :type="row.bithumb_ok ? 'success' : 'danger'">
                    {{ row.bithumb_msg }}<template v-if="row.bithumb_latency_ms > 0"> · {{ row.bithumb_latency_ms }}ms</template>
                  </el-tag>
                </template>
              </el-table-column>
            </el-table>
          </el-form-item>
        </el-form>
      </el-tab-pane>

      <!-- Tab 2: 币安交易对与杠杆缓存 -->
      <el-tab-pane label="2. 交易对缓存(仅USDT)" name="symbols">
        <div style="display: flex; justify-content: space-between; align-items: center; margin-bottom: 12px">
          <div style="display: flex; gap: 12px; align-items: center">
            <el-input v-model="symSearch" placeholder="搜索币种或交易对如 PEPE" size="small" style="width: 220px" />
            <span class="text-muted" style="font-size: 12px">
              上次更新: {{ store.formatTime(symUpdatedMs) }} · 共 {{ filteredSymbols.length }} 个 USDT 交易对
            </span>
          </div>
          <el-button size="small" type="primary" :loading="refreshingSyms" @click="refreshSymbols">强制刷新缓存</el-button>
        </div>

        <el-table :data="filteredSymbols.slice(0, 100)" size="small" max-height="420">
          <el-table-column prop="base_asset" label="基础币种" width="110" />
          <el-table-column prop="symbol" label="币安交易对" width="150" />
          <el-table-column prop="market_type" label="市场" width="100" />
          <el-table-column prop="status" label="状态" width="100" />
          <el-table-column label="已同步杠杆/模式" width="140">
            <template #default="{ row }">
              {{ row.market_type === 'FUTURES' && row.config_synced ? `${row.current_leverage}x ${row.current_margin_type}` : '—' }}
            </template>
          </el-table-column>
          <el-table-column prop="tick_size" label="价格精度" width="110" />
          <el-table-column prop="step_size" label="数量步长" width="110" />
        </el-table>
      </el-tab-pane>

      <!-- Tab 3: Telegram 通知 -->
      <el-tab-pane label="3. Telegram 通知" name="tg">
        <el-form label-width="140px" style="max-width: 560px">
          <el-form-item label="启用 Telegram">
            <el-switch v-model="tgForm.enabled" />
          </el-form-item>
          <el-form-item label="Bot Token">
            <el-input v-model="tgForm.bot_token" :placeholder="tgMask.bot_token_mask || '填入 @BotFather Token'" />
          </el-form-item>
          <el-form-item label="Chat ID">
            <el-input v-model="tgForm.chat_id" placeholder="填入个人或群组 Chat ID" />
          </el-form-item>
          <el-form-item label="推送事件">
            <el-checkbox v-model="tgForm.notify_on_open">开仓成交</el-checkbox>
            <el-checkbox v-model="tgForm.notify_on_tp">分批止盈成交</el-checkbox>
            <el-checkbox v-model="tgForm.notify_on_close">全部平仓/止损</el-checkbox>
            <el-checkbox v-model="tgForm.notify_on_alert">异常与风控告警</el-checkbox>
          </el-form-item>
          <el-form-item>
            <el-button type="primary" @click="saveTG">保存配置</el-button>
            <el-button @click="testTG">发送测试消息</el-button>
          </el-form-item>
        </el-form>
      </el-tab-pane>

      <!-- Tab 4: FlashDuty 电话告警 -->
      <el-tab-pane label="4. FlashDuty 电话告警" name="fd">
        <el-alert type="info" :closable="false" style="margin-bottom: 14px; max-width: 640px">
          开启后每次实盘开仓将立即推送 Critical 触发电话通知，并在设定秒数（默认 25 秒）后自动用同一 alert_key 补发 Ok 恢复告警，避免后续电话被合并堵塞。
        </el-alert>
        <el-form label-width="155px" style="max-width: 600px">
          <el-form-item label="启用电话告警">
            <el-switch v-model="fdForm.enabled" />
          </el-form-item>
          <el-form-item label="Webhook 推送地址">
            <el-input v-model="fdForm.webhook_url" :placeholder="fdMask.webhook_url_mask || 'https://api.flashcat.cloud/api/v1/webhook/...'" />
          </el-form-item>
          <el-form-item label="自动恢复 Ok 延迟(秒)">
            <el-input-number v-model="fdForm.auto_resolve_sec" :min="5" :max="300" />
          </el-form-item>
          <el-form-item label="告警标题前缀">
            <el-input v-model="fdForm.title_prefix" />
          </el-form-item>
          <el-form-item>
            <el-button type="primary" @click="saveFD">保存配置</el-button>
            <el-button type="warning" @click="testFD">📞 发送测试电话告警</el-button>
          </el-form-item>
        </el-form>
      </el-tab-pane>

      <!-- Tab 5: 全局风控与安全 -->
      <el-tab-pane label="5. 全局风控与安全" name="risk">
        <el-form label-width="170px" style="max-width: 580px">
          <el-form-item label="每日最大亏损停机(U)">
            <el-input v-model="riskForm.max_daily_loss_usdt" type="number" />
          </el-form-item>
          <el-form-item label="单账户最大同时持仓数">
            <el-input-number v-model="riskForm.max_concurrent_positions" :min="1" :max="50" />
          </el-form-item>
          <el-form-item label="行情过期拦截阈值(ms)">
            <el-input-number v-model="riskForm.max_book_ticker_age_ms" :min="500" :max="60000" />
          </el-form-item>
          <el-form-item label="全局黑名单币种">
            <el-input v-model="globalBlacklistText" placeholder="逗号分隔，如 USDT,USDC,FDUSD" />
          </el-form-item>
          <el-form-item label="网页显示时区">
            <el-select v-model="riskForm.display_timezone" style="width: 100%">
              <el-option label="亚洲/上海 (UTC+8)" value="Asia/Shanghai" />
              <el-option label="亚洲/东京 (UTC+9)" value="Asia/Tokyo" />
              <el-option label="UTC 标准时间" value="UTC" />
            </el-select>
          </el-form-item>
          <el-form-item>
            <el-button type="primary" @click="saveRisk">保存全局风控</el-button>
          </el-form-item>

          <el-divider>修改网页登录密码</el-divider>
          <el-form-item label="当前密码">
            <el-input v-model="pwdForm.old_password" type="password" show-password />
          </el-form-item>
          <el-form-item label="新密码">
            <el-input v-model="pwdForm.new_password" type="password" show-password />
          </el-form-item>
          <el-form-item>
            <el-button type="warning" @click="changePwd">更新登录密码</el-button>
          </el-form-item>
        </el-form>
      </el-tab-pane>
    </el-tabs>

    <!-- 添加 / 编辑币安账户弹窗 -->
    <el-dialog
      v-model="accDialogVisible"
      :title="accForm.id ? `编辑币安账户 · ${accForm.name}` : '＋ 添加币安实盘账户'"
      width="560px"
      append-to-body
      destroy-on-close
    >
      <el-alert
        v-if="permReport"
        :type="permReport.enable_withdrawals ? 'error' : 'success'"
        show-icon
        style="margin-bottom: 14px"
      >
        <template #title>{{ permReport.message }}</template>
        <div style="font-size: 12px; margin-top: 4px">
          合约权限: {{ permReport.enable_futures ? '✅已开启' : '❌未开启' }} |
          现货权限: {{ permReport.enable_spot ? '✅已开启' : '❌未开启' }} |
          IP白名单: {{ permReport.ip_restrict ? '✅已绑定' : '⚠ 未绑定' }} |
          提现权限: {{ permReport.enable_withdrawals ? '🚨高危已开启(已阻止保存)' : '✅已关闭' }} |
          持仓模式: {{ permReport.dual_side_position ? '双向持仓' : '单向持仓' }}
        </div>
      </el-alert>

      <el-form label-width="145px">
        <el-form-item label="账户备注名称" required>
          <el-input v-model="accForm.name" placeholder="例如：主账户、朋友A、子账户1" />
        </el-form-item>
        <el-form-item label="启用实盘开单">
          <el-switch v-model="accForm.enabled" />
        </el-form-item>
        <el-form-item label="币安密钥类型">
          <el-radio-group v-model="accForm.key_type">
            <el-radio-button value="HMAC">HMAC (通用密钥)</el-radio-button>
            <el-radio-button value="ED25519">Ed25519 (支持WS预认证)</el-radio-button>
          </el-radio-group>
        </el-form-item>
        <el-form-item label="Binance API Key" :required="!accForm.id">
          <el-input
            v-model="accForm.api_key"
            :placeholder="accForm.id ? `${accForm.api_key_mask}（留空则保持原 Key 不变）` : '填入币安 API Key'"
          />
        </el-form-item>
        <el-form-item label="Secret / 私钥" :required="!accForm.id">
          <el-input
            v-model="accForm.api_secret"
            type="textarea"
            :rows="2"
            :placeholder="accForm.id ? '已加密保存（留空保持不变，如需更换请重新填入）' : '填入 HMAC Secret 或 Ed25519 PKCS#8 PEM 私钥'"
          />
        </el-form-item>
        <el-form-item label="独立保证金覆盖(U)">
          <el-input v-model="accForm.custom_margin_usdt" type="number" placeholder="0 表示跟随策略保证金" />
          <div class="text-muted" style="font-size: 11px; line-height: 1.4; margin-top: 4px">
            填 <b>0</b>（默认）表示按每条策略设置的保证金金额开单；若填大于 0（如 50），该账户触发任何策略时统一按此保证金金额开单（适合朋友账户不同资金规模跟单）。
          </div>
        </el-form-item>
      </el-form>

      <template #footer>
        <el-button @click="accDialogVisible = false">取消</el-button>
        <el-button type="primary" :loading="savingAcc" @click="submitAccount">检测权限并保存</el-button>
      </template>
    </el-dialog>
  </div>
</template>

<script setup lang="ts">
import { computed, onMounted, ref, watch } from 'vue'
import { ElMessage, ElMessageBox } from 'element-plus'
import api from '@/api/client'
import { useDashboardStore, type BinanceAccountStatus } from '@/stores/dashboard'

const store = useDashboardStore()
const activeTab = ref('api')
const savingAPI = ref(false)

const binanceAccounts = ref<BinanceAccountStatus[]>([])
const accDialogVisible = ref(false)
const savingAcc = ref(false)
const permReport = ref<any>(null)

const accForm = ref({
  id: '',
  name: '',
  enabled: true,
  key_type: 'HMAC',
  api_key: '',
  api_secret: '',
  api_key_mask: '',
  custom_margin_usdt: '0'
})

const apiMask = ref<any>({})
const testingProxyPool = ref(false)
const proxyTestResults = ref<any[]>([])
const apiForm = ref({
  kr_proxy_pool_text: '',
  upbit_per_ip_interval_sec: 6.3,
  enable_binance_notice: true,
  enable_upbit_notice: true,
  enable_bithumb_notice: true
})

const effectivePoolCount = computed(() => {
  const lines = apiForm.value.kr_proxy_pool_text
    .split(/\r?\n/)
    .map((s) => s.trim())
    .filter((s) => s && !s.startsWith('#'))
  if (lines.length > 0) return lines.length
  return Number(apiMask.value.kr_proxy_pool_count || 0)
})

const symbols = ref<any[]>([])
const symUpdatedMs = ref(0)
const symSearch = ref('')
const refreshingSyms = ref(false)

const tgMask = ref<any>({})
const tgForm = ref({
  enabled: false,
  bot_token: '',
  chat_id: '',
  notify_on_open: true,
  notify_on_tp: true,
  notify_on_close: true,
  notify_on_alert: true
})

const fdMask = ref<any>({})
const fdForm = ref({
  enabled: false,
  webhook_url: '',
  auto_resolve_sec: 25,
  title_prefix: '[信号狙击]'
})

const riskForm = ref<any>({
  max_daily_loss_usdt: '1000',
  max_concurrent_positions: 5,
  max_book_ticker_age_ms: 10000,
  display_timezone: 'Asia/Shanghai'
})
const globalBlacklistText = ref('')
const pwdForm = ref({ old_password: '', new_password: '' })

const filteredSymbols = computed(() => {
  const kw = symSearch.value.trim().toUpperCase()
  if (!kw) return symbols.value
  return symbols.value.filter((s) => s.symbol.includes(kw) || s.base_asset.includes(kw))
})

async function loadAll() {
  const { data } = await api.get('/settings')
  binanceAccounts.value = data.binance_accounts || []
  apiMask.value = data.api || {}
  apiForm.value.upbit_per_ip_interval_sec = Number(data.api?.upbit_per_ip_interval_sec || 6.3)
  apiForm.value.enable_binance_notice = !!data.api?.enable_binance_notice
  apiForm.value.enable_upbit_notice = !!data.api?.enable_upbit_notice
  apiForm.value.enable_bithumb_notice = !!data.api?.enable_bithumb_notice

  tgMask.value = data.telegram || {}
  tgForm.value.enabled = !!data.telegram?.enabled
  tgForm.value.chat_id = data.telegram?.chat_id || ''
  tgForm.value.notify_on_open = !!data.telegram?.notify_on_open
  tgForm.value.notify_on_tp = !!data.telegram?.notify_on_tp
  tgForm.value.notify_on_close = !!data.telegram?.notify_on_close
  tgForm.value.notify_on_alert = !!data.telegram?.notify_on_alert

  fdMask.value = data.flashduty || {}
  fdForm.value.enabled = !!data.flashduty?.enabled
  fdForm.value.auto_resolve_sec = data.flashduty?.auto_resolve_sec || 25
  fdForm.value.title_prefix = data.flashduty?.title_prefix || '[信号狙击]'

  riskForm.value = data.risk || riskForm.value
  globalBlacklistText.value = (data.risk?.global_blacklist_assets || []).join(',')

  const symResp = await api.get('/settings/symbols')
  symbols.value = symResp.data.items || []
  symUpdatedMs.value = symResp.data.updated_at_ms || 0
}

onMounted(loadAll)

watch(() => store.accountSeq, () => {
  if (store.accounts.length > 0 || binanceAccounts.value.length > 0) {
    binanceAccounts.value = store.accounts
  }
})

watch(() => store.symbolSeq, async () => {
  const symResp = await api.get('/settings/symbols')
  symbols.value = symResp.data.items || []
  symUpdatedMs.value = symResp.data.updated_at_ms || 0
})

function openAddAccount() {
  permReport.value = null
  accForm.value = {
    id: '',
    name: binanceAccounts.value.length === 0 ? '主账户' : `账户 ${binanceAccounts.value.length + 1}`,
    enabled: true,
    key_type: 'HMAC',
    api_key: '',
    api_secret: '',
    api_key_mask: '',
    custom_margin_usdt: '0'
  }
  accDialogVisible.value = true
}

function openEditAccount(acc: BinanceAccountStatus) {
  permReport.value = null
  accForm.value = {
    id: acc.id,
    name: acc.name,
    enabled: acc.enabled,
    key_type: acc.key_type || 'HMAC',
    api_key: '',
    api_secret: '',
    api_key_mask: acc.api_key_mask,
    custom_margin_usdt: String(acc.custom_margin_usdt || '0')
  }
  accDialogVisible.value = true
}

async function submitAccount() {
  savingAcc.value = true
  permReport.value = null
  try {
    const payload = {
      id: accForm.value.id,
      name: accForm.value.name,
      enabled: accForm.value.enabled,
      key_type: accForm.value.key_type,
      api_key: accForm.value.api_key,
      api_secret: accForm.value.api_secret,
      custom_margin_usdt: String(accForm.value.custom_margin_usdt || '0')
    }
    const { data } = accForm.value.id
      ? await api.put(`/settings/binance-accounts/${accForm.value.id}`, payload)
      : await api.post('/settings/binance-accounts', payload)
    permReport.value = data.report || null
    binanceAccounts.value = data.accounts || []
    ElMessage.success(`币安账户 [${payload.name || '新账户'}] 权限校验通过并已热加载`)
    accDialogVisible.value = false
  } catch (err: any) {
    if (err.response?.data?.report) {
      permReport.value = err.response.data.report
      ElMessageBox.alert(err.response.data.error, '🚨 高危安全拦截（禁止保存提现密钥）', { type: 'error' })
    } else {
      ElMessage.error(err.response?.data?.error || '校验或保存失败')
    }
  } finally {
    savingAcc.value = false
  }
}

async function toggleAccount(acc: BinanceAccountStatus, enabled: boolean) {
  try {
    const { data } = await api.put(`/settings/binance-accounts/${acc.id}/toggle`, { enabled })
    binanceAccounts.value = data.accounts || binanceAccounts.value
    ElMessage.success(`账户 [${acc.name}] 已${enabled ? '启用实盘跟单' : '停用新开仓'}`)
  } catch (err: any) {
    acc.enabled = !enabled
    ElMessage.error(err.response?.data?.error || '切换失败')
  }
}

async function removeAccount(acc: BinanceAccountStatus) {
  await ElMessageBox.confirm(
    `确认删除币安账户 [${acc.name}] (${acc.api_key_mask}) 吗？删除后将立即断开该账户交易连接。`,
    '删除账户确认',
    { type: 'warning', confirmButtonText: '确认删除', cancelButtonText: '取消' }
  )
  try {
    const { data } = await api.delete(`/settings/binance-accounts/${acc.id}`)
    binanceAccounts.value = data.accounts || []
    ElMessage.success(`已删除币安账户 [${acc.name}]`)
  } catch (err: any) {
    ElMessage.error(err.response?.data?.error || '删除失败')
  }
}

async function saveSourcesAndProxyPool() {
  savingAPI.value = true
  try {
    await api.post('/settings/api', apiForm.value)
    apiForm.value.kr_proxy_pool_text = ''
    ElMessage.success('信号源与韩所代理池配置已保存并热加载')
    loadAll()
  } catch (err: any) {
    ElMessage.error(err.response?.data?.error || '保存失败')
  } finally {
    savingAPI.value = false
  }
}

async function testProxyPool() {
  testingProxyPool.value = true
  try {
    const { data } = await api.post('/settings/proxy-pool/test', {
      kr_proxy_pool_text: apiForm.value.kr_proxy_pool_text
    })
    proxyTestResults.value = data.results || []
    const okCount = proxyTestResults.value.filter((r: any) => r.upbit_ok && r.bithumb_ok).length
    ElMessage.success(`检测完成：${okCount}/${proxyTestResults.value.length} 个节点 Upbit + Bithumb 均通过`)
  } catch (err: any) {
    ElMessage.error(err.response?.data?.error || '代理池检测失败')
  } finally {
    testingProxyPool.value = false
  }
}

async function clearProxyPool() {
  savingAPI.value = true
  try {
    await api.post('/settings/api', { ...apiForm.value, kr_proxy_pool_text: '', clear_kr_proxy_pool: true })
    apiForm.value.kr_proxy_pool_text = ''
    proxyTestResults.value = []
    ElMessage.success('已清空韩所代理池')
    loadAll()
  } catch (err: any) {
    ElMessage.error(err.response?.data?.error || '操作失败')
  } finally {
    savingAPI.value = false
  }
}

async function refreshSymbols() {
  refreshingSyms.value = true
  try {
    const { data } = await api.post('/settings/symbols/refresh')
    symbols.value = data.items || []
    symUpdatedMs.value = data.updated_at_ms || 0
    ElMessage.success('币安交易对缓存已刷新')
  } finally {
    refreshingSyms.value = false
  }
}

async function saveTG() {
  await api.post('/settings/telegram', tgForm.value)
  tgForm.value.bot_token = ''
  ElMessage.success('Telegram 配置已保存')
  loadAll()
}

async function testTG() {
  try {
    await api.post('/settings/telegram/test', tgForm.value)
    ElMessage.success('测试消息已发出，请查收 Telegram')
  } catch (err: any) {
    ElMessage.error(err.response?.data?.error || '测试失败')
  }
}

async function saveFD() {
  await api.post('/settings/flashduty', fdForm.value)
  fdForm.value.webhook_url = ''
  ElMessage.success('FlashDuty 配置已保存')
  loadAll()
}

async function testFD() {
  try {
    const { data } = await api.post('/settings/flashduty/test', fdForm.value)
    ElMessage.success(`已发送电话告警测试，将在 ${data.auto_resolve_sec} 秒后自动发 Ok 恢复`)
  } catch (err: any) {
    ElMessage.error(err.response?.data?.error || '测试失败')
  }
}

async function saveRisk() {
  riskForm.value.global_blacklist_assets = globalBlacklistText.value
    .split(',')
    .map((s) => s.trim().toUpperCase())
    .filter(Boolean)
  await api.post('/settings/risk', riskForm.value)
  ElMessage.success('全局风控设置已更新')
}

async function changePwd() {
  try {
    await api.post('/settings/password', pwdForm.value)
    pwdForm.value = { old_password: '', new_password: '' }
    ElMessage.success('登录密码修改成功')
  } catch (err: any) {
    ElMessage.error(err.response?.data?.error || '修改失败')
  }
}
</script>

<style scoped>
.acc-header {
  display: flex;
  justify-content: space-between;
  align-items: center;
  gap: 12px;
  flex-wrap: wrap;
  margin-bottom: 14px;
}
.empty-acc-box {
  padding: 24px 18px;
  border-radius: 14px;
  border: 1px dashed var(--glass-border);
  background: rgba(128, 128, 128, 0.06);
  text-align: center;
  font-size: 13px;
  color: var(--text-secondary);
}
.acc-grid {
  display: grid;
  grid-template-columns: repeat(auto-fill, minmax(340px, 1fr));
  gap: 14px;
}
.acc-card {
  padding: 14px 16px;
  border-radius: 14px;
  background: rgba(128, 128, 128, 0.08);
  border: 1px solid var(--glass-border);
  display: flex;
  flex-direction: column;
  gap: 10px;
  transition: opacity 0.2s ease;
}
.acc-card.disabled {
  opacity: 0.68;
}
.acc-card-top {
  display: flex;
  justify-content: space-between;
  align-items: center;
  gap: 8px;
}
.acc-key-row {
  display: flex;
  justify-content: space-between;
  flex-wrap: wrap;
  gap: 8px;
  font-size: 12px;
}
.acc-tags-row {
  display: flex;
  flex-wrap: wrap;
  gap: 6px;
}
.acc-metrics-row {
  display: flex;
  justify-content: space-between;
  flex-wrap: wrap;
  gap: 8px;
  font-size: 12px;
  padding: 8px 10px;
  border-radius: 10px;
  background: rgba(128, 128, 128, 0.08);
}
.acc-card-foot {
  display: flex;
  justify-content: space-between;
  align-items: center;
  padding-top: 4px;
  border-top: 1px solid var(--glass-border);
}
.ws-mini-status {
  display: flex;
  align-items: center;
  gap: 5px;
  font-size: 12px;
  color: var(--text-secondary);
}
.mini-dot {
  width: 8px;
  height: 8px;
  border-radius: 50%;
}
.mini-dot.on {
  background: var(--green);
  box-shadow: 0 0 6px var(--green);
}
.mini-dot.off {
  background: #64748b;
}
</style>
