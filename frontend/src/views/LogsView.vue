<template>
  <div class="liquid-card">
    <div style="display: flex; justify-content: space-between; align-items: center; flex-wrap: wrap; gap: 10px; margin-bottom: 14px">
      <div>
        <h3 style="margin: 0">📜 系统运行日志（最新在最上面 · 毫秒级全中文）</h3>
        <span class="text-muted" style="font-size: 12px">实时自动置顶追加，无需手动刷新；支持按级别/模块/关键字查询历史</span>
      </div>
      <div style="display: flex; gap: 8px; flex-wrap: wrap">
        <el-select v-model="level" clearable placeholder="级别" size="small" style="width: 95px" @change="fetchLogs">
          <el-option label="INFO" value="INFO" />
          <el-option label="WARN" value="WARN" />
          <el-option label="ERROR" value="ERROR" />
        </el-select>
        <el-select v-model="module" clearable placeholder="模块" size="small" style="width: 100px" @change="fetchLogs">
          <el-option v-for="m in ['公告', '策略', '风控', '下单', '成交', '交易', '告警', '系统']" :key="m" :label="m" :value="m" />
        </el-select>
        <el-input v-model="keyword" placeholder="搜索币种 / TraceID / 关键字" size="small" style="width: 210px" @keyup.enter="fetchLogs" />
        <el-button size="small" type="primary" @click="fetchLogs">查询历史</el-button>
      </div>
    </div>

    <el-table :data="displayLogs" size="small" style="width: 100%">
      <el-table-column label="精确时间" width="205">
        <template #default="{ row }">
          <span style="font-family: monospace; font-size: 12px">{{ store.formatTime(row.ts_ms, true) }}</span>
        </template>
      </el-table-column>
      <el-table-column label="级别" width="80">
        <template #default="{ row }">
          <el-tag size="small" :type="row.level === 'ERROR' ? 'danger' : row.level === 'WARN' ? 'warning' : 'success'">
            {{ row.level }}
          </el-tag>
        </template>
      </el-table-column>
      <el-table-column prop="module" label="模块" width="80" />
      <el-table-column prop="trace_id" label="链路ID" width="95">
        <template #default="{ row }">
          <span style="font-family: monospace">{{ row.trace_id || '—' }}</span>
        </template>
      </el-table-column>
      <el-table-column prop="message" label="详细中文内容" min-width="380" />
    </el-table>
  </div>
</template>

<script setup lang="ts">
import { computed, onMounted, ref } from 'vue'
import api from '@/api/client'
import { useDashboardStore } from '@/stores/dashboard'

const store = useDashboardStore()
const level = ref('')
const module = ref('')
const keyword = ref('')
const queriedLogs = ref<any[] | null>(null)

const displayLogs = computed(() => {
  // 无筛选条件时直接展示实时推送的内存置顶流，有筛选时展示历史检索结果
  if (!level.value && !module.value && !keyword.value && queriedLogs.value === null) {
    return store.logs
  }
  return queriedLogs.value || store.logs
})

async function fetchLogs() {
  if (!level.value && !module.value && !keyword.value) {
    queriedLogs.value = null
    return
  }
  const { data } = await api.get('/logs', {
    params: { level: level.value, module: module.value, keyword: keyword.value, limit: 200 }
  })
  queriedLogs.value = data.items || []
}

onMounted(() => {
  if (store.logs.length === 0) {
    api.get('/logs', { params: { limit: 100 } }).then(({ data }) => {
      if (data.items?.length) store.logs = data.items
    })
  }
})
</script>
