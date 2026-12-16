<template>
  <div class="login-wrap">
    <div class="liquid-card login-box">
      <div class="brand-badge">BNXINHAO · LIVE SNIPER</div>
      <h2>信号狙击机器人控制台</h2>
      <p class="text-muted">实盘高响应自动交易系统 · 请登录管理员账号</p>

      <el-form @submit.prevent="handleLogin" label-position="top">
        <el-form-item label="管理员账号">
          <el-input v-model="username" placeholder="请输入账号" size="large" />
        </el-form-item>
        <el-form-item label="登录密码">
          <el-input v-model="password" type="password" show-password placeholder="请输入密码" size="large" />
        </el-form-item>
        <el-button type="primary" size="large" native-type="submit" :loading="loading" style="width: 100%; margin-top: 8px">
          登录控制台
        </el-button>
      </el-form>
    </div>
  </div>
</template>

<script setup lang="ts">
import { ref } from 'vue'
import { useRouter } from 'vue-router'
import { ElMessage } from 'element-plus'
import api from '@/api/client'
import { useDashboardStore } from '@/stores/dashboard'

const router = useRouter()
const store = useDashboardStore()
const username = ref('admin')
const password = ref('')
const loading = ref(false)

async function handleLogin() {
  if (!username.value || !password.value) {
    ElMessage.warning('请输入账号和密码')
    return
  }
  loading.value = true
  try {
    const { data } = await api.post('/auth/login', {
      username: username.value,
      password: password.value
    })
    localStorage.setItem('bnx_token', data.token)
    store.connectWS()
    router.push('/dashboard')
  } catch (err: any) {
    ElMessage.error(err.response?.data?.error || '登录失败')
  } finally {
    loading.value = false
  }
}
</script>

<style scoped>
.login-wrap {
  min-height: 100vh;
  display: flex;
  align-items: center;
  justify-content: center;
  padding: 24px;
}
.login-box {
  width: 100%;
  max-width: 420px;
  padding: 34px 30px;
}
.brand-badge {
  display: inline-block;
  font-size: 11px;
  letter-spacing: 1.5px;
  padding: 4px 10px;
  border-radius: 999px;
  background: var(--accent-soft);
  color: var(--accent);
  font-weight: 700;
  margin-bottom: 12px;
}
h2 {
  margin: 0 0 6px;
  font-size: 22px;
}
p {
  margin: 0 0 22px;
  font-size: 13px;
}
</style>
