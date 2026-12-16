<script setup lang="ts">
import { computed, onMounted, onUnmounted, ref, watch } from 'vue'
import { onLocalConsole, PLATFORM_ORIGIN, request } from '../api/segmentUploads'
import { connection } from '../poller'

const props = withDefaults(defineProps<{
  page: 'overview' | 'accounts' | 'works' | 'tasks' | 'batches'
  taskId?: string; workId?: string; batchId?: string; compact?: boolean; active?: boolean
}>(), { active: true })
const emit = defineEmits<{ accountUpdated: [id: string]; taskUpdated: [id: string] }>()
const frame = ref<HTMLIFrameElement>()
const loading = ref(false)
const available = ref(false)
const checking = ref(false)
const frameKey = ref(0)
const url = ref('')
const error = ref('')
const retrying = ref(false)
const retryMessage = ref('')
const canRetryBackend = computed(() => !props.compact && connection.system?.upload_retry_available === true)
const local = onLocalConsole()
const validId = /^[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}$/
const protocol = 'upload-platform-embed'
let generation = 0
let ready = false
let deadline: ReturnType<typeof setTimeout> | undefined
let pendingTask: string | undefined

function sendTask(id: string) {
  frame.value?.contentWindow?.postMessage({
    protocol, version: 1, type: 'open-task', payload: { task_id: id },
  }, PLATFORM_ORIGIN)
}

async function retryBackend() {
  if (retrying.value) return
  retrying.value = true
  retryMessage.value = ''
  try {
    const result = await request<{ message: string }>('/retry', {}, 120000)
    retryMessage.value = result.message
    if (props.active) await open()
  } catch (cause) {
    // 本次启停回执可能指出部署冲突，停止使用旧页面。
    generation++
    clearTimeout(deadline)
    available.value = false
    ready = false
    loading.value = false
    checking.value = false
    error.value = cause instanceof Error ? cause.message : '上传后台启动失败'
  } finally {
    retrying.value = false
  }
}

async function open() {
  clearTimeout(deadline)
  const current = ++generation
  pendingTask = undefined
  error.value = ''
  if (!local) return
  if ((props.taskId && !validId.test(props.taskId)) ||
      (props.page === 'batches' && (!props.batchId || !validId.test(props.batchId)))) {
    available.value = false
    loading.value = false
    checking.value = false
    error.value = props.page === 'batches' ? '批次编号无效' : '任务编号无效'
    return
  }
  const reuseRequested = !props.compact && (props.page === 'overview' || !!props.taskId)
  // 已就绪的 iframe 按原部署编号发起请求，切回时在后台复核工作区绑定。
  loading.value = !(available.value && ready && reuseRequested)
  checking.value = true
  try {
    const query = new URLSearchParams({ page: props.page })
    if (props.taskId) query.set('task_id', props.taskId)
    if (props.workId) query.set('work_id', props.workId)
    if (props.batchId) query.set('batch_id', props.batchId)
    if (props.compact) query.set('compact', 'true')
    const panel = await request<{ deployment: string; path: string }>('/panel?' + query)
    if (current !== generation) return
    if (!validId.test(panel.deployment)) throw new Error('上传平台没有可核对的工作区绑定')
    const sameDeployment = available.value && new URL(url.value).searchParams.get('deployment') === panel.deployment
    const reuse = sameDeployment && reuseRequested
    checking.value = false
    if (reuse) {
      if (ready) {
        loading.value = false
        if (props.taskId) sendTask(props.taskId)
        return
      }
    } else {
      ready = false
      loading.value = true
      url.value = PLATFORM_ORIGIN + panel.path + '?deployment=' + encodeURIComponent(panel.deployment)
      frameKey.value++
      available.value = true
    }
    pendingTask = props.taskId
    deadline = setTimeout(() => {
      if (!ready && current === generation) {
        loading.value = false
        available.value = false
        error.value = '上传平台页面没有响应，请检查本机服务后重试'
      }
    }, 8000)
  } catch (cause) {
    if (current === generation) {
      available.value = false
      checking.value = false
      loading.value = false
      error.value = cause instanceof Error ? cause.message : '上传平台暂不可用'
    }
  }
}

function receive(event: MessageEvent) {
  if (!available.value || !frame.value || event.origin !== PLATFORM_ORIGIN || event.source !== frame.value.contentWindow) return
  const data = event.data
  if (!data || data.protocol !== protocol || data.version !== 1) return
  const payload = data.payload
  if (!payload || typeof payload !== 'object' || Array.isArray(payload)) return
  if (data.type === 'ready' && Object.keys(payload).length === 0) {
    ready = true
    clearTimeout(deadline)
    if (!checking.value) loading.value = false
    if (pendingTask) {
      sendTask(pendingTask)
      pendingTask = undefined
    }
  }
  if (!ready || !validId.test(typeof payload.id === 'string' ? payload.id : '')
    || typeof payload.status !== 'string' || !/^[A-Za-z0-9_]{1,48}$/.test(payload.status)
    || Object.keys(payload).length !== 2) return
  if (data.type === 'account-updated') emit('accountUpdated', payload.id)
  if (data.type === 'task-updated' && !props.compact) {
    emit('taskUpdated', payload.id)
  }
}

watch(() => [props.active, props.page, props.taskId, props.workId, props.batchId, props.compact], () => {
  if (props.active) void open()
  else generation++
})
onMounted(() => {
  window.addEventListener('message', receive)
  if (props.active) void open()
})
onUnmounted(() => {
  window.removeEventListener('message', receive)
  generation++
  clearTimeout(deadline)
})
</script>

<template>
  <el-alert v-if="!local" title="请在录制机打开 http://127.0.0.1:8000 使用上传平台" type="info" :closable="false" />
  <div v-else>
    <template v-if="canRetryBackend">
      <el-button class="reload" :loading="retrying" @click="retryBackend">重试上传后台</el-button>
      <span v-if="retrying || retryMessage" role="status">{{ retrying ? '正在检查并启动上传后台…' : retryMessage }}</span>
    </template>
    <el-alert v-if="error" :title="error" type="warning" :closable="false" show-icon />
    <el-button v-if="error" class="reload" :disabled="retrying" @click="open">重新连接</el-button>
    <p v-if="loading" role="status">正在连接上传平台…</p>
    <iframe v-if="available" v-show="!checking || !loading" :key="frameKey" ref="frame" :src="url" title="上传平台" class="platform-frame" referrerpolicy="no-referrer" />
  </div>
</template>

<style scoped>
.reload { margin-top: 12px; }
.platform-frame { width: 100%; height: calc(100vh - 160px); min-height: 400px; border: 0; }
</style>
