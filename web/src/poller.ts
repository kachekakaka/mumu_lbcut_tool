import { computed, onMounted, onUnmounted, reactive, ref } from 'vue'
import { api } from './api'
import { ApiError, isDisconnect } from './api/client'
import type { SystemInfo } from './api/types'
import { errorCodeLabel } from './labels'

export type Loader = () => Promise<void>

export const connection = reactive({
  ok: null as boolean | null,
  lastSuccessAt: null as number | null,
  system: null as SystemInfo | null,
})
export const pageError = ref('')
/** 每轮成功刷新后递增，供页面内的附属区域（如活跃任务详情）跟随刷新。 */
export const tick = ref(0)
/** 仅在控制操作或上传变更完成后递增，供已停刷的历史视图按需补刷一次。 */
export const actionTick = ref(0)

const VISIBLE_MS = 2000

let loader: Loader | null = null
let running = false
let rerun = false
let timer: ReturnType<typeof setTimeout> | null = null
let started = false

export function errorText(error: unknown): string {
  if (error instanceof ApiError) {
    const label = errorCodeLabel(error.code)
    return error.message && error.message !== label ? `${label}（${error.message}）` : label
  }
  return String(error)
}

async function runOnce() {
  const results = await Promise.allSettled([api.system(), loader ? loader() : Promise.resolve()])
  const [system, page] = results
  if (system.status === 'fulfilled') connection.system = system.value
  const failures = results.filter((r): r is PromiseRejectedResult => r.status === 'rejected').map((r) => r.reason)
  if (failures.some(isDisconnect)) {
    connection.ok = false
    return
  }
  connection.ok = true
  connection.lastSuccessAt = Date.now() / 1000
  pageError.value = page.status === 'rejected' ? errorText(page.reason) : ''
  tick.value++
}

function schedule() {
  if (timer) {
    clearTimeout(timer)
    timer = null
  }
  // T152：标签页切后台后完全暂停周期轮询，切回前台时再立即单次补刷并恢复 2s 节拍。
  if (document.hidden) return
  timer = setTimeout(() => void refreshNow(), VISIBLE_MS)
}

/** 立即刷新；上一轮未完成时不叠加请求，结束后再补一轮。 */
export async function refreshNow(): Promise<void> {
  if (running) {
    rerun = true
    return
  }
  running = true
  if (timer) clearTimeout(timer)
  try {
    do {
      rerun = false
      await runOnce()
    } while (rerun)
  } finally {
    running = false
    if (started) schedule()
  }
}

/** 控制操作或变更完成后触发：立即刷新主列表并通知已停刷的历史区域局部补刷一次。 */
export async function notifyAction(): Promise<void> {
  await refreshNow()
  actionTick.value++
}

function onVisibilityChange() {
  if (document.hidden) {
    if (timer) {
      clearTimeout(timer)
      timer = null
    }
    return
  }
  if (started) void refreshNow()
}

export function startPolling() {
  if (started) return
  started = true
  document.addEventListener('visibilitychange', onVisibilityChange)
  void refreshNow()
}

export function stopPolling() {
  started = false
  rerun = false
  if (timer) clearTimeout(timer)
  timer = null
  document.removeEventListener('visibilitychange', onVisibilityChange)
}

/** 注册当前页面的数据读取；同一时间只有一个页面读取在轮询中。 */
export function usePageLoader(fn: Loader) {
  onMounted(() => {
    loader = fn
    pageError.value = ''
    void refreshNow()
  })
  onUnmounted(() => {
    if (loader === fn) loader = null
  })
}

/** 只有连接正常且调度服务在运行时才允许提交操作。 */
export const canControl = computed(
  () => connection.ok === true && connection.system?.service_state === 'running' && connection.system.scheduler_running === true,
)
