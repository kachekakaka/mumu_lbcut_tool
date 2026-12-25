<script setup lang="ts">
import { computed, onMounted, onUnmounted, reactive, ref, watch } from 'vue'
import { useRoute, useRouter } from 'vue-router'
import { ElMessage, ElMessageBox } from 'element-plus'
import { api } from '../api'
import type { CaptureResolution, Instance, Target, TargetCaptureOverridePatch } from '../api/types'
import { fmtClock, fmtTime } from '../format'
import {
  captureQualityLabel, COMPANION_TERMINAL_STATES, companionStateLabel, companionStateType, jobStatusLabel, jobStatusType,
  ORIGIN_ACTIVE_STATES, originStateLabel, originStateType, PRIORITY_LABELS, priorityLabel, reasonLabel,
  TRUSTED_STATUS, trustedStatusLabel, trustedStatusType,
} from '../labels'
import { boolParam, PAGE_SIZES, usePager } from '../pager'
import { canControl, connection, refreshNow, usePageLoader } from '../poller'
import { ops } from '../operations'
import { useMobile } from '../mobile'
import AddTargetsDialog from '../components/AddTargetsDialog.vue'
import CompanionItemsDialog from '../components/CompanionItemsDialog.vue'
import CompanionSettingsDialog from '../components/CompanionSettingsDialog.vue'
import type { CompanionItems } from '../api/companion'
import SessionPostingDialog from '../components/SessionPostingDialog.vue'
import OriginStreamSettings from '../components/OriginStreamSettings.vue'
import HelpTip from '../components/HelpTip.vue'
import { onLocalConsole } from '../api/segmentUploads'

const route = useRoute()
const mobile = useMobile()
const router = useRouter()
const filters = reactive({
  q: '',
  trusted_status: '',
  auto_record: '',
  has_notice: route.query.notice === 'true' ? 'true' : '',
})
const focus = computed(() => String(route.query.focus ?? ''))
const items = ref<Target[]>([])
const instances = ref<Instance[]>([])
const defaultResolution = ref<CaptureResolution>('720p')
const defaultBitrate = ref('2M')
const defaultMaxFps = ref(30)
const bitratePresets = ref<string[]>(['2M', '3M', '4M', '6M', '8M'])
const fpsPresets = ref<number[]>([30, 60])
const defaultCaptureOpen = ref(false)
const defaultCaptureDraft = reactive<{ resolution: CaptureResolution; bitrate: string; maxFps: string | number }>({
  resolution: '720p',
  bitrate: '2M',
  maxFps: '30',
})
const savingDefaultQuality = ref(false)
const addOpen = ref(false)
const companionSettingsOpen = ref(false)
const companionItemsOpen = ref(false)
const companionItemsTargetId = ref<string | null>(null)
const companionItemsTarget = computed(() => items.value.find((i) => i.id === companionItemsTargetId.value) ?? null)
const simSettingsOpen = ref(false)
const simSettingsTargetId = ref<string | null>(null)
const simSettingsTarget = computed(() => items.value.find((i) => i.id === simSettingsTargetId.value) ?? null)
const simCaptureDraft = reactive<{ resolution: '' | CaptureResolution; bitrate: string; fps: string | number }>({
  resolution: '',
  bitrate: '',
  fps: '',
})
const credentialOverride = ref<'unconfigured' | 'valid' | 'invalid' | null>(null)
const companionCredentialState = computed<'unconfigured' | 'valid' | 'invalid'>(
  () => credentialOverride.value ?? connection.system?.companion_credential_state ?? 'unconfigured',
)
const bypassOnly = computed(() => connection.system?.mumu_mode === 'bypass_only')
const postingOpen = ref(false)
const postingTarget = ref<Target>()
const rebindDialog = reactive<{ open: boolean; target: Target | null; nextVm: number | null }>({
  open: false,
  target: null,
  nextVm: null,
})
const callbackOwner = Symbol('targets')
onUnmounted(() => ops.detachOwner(callbackOwner))
const { page, size, total, query, fit } = usePager()
let loadingInstances = false

async function loadInstances() {
  if (loadingInstances) return
  loadingInstances = true
  try {
    const instPage = await api.instances({ limit: 200, offset: 0 })
    instances.value = instPage.items
  } catch {
    // 实例列表读取失败不影响主播列表展示
  } finally {
    loadingInstances = false
  }
}

async function loadCaptureQuality() {
  try {
    const res = await api.captureQuality()
    defaultResolution.value = res.default_resolution
    defaultBitrate.value = res.default_bitrate
    defaultMaxFps.value = res.default_max_fps
    if (Array.isArray(res.bitrate_presets) && res.bitrate_presets.length > 0) {
      bitratePresets.value = res.bitrate_presets
    }
    if (Array.isArray(res.fps_presets) && res.fps_presets.length > 0) {
      fpsPresets.value = res.fps_presets
    }
  } catch {
    // 录制参数配置读取失败不影响主播列表展示
  }
}

function normalizeBitrateText(raw: string): string | null {
  const cleaned = raw.trim()
  const match = /^(\d+(?:\.\d+)?)\s*([KkMm])$/.exec(cleaned)
  if (!match) return null
  const numStr = match[1]
  const unit = match[2].toUpperCase()
  let kbps: number
  if (unit === 'M') {
    const parts = numStr.split('.')
    if (parts[1] && parts[1].length > 3) return null
    const scaled = Number(parts[0]) * 1000 + Number((parts[1] ?? '').padEnd(3, '0'))
    kbps = scaled
  } else {
    if (numStr.includes('.')) return null
    kbps = Number(numStr)
  }
  if (!Number.isInteger(kbps) || kbps < 500 || kbps > 20000) return null
  return kbps % 1000 === 0 ? `${kbps / 1000}M` : `${kbps}K`
}

function parseFpsText(raw: string | number | null | undefined): number | null {
  const cleaned = String(raw ?? '').trim()
  if (!/^\d+$/.test(cleaned)) return null
  const val = Number(cleaned)
  if (!Number.isInteger(val) || val < 15 || val > 60) return null
  return val
}

function openDefaultCaptureDialog() {
  defaultCaptureDraft.resolution = defaultResolution.value
  defaultCaptureDraft.bitrate = defaultBitrate.value
  defaultCaptureDraft.maxFps = String(defaultMaxFps.value)
  defaultCaptureOpen.value = true
}

onMounted(() => {
  void loadInstances()
  void loadCaptureQuality()
})

watch(() => connection.system?.companion_credential_state, (next) => {
  if (next) credentialOverride.value = null
})

usePageLoader(async () => {
  const p = await api.targets({
    ...query(),
    q: filters.q.trim() || undefined,
    trusted_status: filters.trusted_status || undefined,
    auto_record: boolParam(filters.auto_record),
    has_notice: boolParam(filters.has_notice),
  })
  items.value = p.items
  fit(p)
})
watch(filters, () => {
  page.value = 1
  void refreshNow()
}, { deep: true })

const name = (t: Target) => t.nickname || t.raw
const rowClass = ({ row }: { row: Target }) => (focus.value && row.id === focus.value ? 'focus-row' : '')

function hasActiveOrigin(t: Target): boolean {
  return Boolean(t.origin_stream && ORIGIN_ACTIVE_STATES.has(t.origin_stream.state))
}

function hasActiveCompanion(t: Target): boolean {
  return Boolean(t.companion_state && !COMPANION_TERMINAL_STATES.has(t.companion_state))
}

function canStopSession(t: Target): boolean {
  if (!canControl.value || !t.recording_intent || !t.session_key) return false
  if (t.trusted_status === 'live' || t.trusted_status === 'unknown') return true
  if (t.active_job_id || t.is_retrying) return true
  if (hasActiveOrigin(t)) return true
  if (hasActiveCompanion(t)) return true
  return false
}

function notices(t: Target): { type: 'warning' | 'danger' | 'info'; text: string }[] {
  const list: { type: 'warning' | 'danger' | 'info'; text: string }[] = []
  if (t.suppressed) list.push({ type: 'info', text: '本场已抑制，不再自动开录' })
  if (t.needs_fix_reason) list.push({ type: 'danger', text: `需要修正：${reasonLabel(t.needs_fix_reason)}` })
  if (t.bound_vmindex !== null && t.bound_vmindex !== undefined) {
    if (t.bound_instance_status === 'not_discovered') {
      list.push({ type: 'warning', text: `绑定实例 #${t.bound_vmindex} 未发现，已暂停分配` })
    } else if (t.bound_instance_status === 'disabled') {
      list.push({ type: 'warning', text: `绑定实例 #${t.bound_vmindex} 未启用，不会自动开机或换机` })
    } else if (t.bound_instance_status === 'reconcile') {
      list.push({ type: 'danger', text: `绑定实例 #${t.bound_vmindex} 待对账` })
    }
  }
  if (t.active_job_status === 'pending' && t.active_job_error_reason?.code === 'bound_instance_busy') {
    list.push({ type: 'info', text: reasonLabel(t.active_job_error_reason) })
  }
  if (t.is_retrying) {
    const now = connection.system?.server_time ?? Date.now() / 1000
    const next = t.retry_at > now ? `下次 ${fmtClock(t.retry_at)}` : '等待重试'
    const reason = t.last_failure_reason ? `；${reasonLabel(t.last_failure_reason)}` : ''
    list.push({ type: 'warning', text: `失败重试中：第 ${t.attempts} 次，${next}${reason}` })
  }
  return list
}

function instanceOptionsFor(t: Target): { value: string; label: string }[] {
  const list = instances.value.map((inst) => ({
    value: String(inst.vmindex),
    label: `${inst.name || `模拟器-${inst.vmindex}`} (#${inst.vmindex})${inst.enabled ? '' : '（未启用）'}`,
  }))
  if (t.bound_vmindex !== null && t.bound_vmindex !== undefined && !instances.value.some((i) => i.vmindex === t.bound_vmindex)) {
    const fallback = t.bound_instance_name ? `${t.bound_instance_name} (#${t.bound_vmindex}，未发现)` : `#${t.bound_vmindex}（未发现）`
    list.push({ value: String(t.bound_vmindex), label: fallback })
  }
  return list
}

function simulatorSummary(t: Target): string {
  const pri = priorityLabel(t.priority ?? 2)
  const effRes = captureQualityLabel(t.effective_simulator_resolution ?? t.simulator_resolution_override ?? defaultResolution.value)
  const effBr = t.effective_simulator_bitrate ?? t.simulator_bitrate_override ?? defaultBitrate.value
  const effFps = t.effective_simulator_fps ?? t.simulator_fps_override ?? defaultMaxFps.value
  const hasOverride = Boolean(
    t.simulator_resolution_override || t.simulator_bitrate_override || t.simulator_fps_override !== null && t.simulator_fps_override !== undefined,
  )
  const capSummary = hasOverride ? `${effRes}/${effBr}/${effFps}fps` : `跟随(${effRes}/${effBr}/${effFps}fps)`
  let bound = '自动分配'
  if (t.bound_vmindex !== null && t.bound_vmindex !== undefined) {
    const matched = instances.value.find((i) => i.vmindex === t.bound_vmindex)
    const instName = matched?.name || t.bound_instance_name
    const base = instName ? `${instName} (#${t.bound_vmindex})` : `#${t.bound_vmindex}`
    if (t.bound_instance_status === 'not_discovered') bound = `${base} 未发现`
    else if (t.bound_instance_status === 'disabled') bound = `${base} 未启用`
    else bound = base
  }
  return `优先级:${pri} · ${capSummary} · ${bound}`
}

function syncSimCaptureDraft(t: Target) {
  simCaptureDraft.resolution = t.simulator_resolution_override ?? ''
  simCaptureDraft.bitrate = t.simulator_bitrate_override ?? ''
  simCaptureDraft.fps = t.simulator_fps_override !== null && t.simulator_fps_override !== undefined
    ? String(t.simulator_fps_override)
    : ''
}

function openSimSettings(t: Target) {
  simSettingsTargetId.value = t.id
  syncSimCaptureDraft(t)
  simSettingsOpen.value = true
  void loadInstances()
}

function record(t: Target) {
  const sim = t.simulator_enabled ?? true
  if (bypassOnly.value && !t.origin_stream_enabled && !t.companion_enabled) {
    ElMessage.warning('本机未安装 MuMu，请先开启原始流录制或伴随采集后再开录')
    return
  }
  if (!sim && !t.origin_stream_enabled && !t.companion_enabled) {
    ElMessage.warning('请先至少开启模拟器录制、原始流录制或伴随采集中的一项')
    return
  }
  const targetId = t.id
  ops.start('record', targetId, `立即开录：${name(t)}`, (key) => api.record(targetId, key), (op) => {
    const result = op.command?.result
    if (op.state === 'succeeded' && result?.outcome === 'existing' && result.job_id && route.path === '/targets') {
      void router.push({ path: '/jobs', query: { job: String(result.job_id) } })
    }
  }, callbackOwner)
  ElMessage.info('已提交开录，后端会重新确认开播')
}

function toggleAuto(t: Target) {
  const next = !t.auto_record
  ops.start('update', t.id, `${next ? '开启' : '关闭'}自动录制：${name(t)}`, (key) => api.setAutoRecord(t.id, next, key))
  if (!next) ElMessage.info('关闭自动录制不会停止已开始的本场，下一场生效；如需结束本场，请点“停止本场”')
  return false
}

function toggleSimulator(t: Target) {
  const next = !(t.simulator_enabled ?? true)
  ops.start('update', t.id, `${next ? '开启' : '关闭'}模拟器录制：${name(t)}`, (key) => api.setSimulatorEnabled(t.id, next, key))
  if (!next) ElMessage.info('已请求关闭模拟器录制，若本场正在录制模拟器将立即平滑停止，原始流和伴随不受影响')
  return false
}

function changePriority(t: Target, value: string) {
  const next = Number(value)
  if (!Number.isInteger(next) || next === (t.priority ?? 2)) return
  ops.start('update', t.id, `设置优先级为${priorityLabel(next)}：${name(t)}`, (key) => api.setPriority(t.id, next, key))
}

function submitBoundVm(t: Target, nextVm: number | null, interruptCurrent: boolean) {
  const desc = nextVm === null ? '恢复自动分配实例' : `绑定模拟器 #${nextVm}${interruptCurrent ? '（立即切换）' : ''}`
  ops.start('update', t.id, `${desc}：${name(t)}`, (key) => api.setBoundVmindex(t.id, nextVm, interruptCurrent, key))
}

async function saveDefaultCaptureSettings() {
  const normalizedBr = normalizeBitrateText(defaultCaptureDraft.bitrate)
  if (!normalizedBr) {
    ElMessage.warning('码率格式须如 2M、2.5M 或 1500K（范围 500K～20M）')
    return
  }
  const parsedFps = parseFpsText(defaultCaptureDraft.maxFps)
  if (parsedFps === null) {
    ElMessage.warning('帧率上限须为 15～60 的整数')
    return
  }
  savingDefaultQuality.value = true
  try {
    const saved = await api.saveCaptureQuality({
      default_resolution: defaultCaptureDraft.resolution,
      default_bitrate: normalizedBr,
      default_max_fps: parsedFps,
    })
    defaultResolution.value = saved.default_resolution
    defaultBitrate.value = saved.default_bitrate
    defaultMaxFps.value = saved.default_max_fps
    defaultCaptureOpen.value = false
    ElMessage.success(
      `已保存全局默认录屏参数为 ${captureQualityLabel(saved.default_resolution)} · ${saved.default_bitrate} · ${saved.default_max_fps}fps（仅对下次开录／续录生效）`,
    )
    void refreshNow()
  } catch (err) {
    ElMessage.error(err instanceof Error ? err.message : '保存全局默认录屏参数失败')
  } finally {
    savingDefaultQuality.value = false
  }
}

function saveTargetCaptureSettings(t: Target) {
  const nextRes: CaptureResolution | null = simCaptureDraft.resolution === '720p' || simCaptureDraft.resolution === '1080p'
    ? simCaptureDraft.resolution
    : null
  const brTrimmed = simCaptureDraft.bitrate.trim()
  let nextBr: string | null = null
  if (brTrimmed !== '') {
    nextBr = normalizeBitrateText(brTrimmed)
    if (!nextBr) {
      ElMessage.warning('码率格式须如 2M、2.5M 或 1500K（范围 500K～20M），留空表示跟随全局')
      return
    }
  }
  const fpsTrimmed = String(simCaptureDraft.fps ?? '').trim()
  let nextFps: number | null = null
  if (fpsTrimmed !== '') {
    nextFps = parseFpsText(fpsTrimmed)
    if (nextFps === null) {
      ElMessage.warning('帧率上限须为 15～60 的整数，留空表示跟随全局')
      return
    }
  }

  const patch: TargetCaptureOverridePatch = {}
  if (nextRes !== (t.simulator_resolution_override ?? null)) patch.simulator_resolution_override = nextRes
  if (nextBr !== (t.simulator_bitrate_override ?? null)) patch.simulator_bitrate_override = nextBr
  if (nextFps !== (t.simulator_fps_override ?? null)) patch.simulator_fps_override = nextFps
  if (Object.keys(patch).length === 0) {
    ElMessage.info('录屏参数未变化')
    return
  }

  const summary = `${nextRes ? captureQualityLabel(nextRes) : `跟随(${captureQualityLabel(defaultResolution.value)})`} / ${nextBr ?? `跟随(${defaultBitrate.value})`} / ${nextFps !== null ? `${nextFps}fps` : `跟随(${defaultMaxFps.value}fps)`}`
  ops.start('update', t.id, `更新模拟器录屏参数(${summary})：${name(t)}`, (key) => api.setSimulatorCaptureSettings(t.id, patch, key))
  simSettingsOpen.value = false
  if (t.active_job_status === 'starting' || t.active_job_status === 'running') {
    ElMessage.info('录屏参数修改仅对下次开录或续录生效，不打断当前正在录制的场次')
  }
}

function changeBoundVm(t: Target, event: Event) {
  const select = event.target as HTMLSelectElement
  const raw = select.value
  const current = t.bound_vmindex === null || t.bound_vmindex === undefined ? '' : String(t.bound_vmindex)
  select.value = current
  const nextVm = raw === '' ? null : Number(raw)
  if (nextVm === (t.bound_vmindex ?? null)) return

  const isRecording = t.active_job_status === 'starting' || t.active_job_status === 'running'
  if (isRecording && nextVm !== null && t.active_job_vmindex !== nextVm) {
    rebindDialog.target = t
    rebindDialog.nextVm = nextVm
    rebindDialog.open = true
    return
  }
  submitBoundVm(t, nextVm, false)
}

function closeRebindDialog() {
  rebindDialog.open = false
  rebindDialog.target = null
  rebindDialog.nextVm = null
}

function confirmRebind(interruptCurrent: boolean) {
  const target = rebindDialog.target
  const nextVm = rebindDialog.nextVm
  closeRebindDialog()
  if (!target || nextVm === null) return
  submitBoundVm(target, nextVm, interruptCurrent)
}

function openCompanionItems(t: Target) {
  companionItemsTargetId.value = t.id
  companionItemsOpen.value = true
}

function saveCompanionItems(payload: { target: Target; override: CompanionItems | null }) {
  const { target, override } = payload
  const desc = override ? '自定义伴随采集项' : '恢复伴随采集项跟随全局'
  ops.start('update', target.id, `${desc}：${name(target)}`, (key) => api.setCompanionItems(target.id, override, key))
}

function toggleCompanion(t: Target) {
  const next = !t.companion_enabled
  ops.start('update', t.id, `${next ? '开启' : '关闭'}伴随采集：${name(t)}`, (key) => api.setCompanionEnabled(t.id, next, key))
  const needsLogin = t.companion_needs_login !== false
  if (next && needsLogin && companionCredentialState.value !== 'valid') {
    const tip = onLocalConsole()
      ? '已保存伴随采集开关；当前网页采集凭据未就绪，礼物与千钻榜将暂走纯游客降级保底，可点击右上角“伴随与合场设置”配置凭据'
      : '已保存伴随采集开关；当前网页采集凭据未就绪，礼物与千钻榜将暂走纯游客降级保底，可在录制机本机配置凭据'
    ElMessage.warning(tip)
  }
  return false
}

async function stopSession(t: Target) {
  // 固定使用点击时看到的场次；确认期间换场由后端拒绝，不自动换成新场次重发。
  const session = t.session_key
  if (!session) return
  try {
    await ElMessageBox.confirm(
      `确认停止「${name(t)}」本场录制？将平滑停止本场模拟器、原始流与伴随采集，且本场不再自动续录（长期开关不变）。`,
      '停止本场',
      { type: 'warning', confirmButtonText: '停止本场', cancelButtonText: '取消' },
    )
  } catch {
    return
  }
  ops.start('stop_target', t.id, `停止本场：${name(t)}`, (key) => api.stopTarget(t.id, session, key))
}

function openPosting(t: Target) {
  postingTarget.value = t
  postingOpen.value = true
}

async function remove(t: Target) {
  try {
    await ElMessageBox.confirm(
      `确认删除主播「${name(t)}」？正在录制的任务会平滑停止，录像保留。`,
      '删除主播',
      { type: 'warning', confirmButtonText: '删除', cancelButtonText: '取消' },
    )
  } catch {
    return
  }
  ops.start('remove', t.id, `删除主播：${name(t)}`, (key) => api.removeTarget(t.id, key))
}
</script>

<template>
  <div>
    <div class="toolbar">
      <el-input v-model="filters.q" placeholder="搜索昵称或地址" clearable size="small" style="width: 180px" />
      <el-select v-model="filters.trusted_status" placeholder="开播状态" clearable size="small" style="width: 110px">
        <el-option v-for="(label, key) in TRUSTED_STATUS" :key="key" :label="label" :value="key" />
      </el-select>
      <el-select v-model="filters.auto_record" placeholder="自动录制" clearable size="small" style="width: 110px">
        <el-option label="自动录制开" value="true" />
        <el-option label="自动录制关" value="false" />
      </el-select>
      <el-select v-model="filters.has_notice" placeholder="提示" clearable size="small" style="width: 100px">
        <el-option label="有提示" value="true" />
        <el-option label="无提示" value="false" />
      </el-select>
      <el-button type="primary" size="small" :disabled="!canControl" @click="addOpen = true">新增主播</el-button>
      <el-button size="small" @click="companionSettingsOpen = true">伴随与合场设置</el-button>
      <span class="quality-toolbar-control">
        <el-button
          size="small"
          aria-label="全局默认录屏参数"
          :disabled="!canControl || savingDefaultQuality"
          @click="openDefaultCaptureDialog"
        >
          默认录屏：{{ captureQualityLabel(defaultResolution) }} · {{ defaultBitrate }} · {{ defaultMaxFps }}fps
        </el-button>
        <HelpTip content="全局默认模拟器录制分辨率、码率与帧率上限；仅对下次开录或续录生效，不打断当前在录；需模拟器本身分辨率不低于 1080P 才能录出原生 1080P。" />
      </span>
    </div>
    <el-table :data="items" :row-class-name="rowClass" row-key="id" size="small" stripe empty-text="暂无主播">
      <el-table-column label="主播" min-width="125">
        <template #default="{ row }">
          <div class="target-name-cell" :title="name(row)">{{ name(row) }}</div>
          <div class="muted companion-sub sim-summary" :title="row.raw">{{ row.raw }}</div>
        </template>
      </el-table-column>
      <el-table-column label="开播状态" width="104">
        <template #default="{ row }">
          <el-tag :type="trustedStatusType(row.trusted_status)" size="small">{{ trustedStatusLabel(row.trusted_status) }}</el-tag>
          <div v-if="row.confirmed_at" class="muted companion-sub">确认 {{ fmtTime(row.confirmed_at) }}</div>
          <div v-else-if="row.observed_at" class="muted companion-sub">查询 {{ fmtTime(row.observed_at) }}</div>
        </template>
      </el-table-column>
      <el-table-column label="自动录制" width="70">
        <template #default="{ row }">
          <el-switch
            :model-value="row.auto_record"
            :loading="ops.busy(row.id, 'update')"
            :disabled="!canControl"
            aria-label="自动录制"
            :before-change="() => toggleAuto(row)"
          />
        </template>
      </el-table-column>
      <el-table-column label="模拟器" min-width="170">
        <template #default="{ row }">
          <div class="companion-cell">
            <el-switch
              :model-value="row.simulator_enabled ?? true"
              :loading="ops.busy(row.id, 'update')"
              :disabled="!canControl"
              aria-label="模拟器录制"
              :before-change="() => toggleSimulator(row)"
            />
            <el-button size="small" link type="primary" @click="openSimSettings(row)">设置</el-button>
          </div>
          <div class="muted companion-sub sim-summary" :title="simulatorSummary(row)">
            {{ simulatorSummary(row) }}
          </div>
          <div v-if="bypassOnly && (row.simulator_enabled ?? true)" class="muted companion-sub">
            未装 MuMu，已跳过
          </div>
        </template>
      </el-table-column>
      <el-table-column label="伴随采集" width="102">
        <template #default="{ row }">
          <div class="companion-cell">
            <el-switch
              :model-value="Boolean(row.companion_enabled)"
              :loading="ops.busy(row.id, 'update')"
              :disabled="!canControl"
              aria-label="伴随采集"
              :before-change="() => toggleCompanion(row)"
            />
            <el-button size="small" link type="primary" @click="openCompanionItems(row)">
              {{ row.companion_items_override ? '自定义' : '采集项' }}
            </el-button>
          </div>
          <div v-if="row.companion_enabled && row.companion_needs_login === false" class="muted companion-sub">
            纯游客免登录
          </div>
        </template>
      </el-table-column>
      <el-table-column label="原始流录制" min-width="158">
        <template #default="{ row }">
          <OriginStreamSettings :target="row" :writable="canControl" @saved="refreshNow" />
        </template>
      </el-table-column>
      <el-table-column label="任务与提示" min-width="136">
        <template #default="{ row }">
          <div v-if="row.active_job_id || hasActiveOrigin(row) || hasActiveCompanion(row)" class="active-task-tags">
            <router-link v-if="row.active_job_id" :to="{ path: '/jobs', query: { job: row.active_job_id } }">
              <el-tag :type="jobStatusType(row.active_job_status)" size="small">{{ jobStatusLabel(row.active_job_status) }}</el-tag>
            </router-link>
            <router-link
              v-if="hasActiveOrigin(row) && row.session_key"
              :to="{ path: '/jobs', query: { target_id: row.id, session_key: row.session_key } }"
            >
              <el-tag :type="originStateType(row.origin_stream?.state)" size="small">
                原始流·{{ originStateLabel(row.origin_stream?.state) }}
              </el-tag>
            </router-link>
            <router-link
              v-if="hasActiveCompanion(row) && row.session_key"
              :to="{ path: '/jobs', query: { target_id: row.id, session_key: row.session_key } }"
            >
              <el-tag :type="companionStateType(row.companion_state)" size="small">
                伴随·{{ companionStateLabel(row.companion_state) }}
              </el-tag>
            </router-link>
          </div>
          <div v-for="(n, i) in notices(row)" :key="i" class="notice-tag-row">
            <el-tag :type="n.type" size="small" class="wrap-tag">{{ n.text }}</el-tag>
          </div>
          <span v-if="!row.active_job_id && !hasActiveOrigin(row) && !hasActiveCompanion(row) && !notices(row).length">—</span>
        </template>
      </el-table-column>
      <el-table-column label="操作" :width="onLocalConsole() ? 222 : 184" :fixed="mobile ? false : 'right'">
        <template #default="{ row }">
          <div class="target-actions-grid">
            <el-tooltip content="后端会重新确认开播；已抑制或需要修正的主播同样可用" placement="top">
              <el-button size="small" :disabled="!canControl" :loading="ops.busy(row.id, 'record')" @click="record(row)">立即开录</el-button>
            </el-tooltip>
            <el-button
              size="small"
              type="warning"
              :disabled="!canStopSession(row)"
              :loading="ops.busy(row.id, 'stop_target')"
              @click="stopSession(row)"
            >
              停止本场
            </el-button>
            <router-link :to="{ path: '/rooms', query: { target_id: row.id } }" class="room-shortcut-link">
              <el-button size="small">房间数据</el-button>
            </router-link>
            <el-button v-if="onLocalConsole()" size="small" @click="openPosting(row)">自动投稿 / 网盘</el-button>
            <el-button size="small" type="danger" :disabled="!canControl" :loading="ops.busy(row.id, 'remove')" @click="remove(row)">删除</el-button>
          </div>
        </template>
      </el-table-column>
    </el-table>
    <el-pagination v-model:current-page="page" v-model:page-size="size" :total="total" :page-sizes="PAGE_SIZES" layout="total, sizes, prev, pager, next" size="small" />
    <p class="muted">“停止本场”在存在本场录制意图且主播在播／状态未确认、存在活跃或重试任务，或原始流／伴随尚未结束时可用；彻底下播且三路结束后自动置灰。</p>
    <AddTargetsDialog v-model="addOpen" />
    <CompanionItemsDialog
      v-model="companionItemsOpen"
      :target="companionItemsTarget"
      :writable="canControl"
      :busy="Boolean(companionItemsTarget && ops.busy(companionItemsTarget.id, 'update'))"
      @save="saveCompanionItems"
    />
    <CompanionSettingsDialog
      v-model="companionSettingsOpen"
      @updated="(status) => { credentialOverride = status.state; void refreshNow() }"
    />
    <SessionPostingDialog v-if="postingTarget" v-model="postingOpen" :target-id="postingTarget.id" :nickname="name(postingTarget)" />
    <el-dialog
      v-model="defaultCaptureOpen"
      title="全局默认模拟器录制参数"
      width="min(460px, 95vw)"
    >
      <el-form label-position="top">
        <el-form-item>
          <template #label>
            <span>分辨率</span>
            <HelpTip content="720P 对应长边 1280，1080P 对应长边 1920；需模拟器本身分辨率不低于 1080P 才能录出原生 1080P。" />
          </template>
          <select
            v-model="defaultCaptureDraft.resolution"
            class="compact-select dialog-select"
            aria-label="全局默认分辨率"
            :disabled="!canControl || savingDefaultQuality"
          >
            <option value="720p">720P (1280)</option>
            <option value="1080p">1080P (1920)</option>
          </select>
        </el-form-item>
        <el-form-item>
          <template #label>
            <span>视频码率</span>
            <HelpTip content="可直接点预设或手动输入（如 2M、2.5M、1500K，范围 500K～20M；小数兆会自动规范为整数 K）。" />
          </template>
          <div class="preset-chip-row">
            <button
              v-for="preset in bitratePresets"
              :key="preset"
              type="button"
              class="preset-chip"
              :class="{ active: normalizeBitrateText(defaultCaptureDraft.bitrate) === preset }"
              :disabled="!canControl || savingDefaultQuality"
              @click="defaultCaptureDraft.bitrate = preset"
            >
              {{ preset }}
            </button>
          </div>
          <input
            v-model="defaultCaptureDraft.bitrate"
            type="text"
            class="compact-input dialog-input"
            aria-label="全局默认码率"
            placeholder="如 2M、2.5M、1500K（500K～20M）"
            :disabled="!canControl || savingDefaultQuality"
          />
        </el-form-item>
        <el-form-item>
          <template #label>
            <span>帧率上限 (FPS)</span>
            <HelpTip content="通过 scrcpy --max-fps 限制采集帧率（范围 15～60）；抖音直播原生多为 30fps，默认 30 可避免 50fps 空耗码率。" />
          </template>
          <div class="preset-chip-row">
            <button
              v-for="fps in fpsPresets"
              :key="fps"
              type="button"
              class="preset-chip"
              :class="{ active: String(defaultCaptureDraft.maxFps ?? '').trim() === String(fps) }"
              :disabled="!canControl || savingDefaultQuality"
              @click="defaultCaptureDraft.maxFps = String(fps)"
            >
              {{ fps }}fps
            </button>
          </div>
          <input
            v-model="defaultCaptureDraft.maxFps"
            type="number"
            min="15"
            max="60"
            step="1"
            class="compact-input dialog-input"
            aria-label="全局默认帧率上限"
            placeholder="15～60，默认 30"
            :disabled="!canControl || savingDefaultQuality"
          />
        </el-form-item>
      </el-form>
      <template #footer>
        <el-button size="small" @click="defaultCaptureOpen = false">取消</el-button>
        <el-button type="primary" size="small" :loading="savingDefaultQuality" :disabled="!canControl" @click="saveDefaultCaptureSettings">
          保存默认参数
        </el-button>
      </template>
    </el-dialog>
    <el-dialog
      v-model="simSettingsOpen"
      :title="simSettingsTarget ? `模拟器录制设置 · ${name(simSettingsTarget)}` : '模拟器录制设置'"
      width="min(460px, 95vw)"
    >
      <el-form v-if="simSettingsTarget" label-position="top">
        <el-form-item label="优先级">
          <select
            class="compact-select dialog-select"
            aria-label="优先级"
            :disabled="!canControl || ops.busy(simSettingsTarget.id, 'update')"
            :value="String(simSettingsTarget.priority ?? 2)"
            @change="changePriority(simSettingsTarget, ($event.target as HTMLSelectElement).value)"
          >
            <option v-for="(label, key) in PRIORITY_LABELS" :key="key" :value="key">{{ label }}</option>
          </select>
        </el-form-item>
        <el-form-item label="绑定模拟器">
          <select
            class="compact-select dialog-select"
            aria-label="绑定模拟器"
            :disabled="!canControl || ops.busy(simSettingsTarget.id, 'update')"
            :value="simSettingsTarget.bound_vmindex === null || simSettingsTarget.bound_vmindex === undefined ? '' : String(simSettingsTarget.bound_vmindex)"
            @focus="loadInstances"
            @change="changeBoundVm(simSettingsTarget, $event)"
          >
            <option value="">自动分配</option>
            <option v-for="opt in instanceOptionsFor(simSettingsTarget)" :key="opt.value" :value="opt.value">{{ opt.label }}</option>
          </select>
        </el-form-item>
        <el-form-item>
          <template #label>
            <span>分辨率</span>
            <HelpTip content="仅对下次开录或续录生效，不打断当前在录；三项录屏参数均可单独跟随全局或自定义覆盖。" />
          </template>
          <select
            v-model="simCaptureDraft.resolution"
            class="compact-select dialog-select"
            aria-label="模拟器分辨率"
            :disabled="!canControl || ops.busy(simSettingsTarget.id, 'update')"
          >
            <option value="">跟随全局({{ captureQualityLabel(defaultResolution) }})</option>
            <option value="720p">720P (1280)</option>
            <option value="1080p">1080P (1920)</option>
          </select>
        </el-form-item>
        <el-form-item>
          <template #label>
            <span>视频码率</span>
            <HelpTip content="留空表示跟随全局；支持点预设或手动输入（如 2.5M、1500K，范围 500K～20M）。" />
          </template>
          <div class="preset-chip-row">
            <button
              type="button"
              class="preset-chip"
              :class="{ active: simCaptureDraft.bitrate.trim() === '' }"
              :disabled="!canControl || ops.busy(simSettingsTarget.id, 'update')"
              @click="simCaptureDraft.bitrate = ''"
            >
              跟随全局({{ defaultBitrate }})
            </button>
            <button
              v-for="preset in bitratePresets"
              :key="preset"
              type="button"
              class="preset-chip"
              :class="{ active: normalizeBitrateText(simCaptureDraft.bitrate) === preset }"
              :disabled="!canControl || ops.busy(simSettingsTarget.id, 'update')"
              @click="simCaptureDraft.bitrate = preset"
            >
              {{ preset }}
            </button>
          </div>
          <input
            v-model="simCaptureDraft.bitrate"
            type="text"
            class="compact-input dialog-input"
            aria-label="模拟器码率"
            :placeholder="`留空跟随全局 (${defaultBitrate})，如 2.5M、1500K`"
            :disabled="!canControl || ops.busy(simSettingsTarget.id, 'update')"
          />
        </el-form-item>
        <el-form-item>
          <template #label>
            <span>帧率上限 (FPS)</span>
            <HelpTip content="留空表示跟随全局；可点预设或手动输入 15～60 的整数。" />
          </template>
          <div class="preset-chip-row">
            <button
              type="button"
              class="preset-chip"
              :class="{ active: String(simCaptureDraft.fps ?? '').trim() === '' }"
              :disabled="!canControl || ops.busy(simSettingsTarget.id, 'update')"
              @click="simCaptureDraft.fps = ''"
            >
              跟随全局({{ defaultMaxFps }}fps)
            </button>
            <button
              v-for="fps in fpsPresets"
              :key="fps"
              type="button"
              class="preset-chip"
              :class="{ active: String(simCaptureDraft.fps ?? '').trim() === String(fps) }"
              :disabled="!canControl || ops.busy(simSettingsTarget.id, 'update')"
              @click="simCaptureDraft.fps = String(fps)"
            >
              {{ fps }}fps
            </button>
          </div>
          <input
            v-model="simCaptureDraft.fps"
            type="number"
            min="15"
            max="60"
            step="1"
            class="compact-input dialog-input"
            aria-label="模拟器帧率上限"
            :placeholder="`留空跟随全局 (${defaultMaxFps}fps)，范围 15～60`"
            :disabled="!canControl || ops.busy(simSettingsTarget.id, 'update')"
          />
        </el-form-item>
      </el-form>
      <template #footer>
        <el-button size="small" @click="simSettingsOpen = false">关闭</el-button>
        <el-button
          v-if="simSettingsTarget"
          type="primary"
          size="small"
          :disabled="!canControl || ops.busy(simSettingsTarget.id, 'update')"
          @click="saveTargetCaptureSettings(simSettingsTarget)"
        >
          保存录屏参数
        </el-button>
      </template>
    </el-dialog>
    <el-dialog v-model="rebindDialog.open" title="切换绑定模拟器" width="440px" @close="closeRebindDialog">
      <p v-if="rebindDialog.target">
        主播「{{ name(rebindDialog.target) }}」当前正在实例 #{{ rebindDialog.target.active_job_vmindex ?? '?' }} 录制中，是否立即平滑停止当前任务并切换到实例 #{{ rebindDialog.nextVm }} 续录？
      </p>
      <template #footer>
        <el-button @click="closeRebindDialog">取消</el-button>
        <el-button @click="confirmRebind(false)">下轮生效</el-button>
        <el-button type="primary" @click="confirmRebind(true)">立即平滑切换</el-button>
      </template>
    </el-dialog>
  </div>
</template>

<style scoped>
.compact-select {
  background: var(--el-bg-color);
  color: var(--el-text-color-regular);
  font: inherit;
  border: 1px solid var(--el-border-color);
  border-radius: 4px;
  height: 25px;
  padding: 0 4px;
}
.wide-select {
  max-width: 150px;
}
.dialog-select {
  width: 100%;
  height: 30px;
  padding: 0 8px;
}
.compact-input {
  background: var(--el-bg-color);
  color: var(--el-text-color-regular);
  font: inherit;
  border: 1px solid var(--el-border-color);
  border-radius: 4px;
  box-sizing: border-box;
}
.dialog-input {
  width: 100%;
  height: 30px;
  padding: 0 8px;
  margin-top: 6px;
}
.preset-chip-row {
  display: flex;
  flex-wrap: wrap;
  gap: 6px;
}
.preset-chip {
  padding: 2px 9px;
  border-radius: 999px;
  border: 1px solid var(--el-border-color);
  background: var(--el-bg-color);
  color: var(--el-text-color-regular);
  font-size: 12px;
  line-height: 20px;
  cursor: pointer;
}
.preset-chip:hover:not(:disabled) {
  border-color: var(--el-color-primary);
  color: var(--el-color-primary);
}
.preset-chip.active {
  border-color: var(--el-color-primary);
  background: var(--el-color-primary-light-9);
  color: var(--el-color-primary);
  font-weight: 600;
}
.preset-chip:disabled {
  opacity: 0.55;
  cursor: not-allowed;
}
.sim-summary {
  white-space: nowrap;
  overflow: hidden;
  text-overflow: ellipsis;
}
.target-name-cell {
  font-weight: 500;
  white-space: nowrap;
  overflow: hidden;
  text-overflow: ellipsis;
}
.notice-tag-row {
  margin-top: 3px;
}
.target-actions-grid {
  display: flex;
  flex-wrap: wrap;
  gap: 4px;
  align-items: center;
}
.target-actions-grid :deep(.el-button + .el-button) {
  margin-left: 0;
}
.target-actions-grid :deep(.el-button--small) {
  padding: 4px 8px;
}
.quality-toolbar-control {
  display: inline-flex;
  align-items: center;
  gap: 6px;
}
.active-task-tags {
  display: flex;
  flex-wrap: wrap;
  gap: 4px;
}
.companion-cell {
  display: flex;
  align-items: center;
  gap: 6px;
}
.companion-sub {
  font-size: 11px;
  line-height: 1.3;
  margin-top: 2px;
}
</style>
