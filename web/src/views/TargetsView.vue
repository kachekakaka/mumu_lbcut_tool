<script setup lang="ts">
import { computed, onMounted, onUnmounted, reactive, ref, watch } from 'vue'
import { useRoute, useRouter } from 'vue-router'
import { ElMessage, ElMessageBox } from 'element-plus'
import { api } from '../api'
import type { CaptureQuality, Instance, Target } from '../api/types'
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
const defaultQuality = ref<CaptureQuality>('720p')
const savingDefaultQuality = ref(false)
const addOpen = ref(false)
const companionSettingsOpen = ref(false)
const companionItemsOpen = ref(false)
const companionItemsTarget = ref<Target | null>(null)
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
    defaultQuality.value = res.default_quality
  } catch {
    // 清晰度配置读取失败不影响主播列表展示
  }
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

async function changeDefaultQuality(event: Event) {
  const select = event.target as HTMLSelectElement
  const next = select.value as CaptureQuality
  if (next !== '720p' && next !== '1080p') {
    select.value = defaultQuality.value
    return
  }
  if (next === defaultQuality.value) return
  savingDefaultQuality.value = true
  try {
    const saved = await api.saveCaptureQuality(next)
    defaultQuality.value = saved.default_quality
    ElMessage.success(`已切换全局默认录制清晰度为 ${captureQualityLabel(saved.default_quality)}（仅对下次开录／续录生效）`)
    void refreshNow()
  } catch (err) {
    select.value = defaultQuality.value
    ElMessage.error(err instanceof Error ? err.message : '保存默认清晰度失败')
  } finally {
    savingDefaultQuality.value = false
  }
}

function changeTargetQuality(t: Target, event: Event) {
  const select = event.target as HTMLSelectElement
  const raw = select.value
  const current = t.simulator_quality_override ?? ''
  select.value = current
  const next: CaptureQuality | null = raw === '720p' || raw === '1080p' ? raw : null
  if (next === (t.simulator_quality_override ?? null)) return
  const desc = next ? `设置模拟器清晰度为 ${captureQualityLabel(next)}` : `恢复模拟器清晰度跟随全局(${captureQualityLabel(defaultQuality.value)})`
  ops.start('update', t.id, `${desc}：${name(t)}`, (key) => api.setSimulatorQuality(t.id, next, key))
  if (t.active_job_status === 'starting' || t.active_job_status === 'running') {
    ElMessage.info('清晰度修改仅对下次开录或续录生效，不打断当前正在录制的场次')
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
  companionItemsTarget.value = t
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
      <el-tooltip
        content="全局默认模拟器录制清晰度（720P：1280/4M，1080P：1920/8M）；仅对下次开录或续录生效，不打断当前在录；需模拟器本身分辨率不低于 1080P 才能录出原生 1080P"
        placement="top"
      >
        <label class="quality-toolbar-control">
          <span class="muted">默认清晰度</span>
          <select
            class="compact-select"
            aria-label="全局默认清晰度"
            :disabled="!canControl || savingDefaultQuality"
            :value="defaultQuality"
            @change="changeDefaultQuality($event)"
          >
            <option value="720p">720P</option>
            <option value="1080p">1080P</option>
          </select>
        </label>
      </el-tooltip>
    </div>
    <el-table :data="items" :row-class-name="rowClass" row-key="id" size="small" stripe empty-text="暂无主播">
      <el-table-column label="昵称" min-width="120">
        <template #default="{ row }">{{ name(row) }}</template>
      </el-table-column>
      <el-table-column prop="raw" label="地址" min-width="160" show-overflow-tooltip />
      <el-table-column label="开播状态" min-width="130">
        <template #default="{ row }">
          <el-tag :type="trustedStatusType(row.trusted_status)" size="small">{{ trustedStatusLabel(row.trusted_status) }}</el-tag>
          <div v-if="row.confirmed_at" class="muted">确认于 {{ fmtTime(row.confirmed_at) }}</div>
          <div v-else-if="row.observed_at" class="muted">最近查询 {{ fmtTime(row.observed_at) }}</div>
        </template>
      </el-table-column>
      <el-table-column label="自动录制" width="84">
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
      <el-table-column label="模拟器" width="104">
        <template #default="{ row }">
          <el-switch
            :model-value="row.simulator_enabled ?? true"
            :loading="ops.busy(row.id, 'update')"
            :disabled="!canControl"
            aria-label="模拟器录制"
            :before-change="() => toggleSimulator(row)"
          />
          <div v-if="bypassOnly && (row.simulator_enabled ?? true)" class="muted companion-sub">
            未装 MuMu，已跳过
          </div>
        </template>
      </el-table-column>
      <el-table-column label="优先级" width="90">
        <template #default="{ row }">
          <select
            class="compact-select"
            aria-label="优先级"
            :disabled="!canControl || ops.busy(row.id, 'update')"
            :value="String(row.priority ?? 2)"
            @change="changePriority(row, ($event.target as HTMLSelectElement).value)"
          >
            <option v-for="(label, key) in PRIORITY_LABELS" :key="key" :value="key">{{ label }}</option>
          </select>
        </template>
      </el-table-column>
      <el-table-column label="绑定模拟器" min-width="155">
        <template #default="{ row }">
          <select
            class="compact-select wide-select"
            aria-label="绑定模拟器"
            :disabled="!canControl || ops.busy(row.id, 'update')"
            :value="row.bound_vmindex === null || row.bound_vmindex === undefined ? '' : String(row.bound_vmindex)"
            @focus="loadInstances"
            @change="changeBoundVm(row, $event)"
          >
            <option value="">自动分配</option>
            <option v-for="opt in instanceOptionsFor(row)" :key="opt.value" :value="opt.value">{{ opt.label }}</option>
          </select>
        </template>
      </el-table-column>
      <el-table-column label="清晰度" width="132">
        <template #default="{ row }">
          <el-tooltip
            content="仅对下次开录或续录生效，不打断当前在录；需模拟器本身分辨率不低于 1080P 才能录出原生 1080P"
            placement="top"
          >
            <select
              class="compact-select"
              aria-label="模拟器清晰度"
              :disabled="!canControl || ops.busy(row.id, 'update')"
              :value="row.simulator_quality_override ?? ''"
              @change="changeTargetQuality(row, $event)"
            >
              <option value="">跟随全局({{ captureQualityLabel(defaultQuality) }})</option>
              <option value="720p">720P</option>
              <option value="1080p">1080P</option>
            </select>
          </el-tooltip>
        </template>
      </el-table-column>
      <el-table-column label="伴随采集" width="142">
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
      <el-table-column label="原始流录制" min-width="207">
        <template #default="{ row }">
          <OriginStreamSettings :target="row" :writable="canControl" @saved="refreshNow" />
        </template>
      </el-table-column>
      <el-table-column label="当前任务" min-width="135">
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
          <span v-else>—</span>
        </template>
      </el-table-column>
      <el-table-column label="提示" min-width="220">
        <template #default="{ row }">
          <div v-for="(n, i) in notices(row)" :key="i"><el-tag :type="n.type" size="small" class="wrap-tag">{{ n.text }}</el-tag></div>
          <span v-if="!notices(row).length">—</span>
        </template>
      </el-table-column>
      <el-table-column label="操作" :min-width="onLocalConsole() ? 360 : 290" :fixed="mobile ? false : 'right'">
        <template #default="{ row }">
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
        </template>
      </el-table-column>
    </el-table>
    <el-pagination v-model:current-page="page" v-model:page-size="size" :total="total" :page-sizes="PAGE_SIZES" layout="total, sizes, prev, pager, next" small />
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
