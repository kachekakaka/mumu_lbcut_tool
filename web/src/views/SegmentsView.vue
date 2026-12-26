<script setup lang="ts">
import { computed, nextTick, onMounted, onUnmounted, reactive, ref, watch } from 'vue'
import { useRoute } from 'vue-router'
import { ElMessage } from 'element-plus'
import { api } from '../api'
import type {
  OriginVolume, OriginVolumeGroup, Segment, SimulatorVolume, SimulatorVolumeGroup, Target,
} from '../api/types'
import {
  ORIGIN_VOLUME_STATE, originStateLabel, originStateType, originVolumeStateLabel, originVolumeStateType,
  reasonLabel, SIM_MERGE_STATE, SIM_VOLUME_STATE, simMergeStateLabel, simMergeStateType,
  simVolumeStateLabel, simVolumeStateType,
} from '../labels'
import { fmtClock, fmtDuration, fmtSize, fmtTime, shortId } from '../format'
import { boolParam, PAGE_SIZES, rangeParams, usePager } from '../pager'
import { actionTick, canControl, connection, refreshNow, usePageLoader } from '../poller'
import { ops } from '../operations'
import {
  arrangementStatus, onLocalConsole, originVolumeKey, originVolumeUploads,
  simulatorVolumeKey, simulatorVolumeUploads,
} from '../api/segmentUploads'
import type { Arrangement, OriginVolumeTarget, SimulatorVolumeTarget } from '../api/segmentUploads'
import QualityFlags from '../components/QualityFlags.vue'
import SegmentTable from '../components/SegmentTable.vue'
import SegmentUploadDialog from '../components/SegmentUploadDialog.vue'
import { useMobile } from '../mobile'

interface ActivePlayback {
  key: string
  kind: 'simulator_volume' | 'simulator_staged' | 'origin_stream'
  title: string
  subtitle: string
  banner?: string
  src: string
}

const route = useRoute()
const mobile = useMobile()
const activeTab = ref<'simulator' | 'origin'>(route.query.tab === 'origin' ? 'origin' : 'simulator')
const tabTouched = ref(route.query.tab === 'origin')
const filters = reactive({
  target_id: String(route.query.target_id ?? ''),
  job_id: String(route.query.job_id ?? ''),
  session_key: String(route.query.session_key ?? ''),
  sim_state: '',
  origin_state: '',
  has_quality_flags: '',
  range: null as [Date, Date] | null,
})
const focusIndex = computed(() => (route.query.focus ? Number(route.query.focus) : null))
const focusJob = computed(() => filters.job_id)

const targetOptions = ref<Target[]>([])
const { page, size, total, query, fit } = usePager()
const {
  page: originPage, size: originSize, total: originTotal, query: originQuery, fit: fitOrigin,
} = usePager()

const simGroups = ref<SimulatorVolumeGroup[]>([])
const simUploads = ref<Record<string, Arrangement[]>>({})
const originGroups = ref<OriginVolumeGroup[]>([])
const originUploads = ref<Record<string, Arrangement[]>>({})

const activePlayback = ref<ActivePlayback | null>(null)
const playbackError = ref('')
const pendingSeek = ref<number | null>(null)
const videoEl = ref<HTMLVideoElement | null>(null)
const openingKey = ref<string>('')
const local = ref(onLocalConsole())
const uploadDialog = ref<InstanceType<typeof SegmentUploadDialog>>()

let lastSimUploadLoad = 0
let lastOriginUploadLoad = 0
let simUploadGeneration = 0
let originUploadGeneration = 0

function simTargetOf(group: SimulatorVolumeGroup, row: SimulatorVolume): SimulatorVolumeTarget {
  return {
    asset_kind: 'simulator',
    target_id: group.target_id,
    session_key: group.session_key,
    volume_index: row.volume_index,
    file_name: row.file_name,
    file_path: row.file_path,
  }
}

function originTargetOf(group: OriginVolumeGroup, row: OriginVolume): OriginVolumeTarget {
  return {
    asset_kind: 'origin_stream',
    target_id: group.target_id,
    session_key: group.session_key,
    volume_index: row.volume_index,
    file_name: row.file_name,
    file_path: row.file_path,
  }
}

const visibleSimTargets = computed(() =>
  simGroups.value.flatMap(g => g.volumes.filter(v => v.state === 'published').map(v => simTargetOf(g, v))),
)
const visibleOriginTargets = computed(() =>
  originGroups.value.flatMap(g => g.volumes.map(v => originTargetOf(g, v))),
)

function fmtBytes(bytes: number | null | undefined): string {
  if (bytes === null || bytes === undefined) return '—'
  if (bytes >= 1073741824) return `${(bytes / 1073741824).toFixed(2)} GB`
  return fmtSize(bytes / 1048576)
}

function fmtOffset(sec: number | null | undefined): string {
  if (sec === null || sec === undefined || !Number.isFinite(sec) || sec < 0) return '00:00'
  const totalSec = Math.floor(sec)
  const h = Math.floor(totalSec / 3600)
  const m = Math.floor((totalSec % 3600) / 60)
  const s = totalSec % 60
  if (h > 0) return `${String(h).padStart(2, '0')}:${String(m).padStart(2, '0')}:${String(s).padStart(2, '0')}`
  return `${String(m).padStart(2, '0')}:${String(s).padStart(2, '0')}`
}

async function loadSimUploads() {
  if (!local.value) return
  lastSimUploadLoad = Date.now()
  const generation = ++simUploadGeneration
  const rows = visibleSimTargets.value
  if (!rows.length) {
    simUploads.value = {}
    return
  }
  try {
    const grouped: Record<string, Arrangement[]> = {}
    for (let start = 0; start < rows.length; start += 100) {
      const batch = await simulatorVolumeUploads.list(rows.slice(start, start + 100))
      if (generation !== simUploadGeneration) return
      for (const record of batch.items) (grouped[simulatorVolumeKey(record)] ??= []).push(record)
    }
    simUploads.value = grouped
  } catch {
    // 投递查询独立于成片列表，断线时保留最近结果。
  }
}

async function loadOriginUploads() {
  if (!local.value) return
  lastOriginUploadLoad = Date.now()
  const generation = ++originUploadGeneration
  const rows = visibleOriginTargets.value
  if (!rows.length) {
    originUploads.value = {}
    return
  }
  try {
    const grouped: Record<string, Arrangement[]> = {}
    for (let start = 0; start < rows.length; start += 100) {
      const batch = await originVolumeUploads.list(rows.slice(start, start + 100))
      if (generation !== originUploadGeneration) return
      for (const record of batch.items) (grouped[originVolumeKey(record)] ??= []).push(record)
    }
    originUploads.value = grouped
  } catch {
    // 投递查询独立于原始流分卷列表，断线时保留最近结果。
  }
}

async function openSimFolder(group: SimulatorVolumeGroup, row: SimulatorVolume) {
  const key = 'sim:' + simulatorVolumeKey(simTargetOf(group, row))
  if (openingKey.value) return
  openingKey.value = key
  try {
    const res = await api.openSimulatorVolumeFolder(group.target_id, group.session_key, row.volume_index)
    ElMessage.success(res.revealed ? '已发送定位请求，请在本机桌面文件管理器查看' : '已发送打开目录请求，请在本机桌面查看')
  } catch (err) {
    ElMessage.error(err instanceof Error ? err.message : '打开成片目录失败')
  } finally {
    openingKey.value = ''
  }
}

async function openOriginFolder(group: OriginVolumeGroup, row: OriginVolume) {
  const key = 'origin:' + originVolumeKey(originTargetOf(group, row))
  if (openingKey.value) return
  openingKey.value = key
  try {
    const res = await api.openOriginVolumeFolder(group.target_id, group.session_key, row.volume_index)
    ElMessage.success(res.revealed ? '已发送定位请求，请在本机桌面文件管理器查看' : '已发送打开目录请求，请在本机桌面查看')
  } catch (err) {
    ElMessage.error(err instanceof Error ? err.message : '打开原始流分卷目录失败')
  } finally {
    openingKey.value = ''
  }
}

function recheckSimVolume(group: SimulatorVolumeGroup, row: SimulatorVolume) {
  if (!row.can_recheck || !canControl.value) return
  const subject = row.recheck_job_id && row.recheck_segment_index
    ? `${row.recheck_job_id}:${row.recheck_segment_index}`
    : simulatorVolumeKey(simTargetOf(group, row))
  if (ops.busy(subject)) return
  ops.start('recheck', subject, `重新校验 ${row.file_name}`, (key) =>
    api.recheckSimulatorVolume(group.target_id, group.session_key, row.volume_index, row.recheck_version ?? null, key),
  )
}

function simVolumeMediaUrl(group: SimulatorVolumeGroup, row: SimulatorVolume): string {
  return `/api/uploads/simulator-volumes/media/${encodeURIComponent(group.target_id)}/${encodeURIComponent(group.session_key)}/${row.volume_index}`
}

function originMediaUrl(group: OriginVolumeGroup, row: OriginVolume): string {
  return `/api/uploads/origin-volumes/media/${encodeURIComponent(group.target_id)}/${encodeURIComponent(group.session_key)}/${row.volume_index}`
}

function stagedSegmentMediaUrl(row: Segment): string {
  return `/api/uploads/segment-uploads/media/${encodeURIComponent(row.job_id)}/${row.segment_index}`
}

function canUploadOriginVolume(row: OriginVolume): boolean {
  return row.state === 'published' && row.sources_cleaned && !row.error_code
}

function closePlayback() {
  activePlayback.value = null
  playbackError.value = ''
  pendingSeek.value = null
}

function applySeek(offsetSec: number) {
  const el = videoEl.value
  if (el && el.readyState >= 1) {
    el.currentTime = Math.max(0, offsetSec)
    void el.play().catch(() => undefined)
    pendingSeek.value = null
  } else {
    pendingSeek.value = Math.max(0, offsetSec)
  }
}

function onVideoLoadedMetadata() {
  if (pendingSeek.value !== null && videoEl.value) {
    videoEl.value.currentTime = pendingSeek.value
    void videoEl.value.play().catch(() => undefined)
    pendingSeek.value = null
  }
}

function toggleSimVolumePlay(group: SimulatorVolumeGroup, row: SimulatorVolume) {
  const key = simulatorVolumeKey(simTargetOf(group, row))
  if (activePlayback.value?.kind === 'simulator_volume' && activePlayback.value.key === key) {
    closePlayback()
    return
  }
  playbackError.value = ''
  pendingSeek.value = null
  const anchor = group.nickname || group.target_raw || group.target_id
  activePlayback.value = {
    key,
    kind: 'simulator_volume',
    title: `${anchor} · ${row.file_name}`,
    subtitle: `${fmtDuration(row.duration_sec)} · ${fmtBytes(row.size_bytes)} · 来源 ${row.source_count} 段`,
    src: simVolumeMediaUrl(group, row),
  }
}

async function seekSimVolume(group: SimulatorVolumeGroup, row: SimulatorVolume, offsetSec: number) {
  if (!local.value || !row.can_play) return
  const key = simulatorVolumeKey(simTargetOf(group, row))
  if (activePlayback.value?.kind === 'simulator_volume' && activePlayback.value.key === key) {
    applySeek(offsetSec)
    return
  }
  toggleSimVolumePlay(group, row)
  pendingSeek.value = Math.max(0, offsetSec)
  await nextTick()
  applySeek(offsetSec)
}

function toggleStagedSegmentPlay(group: SimulatorVolumeGroup, row: Segment) {
  const key = `${row.job_id}:${row.segment_index}`
  if (activePlayback.value?.kind === 'simulator_staged' && activePlayback.value.key === key) {
    closePlayback()
    return
  }
  playbackError.value = ''
  pendingSeek.value = null
  const clipLabel = `暂存分段 ${String(row.segment_index).padStart(3, '0')}`
  const anchor = group.nickname || group.target_raw || group.target_id
  activePlayback.value = {
    key,
    kind: 'simulator_staged',
    title: `${anchor} · ${clipLabel}`,
    subtitle: `${fmtTime(row.started_at ?? row.created_at)} · ${fmtDuration(row.duration_sec)}`,
    banner: '录中分段预览（停录合卷后生成标准 MP4）',
    src: stagedSegmentMediaUrl(row),
  }
}

function toggleOriginPlay(group: OriginVolumeGroup, row: OriginVolume) {
  const key = originVolumeKey(originTargetOf(group, row))
  if (activePlayback.value?.kind === 'origin_stream' && activePlayback.value.key === key) {
    closePlayback()
    return
  }
  playbackError.value = ''
  pendingSeek.value = null
  const volLabel = `原始流-${String(row.volume_index).padStart(3, '0')}`
  const anchor = group.nickname || group.target_raw || group.target_id
  activePlayback.value = {
    key,
    kind: 'origin_stream',
    title: `${anchor} · ${volLabel}`,
    subtitle: `${row.file_name}${row.actual_label ? ` · ${row.actual_label}` : ''}`,
    src: originMediaUrl(group, row),
  }
}

onUnmounted(() => { simUploadGeneration++; originUploadGeneration++ })

async function loadSimPage() {
  const p = await api.simulatorVolumes({
    ...query(),
    target_id: filters.target_id || undefined,
    job_id: filters.job_id.trim() || undefined,
    session_key: filters.session_key.trim() || undefined,
    state: filters.sim_state || undefined,
    has_quality_flags: boolParam(filters.has_quality_flags),
    ...rangeParams(filters.range),
  })
  const oldKeys = visibleSimTargets.value.map(simulatorVolumeKey).join()
  simGroups.value = p.items
  fit(p)
  if (!tabTouched.value && connection.system?.mumu_mode === 'bypass_only' && p.items.length === 0 && typeof api.originVolumes === 'function') {
    activeTab.value = 'origin'
    tabTouched.value = true
    await loadOriginPage()
    return
  }
  if (oldKeys !== visibleSimTargets.value.map(simulatorVolumeKey).join() || Date.now() - lastSimUploadLoad >= 5000) {
    void loadSimUploads()
  }
}

async function loadOriginPage() {
  if (typeof api.originVolumes !== 'function') return
  const p = await api.originVolumes({
    ...originQuery(),
    target_id: filters.target_id || undefined,
    state: filters.origin_state || undefined,
    ...rangeParams(filters.range),
  })
  const oldKeys = visibleOriginTargets.value.map(originVolumeKey).join()
  originGroups.value = p.items
  fitOrigin(p)
  if (oldKeys !== visibleOriginTargets.value.map(originVolumeKey).join() || Date.now() - lastOriginUploadLoad >= 5000) {
    void loadOriginUploads()
  }
}

usePageLoader(async () => {
  if (activeTab.value === 'origin') {
    await loadOriginPage()
    return
  }
  await loadSimPage()
})

watch(filters, () => {
  page.value = 1
  originPage.value = 1
  void refreshNow()
}, { deep: true })

watch(activeTab, () => {
  tabTouched.value = true
  closePlayback()
  void refreshNow()
})

watch(actionTick, () => {
  if (activeTab.value === 'origin') {
    void loadOriginPage().then(() => loadOriginUploads())
    return
  }
  void loadSimPage().then(() => loadSimUploads())
})

function onUploadChanged() {
  if (activeTab.value === 'origin') {
    void loadOriginPage().then(() => loadOriginUploads())
    return
  }
  void loadSimPage().then(() => loadSimUploads())
}

async function loadTargets() {
  try {
    targetOptions.value = (await api.targets({ limit: 200 })).items
  } catch {
    // 下拉选项读取失败不影响列表
  }
}
onMounted(loadTargets)
</script>

<template>
  <div>
    <el-tabs v-model="activeTab" class="segment-tabs">
      <el-tab-pane label="模拟器成片" name="simulator" />
      <el-tab-pane label="原始流分卷" name="origin" />
    </el-tabs>
    <div class="toolbar">
      <el-select v-model="filters.target_id" placeholder="全部主播" clearable filterable size="small" style="width: 160px" @visible-change="(v: boolean) => v && loadTargets()">
        <el-option v-for="t in targetOptions" :key="t.id" :label="t.nickname || t.raw" :value="t.id" />
      </el-select>
      <template v-if="activeTab === 'simulator'">
        <el-input v-model="filters.job_id" placeholder="任务 ID" clearable size="small" style="width: 180px" />
        <el-select v-model="filters.sim_state" placeholder="场次 / 成片状态" clearable size="small" style="width: 136px">
          <el-option-group label="场次阶段">
            <el-option v-for="(label, key) in SIM_MERGE_STATE" :key="'m-' + key" :label="label" :value="key" />
          </el-option-group>
          <el-option-group label="成片状态">
            <el-option v-for="(label, key) in SIM_VOLUME_STATE" :key="'v-' + key" :label="label" :value="key" />
          </el-option-group>
        </el-select>
        <el-select v-model="filters.has_quality_flags" placeholder="质量标记" clearable size="small" style="width: 118px">
          <el-option label="有质量标记" value="true" />
          <el-option label="无质量标记" value="false" />
        </el-select>
      </template>
      <template v-else>
        <el-select v-model="filters.origin_state" placeholder="分卷状态" clearable size="small" style="width: 120px">
          <el-option v-for="(label, key) in ORIGIN_VOLUME_STATE" :key="key" :label="label" :value="key" />
        </el-select>
      </template>
      <el-date-picker
        v-model="filters.range"
        type="datetimerange"
        size="small"
        start-placeholder="开始时间起"
        end-placeholder="止"
        style="width: 320px"
      />
    </div>
    <el-alert v-if="!local" title="请在录制机打开 http://127.0.0.1:8000 安排上传或本机回看" type="info" :closable="false" />
    <div class="segments-workspace" :class="{ 'has-player': Boolean(activePlayback && !mobile) }">
      <div class="segments-main">
        <template v-if="activeTab === 'simulator'">
          <el-empty v-if="!simGroups.length" description="暂无匹配的模拟器场次或成片" />
          <section v-for="group in simGroups" :key="group.target_id + '|' + group.session_key" class="segment-group">
            <div class="group-heading">
              <strong>{{ group.nickname || group.target_raw || group.target_id }}</strong>
              <el-tag :type="simMergeStateType(group.merge_state)" size="small">{{ simMergeStateLabel(group.merge_state) }}</el-tag>
              <span v-if="group.merge_state === 'waiting_merge' && group.merge_due_at" class="muted">
                预计 {{ fmtClock(group.merge_due_at) }} 开始合卷
              </span>
              <span v-if="group.volume_count > 0">
                {{ group.volume_count }} 卷
                <span class="muted">（已发布 {{ group.published_count }}<template v-if="group.review_count"> / 待核对 {{ group.review_count }}</template><template v-if="group.pending_volume_count"> / 合卷中 {{ group.pending_volume_count }}</template>）</span>
              </span>
              <span v-if="group.staged_segments.length > 0" class="muted">
                录中暂存 {{ group.staged_segments.length }} 段<template v-if="group.staged_review_count">（<span class="warn-text">含 {{ group.staged_review_count }} 段待核对</span>）</template>
              </span>
              <el-tag v-if="group.degraded_count > 0" type="warning" size="small" effect="plain">降级直发 {{ group.degraded_count }}</el-tag>
              <el-tag v-if="group.has_quality_flags" type="warning" size="small" effect="plain">有质量标记</el-tag>
              <span class="group-time">开录 {{ fmtTime(group.started_at) }}</span>
              <router-link :to="{ path: '/jobs', query: { target_id: group.target_id, session_key: group.session_key } }">
                场次详情
              </router-link>
            </div>

            <!-- 已规划／已发布的正式成片与待核对占位卷 -->
            <el-table v-if="group.volumes.length > 0" :data="group.volumes" row-key="volume_index" size="small" stripe>
              <el-table-column label="成片" min-width="126">
                <template #default="{ row }">
                  <div class="vol-name">
                    <span>{{ row.file_name }}</span>
                    <el-tag v-if="row.contains_interrupted && row.kind === 'normal'" type="warning" size="small" effect="plain">含中断续接</el-tag>
                    <el-tag v-if="row.degraded_from_merge" type="warning" size="small" effect="plain">合卷降级直发</el-tag>
                  </div>
                </template>
              </el-table-column>
              <el-table-column label="状态" min-width="116">
                <template #default="{ row }">
                  <el-tag :type="simVolumeStateType(row.state)" size="small">{{ simVolumeStateLabel(row.state) }}</el-tag>
                  <el-tag v-if="row.cleanup_warning" type="warning" size="small" effect="plain" style="margin-left: 6px">清理告警</el-tag>
                  <div v-if="row.error && row.error_code !== 'degraded_from_merge'" class="warn-text">{{ reasonLabel(row.error) }}</div>
                  <div v-if="row.recheck_reason" class="muted">{{ row.recheck_reason }}</div>
                  <div v-if="row.can_recheck" class="vol-actions">
                    <el-button
                      link
                      type="primary"
                      size="small"
                      :disabled="!canControl"
                      @click="recheckSimVolume(group, row)"
                    >重新校验</el-button>
                  </div>
                </template>
              </el-table-column>
              <el-table-column label="时长 / 大小" min-width="106">
                <template #default="{ row }">
                  <div>{{ fmtDuration(row.duration_sec) }}</div>
                  <div class="muted">
                    {{ fmtBytes(row.size_bytes) }}
                    <span v-if="row.has_audio === true"> · 双轨</span>
                    <span v-else-if="row.has_audio === false"> · 无音轨</span>
                  </div>
                </template>
              </el-table-column>
              <el-table-column v-if="!(activePlayback && !mobile)" label="质量标记" min-width="146">
                <template #default="{ row }">
                  <QualityFlags
                    :flags="row.quality_flags"
                    :seekable="local && row.can_play"
                    @seek="seekSimVolume(group, row, $event)"
                  />
                </template>
              </el-table-column>
              <el-table-column v-if="!(activePlayback && !mobile)" label="来源分段" min-width="160">
                <template #default="{ row }">
                  <details v-if="row.source_segments.length" class="source-details">
                    <summary>来源 {{ row.source_segments.length }} 段</summary>
                    <div v-for="seg in row.source_segments" :key="seg.job_id + ':' + seg.segment_index" class="source-item">
                      <span>任务 {{ shortId(seg.job_id) }} #{{ String(seg.segment_index).padStart(3, '0') }}</span>
                      <span class="muted"> · 卷内 {{ fmtOffset(seg.media_offset) }} · {{ fmtDuration(seg.duration_sec) }}</span>
                      <span v-if="seg.started_at" class="muted">（{{ fmtClock(seg.started_at) }}～{{ seg.ended_at ? fmtClock(seg.ended_at) : '—' }}）</span>
                      <span v-if="seg.status === 'aborted'" class="warn-text"> [中断]</span>
                      <span v-if="seg.audio_action" class="muted"> · {{ seg.audio_action }}</span>
                      <span v-if="seg.reason" class="warn-text"> · {{ seg.reason }}</span>
                    </div>
                  </details>
                  <span v-else class="muted">—</span>
                </template>
              </el-table-column>
              <el-table-column v-if="local" label="本地操作" width="118">
                <template #default="{ row }">
                  <template v-if="row.can_play">
                    <el-button
                      link
                      type="primary"
                      size="small"
                      :loading="openingKey === 'sim:' + simulatorVolumeKey(simTargetOf(group, row))"
                      @click="openSimFolder(group, row)"
                    >定位文件</el-button>
                    <el-button
                      link
                      type="primary"
                      size="small"
                      @click="toggleSimVolumePlay(group, row)"
                    >{{ activePlayback?.kind === 'simulator_volume' && activePlayback.key === simulatorVolumeKey(simTargetOf(group, row)) ? '关闭回看' : '回看' }}</el-button>
                  </template>
                  <span v-else>—</span>
                </template>
              </el-table-column>
              <el-table-column v-if="local" label="B 站投稿" min-width="96">
                <template #default="{ row }">
                  <template v-if="simUploads[simulatorVolumeKey(simTargetOf(group, row))]?.length">
                    <div v-for="record in simUploads[simulatorVolumeKey(simTargetOf(group, row))]" :key="record.id">
                      <span>{{ arrangementStatus(record) }}</span>
                      <el-button link type="primary" size="small" @click="uploadDialog?.show(simTargetOf(group, row), record)">
                        {{ record.task_id ? '查看任务' : '查看原安排' }}
                      </el-button>
                    </div>
                  </template>
                  <el-button
                    v-else-if="row.can_upload"
                    link
                    type="primary"
                    size="small"
                    @click="uploadDialog?.show(simTargetOf(group, row))"
                  >安排上传</el-button>
                  <span v-else>—</span>
                </template>
              </el-table-column>
            </el-table>

            <!-- 录中暂存分段（合卷前只读预览与坏片告警，不开放录中单传与录中重验） -->
            <div v-if="group.staged_segments.length > 0" class="staged-block">
              <div class="staged-notice muted">
                录中暂存分段（停录合卷后自动封装为标准 MP4 发布；录中仅支持只读预览与告警查看，不开放手动单传或重新校验）
              </div>
              <SegmentTable
                :items="group.staged_segments"
                grouped
                :compact="Boolean(activePlayback && !mobile)"
                :show-job="false"
                :upload-enabled="false"
                :playback-enabled="local"
                :playing-key="activePlayback?.kind === 'simulator_staged' ? activePlayback.key : ''"
                :focus-job="focusJob"
                :focus-index="focusIndex"
                @play="toggleStagedSegmentPlay(group, $event)"
              />
            </div>
          </section>
          <el-pagination v-model:current-page="page" v-model:page-size="size" :total="total" :page-sizes="PAGE_SIZES" layout="slot, sizes, prev, pager, next" size="small">
            <span>共 {{ total }} 场</span>
          </el-pagination>
        </template>

        <template v-else>
          <el-empty v-if="!originGroups.length" description="暂无匹配的原始流分卷" />
          <section v-for="group in originGroups" :key="group.target_id + '|' + group.session_key" class="segment-group">
            <div class="group-heading">
              <strong>{{ group.nickname || group.target_raw || group.target_id }}</strong>
              <el-tag :type="originStateType(group.session_state)" size="small">{{ originStateLabel(group.session_state) }}</el-tag>
              <span>{{ group.volume_count }} 卷</span>
              <span class="muted">（已发布 {{ group.published_count }} / 失败 {{ group.failed_count }}）</span>
              <span v-if="group.actual_label || group.actual_resolution" class="muted">
                {{ [group.actual_label, group.actual_resolution].filter(Boolean).join(' · ') }}
              </span>
              <span class="group-time">开录 {{ fmtTime(group.started_at) }}</span>
              <router-link :to="{ path: '/jobs', query: { target_id: group.target_id, session_key: group.session_key } }">
                场次详情
              </router-link>
            </div>
            <el-table :data="group.volumes" size="small" stripe>
              <el-table-column label="分卷" width="98">
                <template #default="{ row }">原始流-{{ String(row.volume_index).padStart(3, '0') }}</template>
              </el-table-column>
              <el-table-column label="状态" min-width="92">
                <template #default="{ row }">
                  <el-tag :type="originVolumeStateType(row.state)" size="small">{{ originVolumeStateLabel(row.state) }}</el-tag>
                  <el-tag v-if="row.cleanup_warning" type="warning" size="small" effect="plain" style="margin-left: 6px">清理告警</el-tag>
                  <div v-if="row.error" class="warn-text">{{ reasonLabel(row.error) }}</div>
                </template>
              </el-table-column>
              <el-table-column v-if="!(activePlayback && !mobile)" label="画质" width="76">
                <template #default="{ row }">{{ row.actual_label || group.actual_label || '—' }}</template>
              </el-table-column>
              <el-table-column label="时长" width="72">
                <template #default="{ row }">{{ fmtDuration(row.duration_sec) }}</template>
              </el-table-column>
              <el-table-column label="大小" width="84">
                <template #default="{ row }">{{ row.size_bytes != null ? fmtSize(row.size_bytes / 1048576) : '—' }}</template>
              </el-table-column>
              <el-table-column v-if="!(activePlayback && !mobile)" label="音轨" width="66">
                <template #default="{ row }">{{ row.has_audio === true ? '双轨' : row.has_audio === false ? '无音轨' : '—' }}</template>
              </el-table-column>
              <el-table-column v-if="!(activePlayback && !mobile)" label="发布时间" min-width="116">
                <template #default="{ row }">{{ fmtTime(row.published_at) }}</template>
              </el-table-column>
              <el-table-column v-if="local" label="本地操作" width="118">
                <template #default="{ row }">
                  <template v-if="row.state === 'published'">
                    <el-button
                      link
                      type="primary"
                      size="small"
                      :loading="openingKey === 'origin:' + originVolumeKey(originTargetOf(group, row))"
                      @click="openOriginFolder(group, row)"
                    >定位文件</el-button>
                    <el-button
                      link
                      type="primary"
                      size="small"
                      @click="toggleOriginPlay(group, row)"
                    >{{ activePlayback?.kind === 'origin_stream' && activePlayback.key === originVolumeKey(originTargetOf(group, row)) ? '关闭回看' : '回看' }}</el-button>
                  </template>
                  <span v-else>—</span>
                </template>
              </el-table-column>
              <el-table-column v-if="local" label="B 站投稿" min-width="96">
                <template #default="{ row }">
                  <template v-if="originUploads[originVolumeKey(originTargetOf(group, row))]?.length">
                    <div v-for="record in originUploads[originVolumeKey(originTargetOf(group, row))]" :key="record.id">
                      <span>{{ arrangementStatus(record) }}</span>
                      <el-button link type="primary" size="small" @click="uploadDialog?.show(originTargetOf(group, row), record)">
                        {{ record.task_id ? '查看任务' : '查看原安排' }}
                      </el-button>
                    </div>
                  </template>
                  <el-button
                    v-else-if="canUploadOriginVolume(row)"
                    link
                    type="primary"
                    size="small"
                    @click="uploadDialog?.show(originTargetOf(group, row))"
                  >安排上传</el-button>
                  <span v-else>—</span>
                </template>
              </el-table-column>
            </el-table>
          </section>
          <el-pagination v-model:current-page="originPage" v-model:page-size="originSize" :total="originTotal" :page-sizes="PAGE_SIZES" layout="slot, sizes, prev, pager, next" size="small">
            <span>共 {{ originTotal }} 场</span>
          </el-pagination>
        </template>
      </div>

      <aside v-if="activePlayback && !mobile" class="segments-player-aside" aria-label="侧边竖屏回看">
        <div class="player-aside-header">
          <div class="player-aside-titles">
            <strong class="player-aside-title" :title="activePlayback.title">{{ activePlayback.title }}</strong>
            <div class="muted player-aside-sub" :title="activePlayback.subtitle">{{ activePlayback.subtitle }}</div>
          </div>
          <el-button size="small" link aria-label="关闭回看" @click="closePlayback">关闭</el-button>
        </div>
        <el-alert v-if="activePlayback.banner" :title="activePlayback.banner" type="info" :closable="false" style="margin-bottom: 8px" />
        <el-alert v-if="playbackError" :title="playbackError" type="warning" :closable="false" style="margin-bottom: 8px" />
        <video
          ref="videoEl"
          :key="activePlayback.key"
          controls
          preload="metadata"
          :src="activePlayback.src"
          class="portrait-video"
          @loadedmetadata="onVideoLoadedMetadata"
          @error="playbackError = '录像回放失败，文件可能尚未归档或已变化'"
        />
      </aside>
    </div>

    <el-dialog
      v-if="mobile"
      :model-value="Boolean(activePlayback)"
      :title="activePlayback?.title || '回看'"
      width="96vw"
      @close="closePlayback"
    >
      <div v-if="activePlayback">
        <div class="muted player-aside-sub" style="margin-bottom: 8px">{{ activePlayback.subtitle }}</div>
        <el-alert v-if="activePlayback.banner" :title="activePlayback.banner" type="info" :closable="false" style="margin-bottom: 8px" />
        <el-alert v-if="playbackError" :title="playbackError" type="warning" :closable="false" style="margin-bottom: 8px" />
        <video
          ref="videoEl"
          :key="activePlayback.key"
          controls
          preload="metadata"
          :src="activePlayback.src"
          class="portrait-video"
          @loadedmetadata="onVideoLoadedMetadata"
          @error="playbackError = '录像回放失败，文件可能尚未归档或已变化'"
        />
      </div>
    </el-dialog>
    <SegmentUploadDialog v-if="local" ref="uploadDialog" @changed="onUploadChanged" />
  </div>
</template>

<style scoped>
.segment-tabs { margin-bottom: 4px; }
.segment-group {
  margin-bottom: 8px;
  background: var(--el-bg-color);
  border: 1px solid var(--el-border-color-light);
  border-radius: 4px;
}
.group-heading {
  display: flex;
  flex-wrap: wrap;
  align-items: center;
  gap: 10px;
  padding: 8px 12px;
  font-size: 14px;
}
.group-time { color: var(--el-text-color-secondary); }
.vol-name {
  display: flex;
  flex-wrap: wrap;
  align-items: center;
  gap: 6px;
}
.vol-actions { margin-top: 4px; }
.source-details summary {
  cursor: pointer;
  color: var(--el-color-primary);
}
.source-item {
  font-size: 12px;
  line-height: 1.5;
  margin-top: 2px;
}
.staged-block {
  border-top: 1px dashed var(--el-border-color);
}
.staged-notice {
  padding: 6px 12px;
  font-size: 12px;
  background: var(--el-fill-color-lighter);
}
.segments-workspace {
  display: flex;
  align-items: flex-start;
  gap: 14px;
}
.segments-main {
  flex: 1 1 auto;
  min-width: 0;
}
.segments-player-aside {
  flex: 0 0 clamp(300px, 35%, 460px);
  position: sticky;
  top: 12px;
  padding: 10px 12px 12px;
  background: var(--el-bg-color);
  border: 1px solid var(--el-border-color-light);
  border-radius: 6px;
  box-shadow: var(--el-box-shadow-light);
}
.player-aside-header {
  display: flex;
  align-items: flex-start;
  justify-content: space-between;
  gap: 8px;
  margin-bottom: 8px;
}
.player-aside-titles {
  min-width: 0;
  flex: 1;
}
.player-aside-title {
  display: block;
  font-size: 13px;
  overflow: hidden;
  text-overflow: ellipsis;
  white-space: nowrap;
}
.player-aside-sub {
  font-size: 12px;
  overflow: hidden;
  text-overflow: ellipsis;
  white-space: nowrap;
}
.portrait-video {
  display: block;
  width: 100%;
  max-height: calc(100vh - 180px);
  background: #111;
  border-radius: 6px;
  object-fit: contain;
}
</style>
