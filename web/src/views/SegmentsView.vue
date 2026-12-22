<script setup lang="ts">
import { computed, onMounted, onUnmounted, reactive, ref, watch } from 'vue'
import { useRoute } from 'vue-router'
import { ElMessage } from 'element-plus'
import { api } from '../api'
import type { OriginVolume, OriginVolumeGroup, Segment, SegmentGroup, Target } from '../api/types'
import {
  jobStatusLabel, jobStatusType, ORIGIN_VOLUME_STATE, originStateLabel, originStateType,
  originVolumeStateLabel, originVolumeStateType, reasonLabel, SEGMENT_STATUS, TERMINAL_JOB_STATUSES,
} from '../labels'
import { fmtDuration, fmtSize, fmtTime, shortId } from '../format'
import { boolParam, PAGE_SIZES, rangeParams, usePager } from '../pager'
import { actionTick, connection, refreshNow, usePageLoader } from '../poller'
import {
  arrangementStatus, onLocalConsole, originVolumeKey, originVolumeUploads, segmentKey, segmentUploads,
} from '../api/segmentUploads'
import type { Arrangement, OriginVolumeTarget } from '../api/segmentUploads'
import SegmentTable from '../components/SegmentTable.vue'
import SegmentUploadDialog from '../components/SegmentUploadDialog.vue'
import { useMobile } from '../mobile'

interface ActivePlayback {
  key: string
  kind: 'simulator' | 'origin_stream'
  title: string
  subtitle: string
  src: string
}

const route = useRoute()
const mobile = useMobile()
const activeTab = ref<'simulator' | 'origin'>(route.query.tab === 'origin' ? 'origin' : 'simulator')
const tabTouched = ref(route.query.tab === 'origin')
const filters = reactive({
  target_id: String(route.query.target_id ?? ''),
  job_id: String(route.query.job_id ?? ''),
  status: '',
  origin_state: '',
  has_quality_flags: '',
  range: null as [Date, Date] | null,
})
const focusIndex = computed(() => (route.query.focus ? Number(route.query.focus) : null))
const focusJob = computed(() => filters.job_id)
const groups = ref<SegmentGroup[]>([])
const expansion = reactive(new Map<string, boolean>())
const groupSegments = reactive(new Map<string, Segment[]>())
const groupLoading = reactive(new Map<string, boolean>())
const groupLoaded = reactive(new Set<string>())
let filterGen = 0

function expanded(group: SegmentGroup) {
  return expansion.get(group.job_id) ?? (
    ['starting', 'running', 'stopping'].includes(group.status) ||
    (focusJob.value === group.job_id && focusIndex.value !== null)
  )
}

function itemsOf(group: SegmentGroup): Segment[] {
  return groupSegments.get(group.job_id) ?? group.segments
}

function isGroupLoading(jobId: string): boolean {
  return Boolean(groupLoading.get(jobId))
}

function groupCount(group: SegmentGroup): number {
  return group.segment_count ?? itemsOf(group).length
}

function hasPendingWork(segments: Segment[]): boolean {
  return segments.some((s) => (
    ['started', 'handed_off', 'tail_pending'].includes(s.status)
    || Boolean(s.verification && !['archived', 'held', 'historical'].includes(s.verification.state))
  ))
}

function shouldPollGroup(group: SegmentGroup): boolean {
  if (!TERMINAL_JOB_STATUSES.has(group.status)) return true
  const loaded = groupSegments.get(group.job_id)
  if (!loaded) return true
  if (hasPendingWork(loaded)) return true
  if (group.segment_count !== undefined && group.segment_count !== loaded.length) return true
  if (group.finished_count !== undefined && group.finished_count !== loaded.filter((s) => s.status === 'finished').length) return true
  if (group.aborted_count !== undefined && group.aborted_count !== loaded.filter((s) => s.status === 'aborted').length) return true
  if (group.has_quality_flags !== undefined && group.has_quality_flags !== loaded.some((s) => s.quality_flags.length > 0)) return true
  return false
}

const visibleSegments = computed(() => groups.value.filter(expanded).flatMap(itemsOf))

async function fetchGroupSegments(jobId: string, gen: number): Promise<void> {
  if (groupLoading.get(jobId)) return
  groupLoading.set(jobId, true)
  try {
    const collected: Segment[] = []
    let offset = 0
    const pageSize = 200
    while (true) {
      const batch = await api.segments({
        job_id: jobId,
        target_id: filters.target_id || undefined,
        status: filters.status || undefined,
        has_quality_flags: boolParam(filters.has_quality_flags),
        ...rangeParams(filters.range),
        limit: pageSize,
        offset,
      })
      if (gen !== filterGen) return
      collected.push(...batch.items)
      offset += batch.items.length
      if (offset >= batch.total || batch.items.length < pageSize) break
    }
    collected.sort((a, b) => a.segment_index - b.segment_index)
    groupSegments.set(jobId, collected)
    groupLoaded.add(jobId)
  } finally {
    if (gen === filterGen) groupLoading.set(jobId, false)
  }
}

async function ensureExpandedLoaded(forceAll = false) {
  const gen = filterGen
  const tasks: Promise<void>[] = []
  for (const group of groups.value) {
    if (group.segments.length > 0) {
      groupSegments.set(group.job_id, group.segments)
      groupLoaded.add(group.job_id)
      continue
    }
    if (!expanded(group)) continue
    if (forceAll || !groupLoaded.has(group.job_id) || shouldPollGroup(group)) {
      tasks.push(fetchGroupSegments(group.job_id, gen))
    }
  }
  if (tasks.length) {
    await Promise.allSettled(tasks)
  }
}

function toggle(group: SegmentGroup) {
  const next = !expanded(group)
  expansion.set(group.job_id, next)
  if (next) {
    const gen = filterGen
    if (!groupLoaded.has(group.job_id) && group.segments.length === 0) {
      void fetchGroupSegments(group.job_id, gen).then(() => loadUploads())
      return
    }
  }
  void loadUploads()
}

const targetOptions = ref<Target[]>([])
const { page, size, total, query, fit } = usePager()
const {
  page: originPage, size: originSize, total: originTotal, query: originQuery, fit: fitOrigin,
} = usePager()
const originGroups = ref<OriginVolumeGroup[]>([])
const originUploads = ref<Record<string, Arrangement[]>>({})
const activePlayback = ref<ActivePlayback | null>(null)
const playbackError = ref('')
const openingOriginKey = ref<string>('')
const local = ref(onLocalConsole())
const uploadDialog = ref<InstanceType<typeof SegmentUploadDialog>>()
const uploads = ref<Record<string, Arrangement[]>>({})
let lastUploadLoad = 0
let lastOriginUploadLoad = 0
let uploadGeneration = 0
let originUploadGeneration = 0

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

const visibleOriginTargets = computed(() =>
  originGroups.value.flatMap(g => g.volumes.map(v => originTargetOf(g, v))),
)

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

async function openOriginFolder(group: OriginVolumeGroup, row: OriginVolume) {
  const key = originVolumeKey({ target_id: group.target_id, session_key: group.session_key, volume_index: row.volume_index })
  if (openingOriginKey.value) return
  openingOriginKey.value = key
  try {
    const res = await api.openOriginVolumeFolder(group.target_id, group.session_key, row.volume_index)
    ElMessage.success(res.revealed ? '已发送定位请求，请在本机桌面文件管理器查看' : '已发送打开目录请求，请在本机桌面查看')
  } catch (err) {
    ElMessage.error(err instanceof Error ? err.message : '打开原始流分卷目录失败')
  } finally {
    openingOriginKey.value = ''
  }
}

function originMediaUrl(group: OriginVolumeGroup, row: OriginVolume): string {
  return `/api/uploads/origin-volumes/media/${encodeURIComponent(group.target_id)}/${encodeURIComponent(group.session_key)}/${row.volume_index}`
}

function segmentMediaUrl(row: Segment): string {
  return `/api/uploads/segment-uploads/media/${encodeURIComponent(row.job_id)}/${row.segment_index}`
}

function canUploadOriginVolume(row: OriginVolume): boolean {
  return row.state === 'published' && row.sources_cleaned && !row.error_code
}

function closePlayback() {
  activePlayback.value = null
  playbackError.value = ''
}

function toggleOriginPlay(group: OriginVolumeGroup, row: OriginVolume) {
  const key = originVolumeKey(originTargetOf(group, row))
  if (activePlayback.value?.kind === 'origin_stream' && activePlayback.value.key === key) {
    closePlayback()
    return
  }
  playbackError.value = ''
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

function toggleSegmentPlay(group: SegmentGroup, row: Segment) {
  const key = `${row.job_id}:${row.segment_index}`
  if (activePlayback.value?.kind === 'simulator' && activePlayback.value.key === key) {
    closePlayback()
    return
  }
  playbackError.value = ''
  const clipLabel = `切片 ${String(row.segment_index).padStart(3, '0')}`
  const anchor = group.nickname || group.target_raw || group.target_id
  activePlayback.value = {
    key,
    kind: 'simulator',
    title: `${anchor} · ${clipLabel}`,
    subtitle: `${fmtTime(row.started_at ?? row.created_at)} · ${fmtDuration(row.duration_sec)}`,
    src: segmentMediaUrl(row),
  }
}

async function loadUploads() {
  if (!local.value) return
  lastUploadLoad = Date.now()
  const generation = ++uploadGeneration
  const rows = visibleSegments.value
  if (!rows.length) {
    uploads.value = {}
    return
  }
  try {
    const grouped: Record<string, Arrangement[]> = {}
    for (let start = 0; start < rows.length; start += 100) {
      const batch = await segmentUploads.list(rows.slice(start, start + 100))
      if (generation !== uploadGeneration) return
      for (const record of batch.items) (grouped[segmentKey(record)] ??= []).push(record)
    }
    uploads.value = grouped
  } catch {
    // 投递查询独立于公开切片列表，断线时保留最近结果。
  }
}
onUnmounted(() => { uploadGeneration++; originUploadGeneration++ })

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
  const p = await api.segmentGroups({
    ...query(),
    target_id: filters.target_id || undefined,
    job_id: filters.job_id.trim() || undefined,
    status: filters.status || undefined,
    has_quality_flags: boolParam(filters.has_quality_flags),
    ...rangeParams(filters.range),
    include_segments: false,
  })
  const oldKeys = visibleSegments.value.map(segmentKey).join()
  groups.value = p.items
  fit(p)
  if (!tabTouched.value && connection.system?.mumu_mode === 'bypass_only' && p.items.length === 0 && typeof api.originVolumes === 'function') {
    activeTab.value = 'origin'
    tabTouched.value = true
    await loadOriginPage()
    return
  }
  await ensureExpandedLoaded()
  if (oldKeys !== visibleSegments.value.map(segmentKey).join() || Date.now() - lastUploadLoad >= 5000) void loadUploads()
})

watch(filters, () => {
  filterGen++
  groupSegments.clear()
  groupLoaded.clear()
  groupLoading.clear()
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
  // 执行重新校验、安排上传等显式操作后，强制局部刷新当前已展开分组（含历史分组）与上传状态。
  void ensureExpandedLoaded(true).then(() => loadUploads())
})

function onUploadChanged() {
  if (activeTab.value === 'origin') {
    void loadOriginPage().then(() => loadOriginUploads())
    return
  }
  void ensureExpandedLoaded(true).then(() => loadUploads())
}

async function loadTargets() {
  try {
    targetOptions.value = (await api.targets({ limit: 200 })).items
  } catch {
    // 下拉选项读取失败不影响切片列表
  }
}
onMounted(loadTargets)
</script>

<template>
  <div>
    <el-tabs v-model="activeTab" class="segment-tabs">
      <el-tab-pane label="模拟器切片" name="simulator" />
      <el-tab-pane label="原始流分卷" name="origin" />
    </el-tabs>
    <div class="toolbar">
      <el-select v-model="filters.target_id" placeholder="全部主播" clearable filterable size="small" style="width: 160px" @visible-change="(v: boolean) => v && loadTargets()">
        <el-option v-for="t in targetOptions" :key="t.id" :label="t.nickname || t.raw" :value="t.id" />
      </el-select>
      <template v-if="activeTab === 'simulator'">
        <el-input v-model="filters.job_id" placeholder="任务 ID" clearable size="small" style="width: 200px" />
        <el-select v-model="filters.status" placeholder="切片状态" clearable size="small" style="width: 110px">
          <el-option v-for="(label, key) in SEGMENT_STATUS" :key="key" :label="label" :value="key" />
        </el-select>
        <el-select v-model="filters.has_quality_flags" placeholder="质量标记" clearable size="small" style="width: 120px">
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
    <el-alert v-if="!local" title="请在录制机打开 http://127.0.0.1:8000 安排上传" type="info" :closable="false" />
    <div class="segments-workspace" :class="{ 'has-player': Boolean(activePlayback && !mobile) }">
      <div class="segments-main">
        <template v-if="activeTab === 'simulator'">
          <el-empty v-if="!groups.length" description="暂无匹配的切片" />
          <section v-for="group in groups" :key="group.job_id" class="segment-group">
            <div class="group-heading">
              <button type="button" class="group-toggle" :aria-expanded="expanded(group)" @click="toggle(group)">
                <span class="chevron" aria-hidden="true">›</span>
                <strong>{{ group.nickname || group.target_raw || group.target_id }}</strong>
                <el-tag :type="jobStatusType(group.status)" size="small">{{ jobStatusLabel(group.status) }}</el-tag>
                <span>{{ groupCount(group) }} 个切片</span>
                <span v-if="group.finished_count !== undefined && group.aborted_count !== undefined" class="muted">
                  （完成 {{ group.finished_count }} / 中止 {{ group.aborted_count }}）
                </span>
                <el-tag v-if="group.has_quality_flags" type="warning" size="small" effect="plain">有质量标记</el-tag>
              </button>
              <span class="group-time">任务开始 {{ fmtTime(group.started_at) }}</span>
              <router-link :to="{ path: '/jobs', query: { job: group.job_id } }">任务 {{ shortId(group.job_id) }}</router-link>
            </div>
            <div v-if="expanded(group) && isGroupLoading(group.job_id) && !itemsOf(group).length" class="group-loading muted">
              正在加载切片明细…
            </div>
            <SegmentTable
              v-else-if="expanded(group)"
              :items="itemsOf(group)"
              grouped
              :compact="Boolean(activePlayback && !mobile)"
              :show-job="false"
              :upload-enabled="local"
              :playback-enabled="local"
              :playing-key="activePlayback?.kind === 'simulator' ? activePlayback.key : ''"
              :focus-job="focusJob"
              :focus-index="focusIndex"
              @play="toggleSegmentPlay(group, $event)"
            >
              <template #upload="{ row }">
                <template v-if="uploads[segmentKey(row)]?.length">
                  <div v-for="record in uploads[segmentKey(row)]" :key="record.id">
                    <span>{{ arrangementStatus(record) }}</span>
                    <el-button link type="primary" size="small" @click="uploadDialog?.show(row, record)">{{ record.task_id ? '查看任务' : '查看原安排' }}</el-button>
                  </div>
                </template>
                <el-button v-else-if="row.status === 'finished' && row.started_at !== null && row.file_path" link type="primary" size="small" @click="uploadDialog?.show(row)">安排上传</el-button>
                <span v-else>—</span>
              </template>
            </SegmentTable>
          </section>
          <el-pagination v-model:current-page="page" v-model:page-size="size" :total="total" :page-sizes="PAGE_SIZES" layout="slot, sizes, prev, pager, next" size="small">
            <span>共 {{ total }} 个任务</span>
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
                      :loading="openingOriginKey === originVolumeKey(originTargetOf(group, row))"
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
        <el-alert v-if="playbackError" :title="playbackError" type="warning" :closable="false" style="margin-bottom: 8px" />
        <video
          :key="activePlayback.key"
          controls
          preload="metadata"
          :src="activePlayback.src"
          class="portrait-video"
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
        <el-alert v-if="playbackError" :title="playbackError" type="warning" :closable="false" style="margin-bottom: 8px" />
        <video
          :key="activePlayback.key"
          controls
          preload="metadata"
          :src="activePlayback.src"
          class="portrait-video"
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
.group-heading, .group-toggle {
  display: flex;
  flex-wrap: wrap;
  align-items: center;
  gap: 12px;
}
.group-heading { padding: 8px 12px; font-size: 14px; }
.group-toggle {
  padding: 4px;
  border: 0;
  background: transparent;
  color: inherit;
  font: inherit;
  cursor: pointer;
}
.group-toggle:hover { color: var(--el-color-primary); }
.chevron { font-size: 20px; line-height: 1; }
.group-toggle[aria-expanded="true"] .chevron { transform: rotate(90deg); }
.group-time { color: var(--el-text-color-secondary); }
.group-loading { padding: 12px 16px; }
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
