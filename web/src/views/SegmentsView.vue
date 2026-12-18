<script setup lang="ts">
import { computed, onMounted, onUnmounted, reactive, ref, watch } from 'vue'
import { useRoute } from 'vue-router'
import { api } from '../api'
import type { Segment, SegmentGroup, Target } from '../api/types'
import { jobStatusLabel, jobStatusType, SEGMENT_STATUS, TERMINAL_JOB_STATUSES } from '../labels'
import { fmtTime, shortId } from '../format'
import { boolParam, PAGE_SIZES, rangeParams, usePager } from '../pager'
import { actionTick, refreshNow, usePageLoader } from '../poller'
import { arrangementStatus, onLocalConsole, segmentKey, segmentUploads } from '../api/segmentUploads'
import type { Arrangement } from '../api/segmentUploads'
import SegmentTable from '../components/SegmentTable.vue'
import SegmentUploadDialog from '../components/SegmentUploadDialog.vue'

const route = useRoute()
const filters = reactive({
  target_id: String(route.query.target_id ?? ''),
  job_id: String(route.query.job_id ?? ''),
  status: '',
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
const local = ref(onLocalConsole())
const uploadDialog = ref<InstanceType<typeof SegmentUploadDialog>>()
const uploads = ref<Record<string, Arrangement[]>>({})
let lastUploadLoad = 0
let uploadGeneration = 0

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
onUnmounted(() => { uploadGeneration++ })

usePageLoader(async () => {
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
  await ensureExpandedLoaded()
  if (oldKeys !== visibleSegments.value.map(segmentKey).join() || Date.now() - lastUploadLoad >= 5000) void loadUploads()
})

watch(filters, () => {
  filterGen++
  groupSegments.clear()
  groupLoaded.clear()
  groupLoading.clear()
  page.value = 1
  void refreshNow()
}, { deep: true })

watch(actionTick, () => {
  // 执行重新校验、安排上传等显式操作后，强制局部刷新当前已展开分组（含历史分组）与上传状态。
  void ensureExpandedLoaded(true).then(() => loadUploads())
})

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
    <div class="toolbar">
      <el-select v-model="filters.target_id" placeholder="全部主播" clearable filterable size="small" style="width: 160px" @visible-change="(v: boolean) => v && loadTargets()">
        <el-option v-for="t in targetOptions" :key="t.id" :label="t.nickname || t.raw" :value="t.id" />
      </el-select>
      <el-input v-model="filters.job_id" placeholder="任务 ID" clearable size="small" style="width: 200px" />
      <el-select v-model="filters.status" placeholder="切片状态" clearable size="small" style="width: 110px">
        <el-option v-for="(label, key) in SEGMENT_STATUS" :key="key" :label="label" :value="key" />
      </el-select>
      <el-select v-model="filters.has_quality_flags" placeholder="质量标记" clearable size="small" style="width: 120px">
        <el-option label="有质量标记" value="true" />
        <el-option label="无质量标记" value="false" />
      </el-select>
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
      <SegmentTable v-else-if="expanded(group)" :items="itemsOf(group)" grouped :show-job="false"
        :upload-enabled="local" :focus-job="focusJob" :focus-index="focusIndex">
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
    <SegmentUploadDialog v-if="local" ref="uploadDialog" @changed="() => void ensureExpandedLoaded(true).then(() => loadUploads())" />
    <el-pagination v-model:current-page="page" v-model:page-size="size" :total="total" :page-sizes="PAGE_SIZES" layout="slot, sizes, prev, pager, next" small>
      <span>共 {{ total }} 个任务</span>
    </el-pagination>
  </div>
</template>

<style scoped>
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
</style>
