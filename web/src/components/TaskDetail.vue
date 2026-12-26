<script setup lang="ts">
import { computed, ref, watch } from 'vue'
import { ElMessage, ElMessageBox } from 'element-plus'
import { api } from '../api'
import { roomsApi } from '../api/rooms'
import { onLocalConsole } from '../api/segmentUploads'
import type { SessionTaskDetail } from '../api/types'
import { fmtDuration, fmtTime, shortId } from '../format'
import {
  companionChannelModeLabel, companionStateLabel, companionStateType, jobStatusLabel, jobStatusType,
  ORIGIN_TIER_LABELS, originStateLabel, originStateType, originVolumeStateLabel, originVolumeStateType,
  reasonLabel, simMergeStateLabel, simMergeStateType, simVolumeStateLabel, simVolumeStateType,
  taskStatusLabel, taskStatusType,
} from '../labels'
import { ops } from '../operations'
import { actionTick, canControl, connection, errorText, tick } from '../poller'
import CopyText from './CopyText.vue'
import JobDetail from './JobDetail.vue'
import QualityFlags from './QualityFlags.vue'
import SessionPostingDialog from './SessionPostingDialog.vue'

const props = defineProps<{
  targetId?: string | null
  sessionKey?: string | null
  jobId?: string | null
}>()
const emit = defineEmits<{ log: [jobId: string]; loaded: [detail: SessionTaskDetail] }>()

const detail = ref<SessionTaskDetail | null>(null)
const selectedJobId = ref<string | null>(null)
const error = ref('')
const posting = ref(false)
const openingOrigin = ref(false)
const openingCompanion = ref(false)
const originActionKey = ref<string | null>(null)
let busy = false
let loadGen = 0

const displayName = computed(() => {
  const d = detail.value
  if (!d) return '—'
  return d.nickname || d.target_raw || d.target_id
})

const shouldAutoPoll = computed(() => {
  const d = detail.value
  if (!d) return true
  return d.active || Boolean(d.simulator?.has_archive_problem)
})

function fmtSizeBytes(bytes: number | null | undefined): string {
  if (bytes === null || bytes === undefined) return '—'
  if (bytes >= 1073741824) return `${(bytes / 1073741824).toFixed(2)} GB`
  return `${(bytes / 1048576).toFixed(1)} MB`
}

function tierRangeText(minTier: number, maxTier: number): string {
  const low = ORIGIN_TIER_LABELS[minTier] || String(minTier)
  const high = ORIGIN_TIER_LABELS[maxTier] || String(maxTier)
  return low === high ? low : `${low} ～ ${high}`
}

async function load() {
  if (busy) return
  if (!props.jobId && (!props.targetId || !props.sessionKey)) return
  busy = true
  const gen = ++loadGen
  try {
    const query = props.jobId
      ? { job_id: props.jobId }
      : { target_id: props.targetId!, session_key: props.sessionKey! }
    const data = await api.taskDetail(query)
    if (gen !== loadGen) return
    detail.value = data
    error.value = ''
    emit('loaded', data)
    const validIds = new Set(data.simulator_jobs.map((j) => j.id))
    if (!selectedJobId.value || !validIds.has(selectedJobId.value)) {
      selectedJobId.value = (data.focus_job_id && validIds.has(data.focus_job_id))
        ? data.focus_job_id
        : (data.simulator?.latest_job.id ?? data.simulator_jobs[0]?.id ?? null)
    }
  } catch (e) {
    if (gen === loadGen) error.value = errorText(e)
  } finally {
    busy = false
  }
}

async function stopSession() {
  const d = detail.value
  if (!d || !d.can_stop) return
  try {
    await ElMessageBox.confirm(
      `确认停止「${displayName.value}」本场录制？将平滑停止本场模拟器、原始流与伴随采集，且本场不再自动续录（长期开关不变）。`,
      '停止本场',
      { type: 'warning', confirmButtonText: '停止本场', cancelButtonText: '取消' },
    )
  } catch {
    return
  }
  ops.start('stop_target', d.target_id, `停止本场：${displayName.value}`, (key) => api.stopTarget(d.target_id, d.session_key, key))
}

async function openOriginFolder() {
  const d = detail.value
  if (!onLocalConsole() || !d?.origin_detail?.directory || connection.ok !== true || openingOrigin.value) return
  openingOrigin.value = true
  try {
    await api.openOriginFolder(d.target_id, d.session_key)
    ElMessage.success('已发送打开原始流目录请求，请在录制机桌面确认')
  } catch (err: any) {
    ElMessage.error(err?.message || '打开原始流目录失败')
  } finally {
    setTimeout(() => { openingOrigin.value = false }, 1200)
  }
}

async function retryOriginVolume(volumeIndex: number, fileName: string) {
  const d = detail.value
  if (!d || !canControl.value || originActionKey.value) return
  const key = `vol:retry:${volumeIndex}`
  originActionKey.value = key
  try {
    await api.retryOriginVolume(d.target_id, d.session_key, volumeIndex)
    ElMessage.success(`已重新提交原始流分卷 ${fileName} 合卷任务`)
    await load()
  } catch (err: any) {
    ElMessage.error(err?.message || '重试合卷失败')
  } finally {
    originActionKey.value = null
  }
}

async function cleanupOriginVolume(volumeIndex: number, fileName: string) {
  const d = detail.value
  if (!d || !onLocalConsole() || !canControl.value || originActionKey.value) return
  try {
    await ElMessageBox.confirm(
      `确认永久删除失败分卷 ${fileName} 对应的本地原始源段？删除后不可恢复且无法再重试合卷，不影响已发布的正式卷与百度网盘备份。`,
      '清理失败源段',
      { type: 'warning', confirmButtonText: '确认删除', cancelButtonText: '取消' },
    )
  } catch {
    return
  }
  const key = `vol:clean:${volumeIndex}`
  originActionKey.value = key
  try {
    const res = await api.cleanupOriginVolumeSources(d.target_id, d.session_key, volumeIndex)
    ElMessage.success(res.already_cleaned ? '该分卷失败源段此前已清理' : `已清理失败源段（删除 ${res.removed_files} 个文件）`)
    await load()
  } catch (err: any) {
    ElMessage.error(err?.message || '清理失败源段失败')
  } finally {
    originActionKey.value = null
  }
}

async function retryOriginSegment(runSeq: number, partSeq: number, fileName: string) {
  const d = detail.value
  if (!d || !canControl.value || originActionKey.value) return
  const key = `seg:retry:${runSeq}:${partSeq}`
  originActionKey.value = key
  try {
    await api.retryOriginSegment(d.target_id, d.session_key, runSeq, partSeq)
    ElMessage.success(`已重新提交失败源段 ${fileName} 探测与合卷`)
    await load()
  } catch (err: any) {
    ElMessage.error(err?.message || '重试失败源段失败')
  } finally {
    originActionKey.value = null
  }
}

async function cleanupOriginSegment(runSeq: number, partSeq: number, fileName: string) {
  const d = detail.value
  if (!d || !onLocalConsole() || !canControl.value || originActionKey.value) return
  try {
    await ElMessageBox.confirm(
      `确认永久删除未分卷失败源段 ${fileName}？删除后不可恢复且无法再重试合卷，不影响已发布的正式卷与百度网盘备份。`,
      '清理失败源段',
      { type: 'warning', confirmButtonText: '确认删除', cancelButtonText: '取消' },
    )
  } catch {
    return
  }
  const key = `seg:clean:${runSeq}:${partSeq}`
  originActionKey.value = key
  try {
    const res = await api.cleanupOriginSegment(d.target_id, d.session_key, runSeq, partSeq)
    ElMessage.success(res.already_cleaned ? '该失败源段此前已清理' : `已清理失败源段 ${fileName}`)
    await load()
  } catch (err: any) {
    ElMessage.error(err?.message || '清理失败源段失败')
  } finally {
    originActionKey.value = null
  }
}

function recheckSimVolume(volumeIndex: number, fileName: string, version: number | null | undefined, jobId?: string | null, segIndex?: number | null) {
  const d = detail.value
  if (!d || !canControl.value) return
  const subject = jobId && segIndex ? `${jobId}:${segIndex}` : `${d.target_id}|${d.session_key}|${volumeIndex}`
  if (ops.busy(subject)) return
  ops.start('recheck', subject, `重新校验 ${fileName}`, (key) =>
    api.recheckSimulatorVolume(d.target_id, d.session_key, volumeIndex, version ?? null, key),
  )
}

async function openCompanionFolder() {
  const d = detail.value
  if (!onLocalConsole() || !d?.companion_detail?.room_id || connection.ok !== true || openingCompanion.value) return
  openingCompanion.value = true
  try {
    await roomsApi.openFolder(d.target_id, d.companion_detail.room_id)
    ElMessage.success('已发送打开伴随目录请求，请在录制机桌面确认')
  } catch (err: any) {
    ElMessage.error(err?.message || '打开伴随目录失败')
  } finally {
    setTimeout(() => { openingCompanion.value = false }, 1200)
  }
}

watch(() => [props.targetId, props.sessionKey, props.jobId], () => {
  loadGen++
  busy = false
  posting.value = false
  detail.value = null
  selectedJobId.value = props.jobId ?? null
  error.value = ''
  void load()
}, { immediate: true })

watch(tick, () => {
  if (shouldAutoPoll.value) void load()
})
watch(actionTick, () => {
  if (!shouldAutoPoll.value) void load()
})
</script>

<template>
  <div class="task-detail">
    <el-alert v-if="error" type="error" :title="error" :closable="false" show-icon />
    <template v-if="detail">
      <div class="section-head top-bar">
        <div class="title-group">
          <strong>{{ displayName }}</strong>
          <el-tag :type="taskStatusType(detail.overall_status)" size="small">{{ taskStatusLabel(detail.overall_status) }}</el-tag>
          <span v-if="detail.room_id" class="muted">房号 {{ detail.room_id }}</span>
          <span class="muted">开始 {{ fmtTime(detail.started_at) }}</span>
          <span v-if="detail.ended_at" class="muted">结束 {{ fmtTime(detail.ended_at) }}</span>
        </div>
        <div class="action-group">
          <el-button size="small" @click="load">刷新</el-button>
          <el-button v-if="onLocalConsole() && detail.session_key" size="small" type="primary" plain @click="posting = true">
            本场录像与合投
          </el-button>
          <el-button
            v-if="detail.can_stop"
            size="small"
            type="warning"
            :disabled="!canControl"
            :loading="ops.busy(detail.target_id, 'stop_target')"
            @click="stopSession"
          >
            停止本场
          </el-button>
        </div>
      </div>

      <el-alert v-if="detail.issue_summary" type="warning" :title="detail.issue_summary" :closable="false" show-icon class="gap-bottom" />

      <el-descriptions :column="2" size="small" border class="gap-bottom">
        <el-descriptions-item label="场次标识"><CopyText :text="detail.session_key" /></el-descriptions-item>
        <el-descriptions-item label="最近更新">{{ fmtTime(detail.updated_at) }}</el-descriptions-item>
      </el-descriptions>

      <!-- 区块 1：模拟器录制 -->
      <template v-if="detail.simulator_jobs.length > 0">
        <div class="section-head">
          <h4>
            模拟器录制
            <el-tag
              v-if="detail.simulator?.merge_state"
              :type="simMergeStateType(detail.simulator.merge_state)"
              size="small"
              class="gap-left"
            >
              {{ simMergeStateLabel(detail.simulator.merge_state) }}
            </el-tag>
            <span class="muted">
              （共 {{ detail.simulator_jobs.length }} 次尝试
              <template v-if="(detail.simulator?.published_volumes ?? 0) > 0 || (detail.simulator?.pending_volumes ?? 0) > 0 || (detail.simulator?.review_volumes ?? 0) > 0">
                ，已发布 {{ detail.simulator?.published_volumes ?? 0 }} 卷<template v-if="detail.simulator?.pending_volumes"> / 合卷中 {{ detail.simulator.pending_volumes }}</template><template v-if="detail.simulator?.review_volumes"> / 待核对 {{ detail.simulator.review_volumes }}</template>
              </template>
              <template v-if="detail.simulator?.staged_segment_count">
                ，录中暂存 {{ detail.simulator.staged_segment_count }} 段
              </template>
              ）
            </span>
          </h4>
        </div>
        <el-table
          v-if="detail.simulator_volumes && detail.simulator_volumes.length > 0"
          :data="detail.simulator_volumes"
          row-key="volume_index"
          size="small"
          border
          class="gap-bottom"
        >
          <el-table-column label="成片" min-width="130">
            <template #default="{ row }">
              <span>{{ row.file_name }}</span>
              <el-tag v-if="row.contains_interrupted && row.kind === 'normal'" type="warning" size="small" effect="plain" class="gap-left">含中断续接</el-tag>
              <el-tag v-if="row.degraded_from_merge" type="warning" size="small" effect="plain" class="gap-left">合卷降级直发</el-tag>
            </template>
          </el-table-column>
          <el-table-column label="状态" width="116">
            <template #default="{ row }">
              <el-tag :type="simVolumeStateType(row.state)" size="small">{{ simVolumeStateLabel(row.state) }}</el-tag>
            </template>
          </el-table-column>
          <el-table-column label="时长 / 大小" min-width="126">
            <template #default="{ row }">
              {{ fmtDuration(row.duration_sec) }} / {{ fmtSizeBytes(row.size_bytes) }}
            </template>
          </el-table-column>
          <el-table-column label="来源与质量" min-width="160">
            <template #default="{ row }">
              <span class="muted">来源 {{ row.source_count }} 段</span>
              <QualityFlags v-if="row.quality_flags.length" :flags="row.quality_flags" />
            </template>
          </el-table-column>
          <el-table-column label="操作" width="110">
            <template #default="{ row }">
              <el-button
                v-if="row.can_recheck"
                link
                type="primary"
                size="small"
                :disabled="!canControl"
                @click="recheckSimVolume(row.volume_index, row.file_name, row.recheck_version, row.recheck_job_id, row.recheck_segment_index)"
              >重新校验</el-button>
              <span v-else class="muted">—</span>
            </template>
          </el-table-column>
        </el-table>
        <div v-if="detail.simulator_jobs.length > 1" class="attempt-tabs gap-bottom">
          <el-button
            v-for="(j, idx) in detail.simulator_jobs"
            :key="j.id"
            size="small"
            :type="selectedJobId === j.id ? 'primary' : 'default'"
            :plain="selectedJobId !== j.id"
            @click="selectedJobId = j.id"
          >
            第 {{ detail.simulator_jobs.length - idx }} 次 · {{ shortId(j.id) }} · {{ jobStatusLabel(j.status) }}
            <span v-if="j.vmindex !== null"> (#{{ j.vmindex }})</span>
            <span class="attempt-time"> {{ fmtTime(j.started_at || j.created_at) }} ～ {{ j.ended_at ? fmtTime(j.ended_at) : '进行中' }}</span>
          </el-button>
        </div>
        <JobDetail v-if="selectedJobId" :job-id="selectedJobId" embedded @log="$emit('log', $event)" />
      </template>

      <!-- 区块 2：原始流旁路录制 -->
      <template v-if="detail.origin_detail">
        <div class="section-head">
          <h4>原始流旁路录制</h4>
          <div class="action-group">
            <el-button
              v-if="onLocalConsole() && detail.origin_detail.directory"
              size="small"
              :disabled="connection.ok !== true || openingOrigin"
              :loading="openingOrigin"
              @click="openOriginFolder"
            >
              打开原始流目录
            </el-button>
          </div>
        </div>
        <el-alert
          v-if="detail.origin_detail.permanent_error?.code === 'stopped_by_user'"
          type="info"
          title="原始流已手动停止"
          :closable="false"
          show-icon
          class="gap-bottom"
        />
        <el-alert
          v-else-if="detail.origin_detail.permanent_error"
          type="error"
          :title="`原始流永久异常：${reasonLabel(detail.origin_detail.permanent_error)}`"
          :closable="false"
          show-icon
          class="gap-bottom"
        />
        <el-alert
          v-if="detail.origin_detail.cleanup_warning_volumes > 0"
          type="warning"
          :title="`有 ${detail.origin_detail.cleanup_warning_volumes} 卷存在源段或临时目录清理告警，请查看下方分卷表`"
          :closable="false"
          show-icon
          class="gap-bottom"
        />
        <el-descriptions :column="2" size="small" border class="gap-bottom">
          <el-descriptions-item label="状态">
            <el-tag :type="originStateType(detail.origin_detail.state)" size="small">
              {{ originStateLabel(detail.origin_detail.state) }}
            </el-tag>
            <span v-if="detail.origin_detail.disk_stopped" class="warn-text gap-left">（磁盘空间不足已停拉）</span>
          </el-descriptions-item>
          <el-descriptions-item label="画质与分辨率">
            {{ detail.origin_detail.actual_label || '—' }} {{ detail.origin_detail.actual_resolution || '' }}
            <span class="muted gap-left">期望 {{ tierRangeText(detail.origin_detail.target_min_tier, detail.origin_detail.target_max_tier) }}</span>
          </el-descriptions-item>
          <el-descriptions-item label="分卷统计">
            已发布 {{ detail.origin_detail.published_volumes }} 卷
            <span v-if="detail.origin_detail.pending_volumes"> · 待处理 {{ detail.origin_detail.pending_volumes }}</span>
            <span v-if="detail.origin_detail.failed_volumes" class="warn-text"> · 失败 {{ detail.origin_detail.failed_volumes }}</span>
          </el-descriptions-item>
          <el-descriptions-item label="重连与缺口">
            重连 {{ detail.origin_detail.reconnect_count }} 次 · 估测缺口 {{ Math.round(detail.origin_detail.estimated_gap_sec) }} 秒
            <span v-if="detail.origin_detail.hls_missing_segments"> · HLS 缺片 {{ detail.origin_detail.hls_missing_segments }}</span>
          </el-descriptions-item>
          <el-descriptions-item
            v-if="detail.origin_detail.last_error && detail.origin_detail.last_error.code !== 'stopped_by_user'"
            label="最近异常"
            :span="2"
          >
            <span class="warn-text">{{ reasonLabel(detail.origin_detail.last_error) }}</span>
          </el-descriptions-item>
        </el-descriptions>

        <el-table :data="detail.origin_detail.volumes" row-key="volume_index" size="small" border empty-text="尚未生成分卷" class="gap-bottom">
          <el-table-column label="分卷" width="90">
            <template #default="{ row }">{{ row.file_name }}</template>
          </el-table-column>
          <el-table-column label="状态" width="110">
            <template #default="{ row }">
              <el-tag :type="originVolumeStateType(row.state)" size="small">{{ originVolumeStateLabel(row.state) }}</el-tag>
            </template>
          </el-table-column>
          <el-table-column label="时长 / 大小" min-width="130">
            <template #default="{ row }">
              {{ fmtDuration(row.duration_sec) }} / {{ fmtSizeBytes(row.size_bytes) }}
            </template>
          </el-table-column>
          <el-table-column label="源段清理" width="96">
            <template #default="{ row }">
              <span v-if="row.sources_cleaned">已清理</span>
              <span v-else-if="row.cleanup_warning" class="warn-text">清理告警</span>
              <span v-else class="muted">待清理</span>
            </template>
          </el-table-column>
          <el-table-column label="异常、重试与清理说明" min-width="200">
            <template #default="{ row }">
              <div v-if="row.error" class="warn-text">{{ reasonLabel(row.error) }}</div>
              <div v-if="row.io_attempts > 0 || row.retry_at" class="muted">
                重试 {{ row.io_attempts }} 次<span v-if="row.retry_at"> · 下次 {{ fmtTime(row.retry_at) }}</span>
              </div>
              <span v-if="!row.error && !row.io_attempts && !row.retry_at">—</span>
            </template>
          </el-table-column>
          <el-table-column label="操作" width="150">
            <template #default="{ row }">
              <div v-if="row.can_retry || (onLocalConsole() && row.can_cleanup)" class="action-group">
                <el-button
                  v-if="row.can_retry"
                  link
                  type="primary"
                  size="small"
                  :disabled="!canControl || Boolean(originActionKey)"
                  :loading="originActionKey === `vol:retry:${row.volume_index}`"
                  @click="retryOriginVolume(row.volume_index, row.file_name)"
                >
                  重试合卷
                </el-button>
                <el-button
                  v-if="onLocalConsole() && row.can_cleanup"
                  link
                  type="danger"
                  size="small"
                  :disabled="!canControl || Boolean(originActionKey)"
                  :loading="originActionKey === `vol:clean:${row.volume_index}`"
                  @click="cleanupOriginVolume(row.volume_index, row.file_name)"
                >
                  清理源段
                </el-button>
              </div>
              <span v-else-if="row.state === 'failed' && row.sources_cleaned" class="muted">已人工清理</span>
              <span v-else class="muted">—</span>
            </template>
          </el-table-column>
        </el-table>

        <template v-if="detail.origin_detail.failed_segments && detail.origin_detail.failed_segments.length > 0">
          <div class="section-head">
            <h5>未分卷失败源段（永不自动删除，可手动重试或在本机清理）</h5>
          </div>
          <el-table
            :data="detail.origin_detail.failed_segments"
            :row-key="(r: any) => `${r.run_seq}:${r.part_seq}`"
            size="small"
            border
            class="gap-bottom"
          >
            <el-table-column label="源段文件" min-width="140">
              <template #default="{ row }">{{ row.file_name }}</template>
            </el-table-column>
            <el-table-column label="大小" width="100">
              <template #default="{ row }">{{ fmtSizeBytes(row.size_bytes) }}</template>
            </el-table-column>
            <el-table-column label="状态" width="105">
              <template #default="{ row }">
                <el-tag :type="row.state === 'manual_cleaned' ? 'info' : 'danger'" size="small">
                  {{ row.state === 'manual_cleaned' ? '已人工清理' : '探测失败' }}
                </el-tag>
              </template>
            </el-table-column>
            <el-table-column label="异常说明" min-width="180">
              <template #default="{ row }">
                <span v-if="row.error" class="warn-text">{{ reasonLabel(row.error) }}</span>
                <span v-else>—</span>
              </template>
            </el-table-column>
            <el-table-column label="操作" width="150">
              <template #default="{ row }">
                <div v-if="row.can_retry || (onLocalConsole() && row.can_cleanup)" class="action-group">
                  <el-button
                    v-if="row.can_retry"
                    link
                    type="primary"
                    size="small"
                    :disabled="!canControl || Boolean(originActionKey)"
                    :loading="originActionKey === `seg:retry:${row.run_seq}:${row.part_seq}`"
                    @click="retryOriginSegment(row.run_seq, row.part_seq, row.file_name)"
                  >
                    重试合卷
                  </el-button>
                  <el-button
                    v-if="onLocalConsole() && row.can_cleanup"
                    link
                    type="danger"
                    size="small"
                    :disabled="!canControl || Boolean(originActionKey)"
                    :loading="originActionKey === `seg:clean:${row.run_seq}:${row.part_seq}`"
                    @click="cleanupOriginSegment(row.run_seq, row.part_seq, row.file_name)"
                  >
                    清理源段
                  </el-button>
                </div>
                <span v-else class="muted">已人工清理</span>
              </template>
            </el-table-column>
          </el-table>
        </template>
      </template>

      <!-- 区块 3：伴随采集 -->
      <template v-if="detail.companion_detail">
        <div class="section-head">
          <h4>伴随采集</h4>
          <div class="action-group">
            <router-link
              v-if="detail.companion_detail.room_id"
              :to="`/rooms/${encodeURIComponent(detail.target_id)}/${encodeURIComponent(detail.companion_detail.room_id)}`"
              class="room-shortcut-link"
            >
              <el-button size="small" type="primary" plain>查看房间数据</el-button>
            </router-link>
            <el-button
              v-if="onLocalConsole() && detail.companion_detail.directory && detail.companion_detail.room_id"
              size="small"
              :disabled="connection.ok !== true || openingCompanion"
              :loading="openingCompanion"
              @click="openCompanionFolder"
            >
              打开伴随目录
            </el-button>
          </div>
        </div>
        <el-alert
          v-if="detail.companion_detail.state === 'collecting_guest'"
          type="warning"
          show-icon
          :closable="false"
          style="margin-bottom: 10px"
          title="当前处于纯游客降级采集中（暂缺需登录的礼物与千钻排行），请在本机「主播 → 伴随与凭据」配置或核验抖音网页凭据，恢复后将自动无感切回登录态。"
        />
        <el-descriptions :column="2" size="small" border>
          <el-descriptions-item label="采集状态">
            <el-tag :type="companionStateType(detail.companion_detail.state)" size="small">
              {{ companionStateLabel(detail.companion_detail.state) }}
            </el-tag>
            <el-tag
              v-if="companionChannelModeLabel(detail.companion_detail.channel_mode)"
              :type="detail.companion_detail.channel_mode === 'guest_degraded' ? 'warning' : 'info'"
              size="small"
              effect="plain"
              class="gap-left"
            >
              {{ companionChannelModeLabel(detail.companion_detail.channel_mode) }}
            </el-tag>
            <span v-if="!detail.companion_detail.enabled" class="muted gap-left">（主播开关已关闭）</span>
          </el-descriptions-item>
          <el-descriptions-item label="已记互动消息">{{ detail.companion_detail.message_count }} 条</el-descriptions-item>
          <el-descriptions-item label="千钻排行">
            变更 {{ detail.companion_detail.thousand_changes }} 次
            <span class="muted gap-left">更新于 {{ fmtTime(detail.companion_detail.thousand_updated_at) }}</span>
          </el-descriptions-item>
          <el-descriptions-item label="34 榜单">
            变更 {{ detail.companion_detail.audience34_changes }} 次
            <span class="muted gap-left">更新于 {{ fmtTime(detail.companion_detail.audience34_updated_at) }}</span>
          </el-descriptions-item>
          <el-descriptions-item label="中断缺口">{{ detail.companion_detail.gap_count }} 次</el-descriptions-item>
          <el-descriptions-item label="异常提示">
            <span v-if="detail.companion_detail.last_error" class="warn-text">{{ reasonLabel(detail.companion_detail.last_error) }}</span>
            <span v-else>—</span>
          </el-descriptions-item>
        </el-descriptions>
      </template>

      <SessionPostingDialog
        v-if="posting && onLocalConsole() && detail.session_key"
        v-model="posting"
        :target-id="detail.target_id"
        :nickname="displayName"
        :session-key="detail.session_key"
      />
    </template>
    <el-skeleton v-else-if="!error" :rows="5" />
  </div>
</template>

<style scoped>
.top-bar {
  margin-bottom: 10px;
}
.title-group,
.action-group,
.attempt-tabs {
  display: flex;
  flex-wrap: wrap;
  align-items: center;
  gap: 8px;
}
.gap-bottom {
  margin-bottom: 12px;
}
.gap-left {
  margin-left: 6px;
}
</style>
