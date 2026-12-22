<script setup lang="ts">
import { computed, ref, watch } from 'vue'
import { ElMessage } from 'element-plus'
import { api } from '../api'
import { roomsApi } from '../api/rooms'
import { onLocalConsole } from '../api/segmentUploads'
import type { DiagnosticState, JobDetail, Segment } from '../api/types'
import { fmtDuration, fmtFps, fmtTime } from '../format'
import { endText, heartbeatAge, jobName, STALE_HEARTBEAT_SEC } from '../jobs'
import { companionStateLabel, companionStateType, eventLabel, identityLabel, identityType, jobStatusLabel, jobStatusType, reasonLabel, TERMINAL_JOB_STATUSES } from '../labels'
import { actionTick, canControl, connection, errorText, tick } from '../poller'
import { ops } from '../operations'
import CopyText from './CopyText.vue'
import SegmentTable from './SegmentTable.vue'
import SessionPostingDialog from './SessionPostingDialog.vue'

const props = defineProps<{ jobId: string; embedded?: boolean }>()
defineEmits<{ log: [jobId: string] }>()

const job = ref<JobDetail | null>(null)
const segments = ref<Segment[]>([])
const segTotal = ref(0)
const segPage = ref(1)
const posting = ref(false)
const SEG_SIZE = 20
const error = ref('')
let busy = false
const diagnostic = ref<DiagnosticState | null>(null)
const controlling = ref(false)
const openingCompanion = ref(false)
let controlGeneration = 0

function retryArchive(jobId: string) {
  ops.start('reconcile', jobId, '重试归档', (key) => api.retryArchive(jobId, key))
}

async function openCompanionFolder() {
  const target = job.value
  if (!onLocalConsole() || !target?.companion?.room_id || connection.ok !== true || openingCompanion.value) return
  openingCompanion.value = true
  try {
    await roomsApi.openFolder(target.target_id, target.companion.room_id)
    ElMessage.success('已发送打开伴随目录请求，请在录制机桌面确认')
  } catch (err: any) {
    ElMessage.error(err?.message || '打开伴随目录失败')
  } finally {
    setTimeout(() => { openingCompanion.value = false }, 1500)
  }
}

async function control(enabled?: boolean) {
  const generation = ++controlGeneration
  const id = props.jobId
  controlling.value = true
  try {
    const result = enabled !== undefined && diagnostic.value
      ? await api.setDiagnostics(id, diagnostic.value, enabled)
      : await api.diagnostics(id)
    if (generation === controlGeneration) diagnostic.value = result
  } catch {
    if (generation === controlGeneration) diagnostic.value = null
  } finally {
    if (generation === controlGeneration) controlling.value = false
  }
}

async function load() {
  if (busy) return
  busy = true
  const jobId = props.jobId
  try {
    const [detail, page] = await Promise.all([
      api.job(jobId),
      api.segments({ job_id: jobId, limit: SEG_SIZE, offset: (segPage.value - 1) * SEG_SIZE }),
    ])
    if (jobId !== props.jobId) return
    job.value = detail
    if (['starting', 'running'].includes(detail.status) && !controlling.value &&
        (!diagnostic.value || (detail.diagnostics?.revision ?? 0) > diagnostic.value.revision)) void control()
    segments.value = page.items
    segTotal.value = page.total
    error.value = ''
  } catch (e) {
    error.value = errorText(e)
  } finally {
    busy = false
  }
}

const shouldAutoPoll = computed(() => {
  const current = job.value
  if (!current) return true
  if (!TERMINAL_JOB_STATUSES.has(current.status)) return true
  if (current.archive_problem || current.automatic_retry) return true
  if (current.file_progress && (current.file_progress.pending > 0 || current.file_progress.cleanup > 0)) return true
  return false
})

watch(() => props.jobId, () => {
  posting.value = false
  controlGeneration++
  diagnostic.value = null
  controlling.value = false
  job.value = null
  segments.value = []
  segPage.value = 1
  void load()
}, { immediate: true })
watch(tick, () => {
  if (shouldAutoPoll.value) void load()
})
watch(actionTick, () => {
  if (!shouldAutoPoll.value) void load()
})
watch(segPage, () => void load())
</script>

<template>
  <div class="job-detail">
    <el-alert v-if="error" type="error" :title="error" :closable="false" show-icon />
    <template v-if="job">
      <el-alert v-if="job.account_expired" type="warning" :closable="false" show-icon
        title="录制期间检测到模拟器账号登录失效。游客仍能观看时会继续录制。" />
      <el-alert v-if="job.posting_decision" type="warning" :closable="false" :title="job.posting_decision" />
      <div v-if="job.instance_wait?.seconds != null" class="muted">
        从申请实例到首帧用时 {{ job.instance_wait.seconds.toFixed(1) }} 秒
      </div>
      <div v-if="job.file_progress && (job.file_progress.pending || job.file_progress.cleanup)" class="file-progress">
        <strong>后台收尾</strong>　剩余 {{ job.file_progress.pending }} 片
        <span v-if="job.file_progress.oldest">，最早交接于 {{ fmtTime(job.file_progress.oldest) }}</span>
        <span v-if="job.file_progress.cleanup">，{{ job.file_progress.cleanup }} 份副本待清理</span>
        <div class="muted">副本占用 {{ ((job.file_progress.work_bytes || 0) / 1048576).toFixed(1) }} MB
          <span v-if="job.file_progress.free_bytes != null"> · 上次检查磁盘剩余 {{ (job.file_progress.free_bytes / 1073741824).toFixed(1) }} GB</span>
        </div>
      </div>
      <div v-if="!embedded && !shouldAutoPoll" class="section-head">
        <span class="muted">任务已完结，已暂停自动轮询</span>
        <el-button size="small" class="manual-refresh-btn" @click="load">刷新</el-button>
      </div>
      <div v-if="job.automatic_retry" :class="{ 'warn-text': job.automatic_retry.alert }">
        {{ job.automatic_retry.alert ? '长时间未恢复，仍在自动重试' : '正在自动重试' }} · 下次复查 {{ fmtTime(job.automatic_retry.due) }}
      </div>
      <template v-if="!embedded && onLocalConsole() && job.session_key">
        <el-button link type="primary" @click="posting = true">查看本场录像与合投</el-button>
        <SessionPostingDialog v-if="posting" v-model="posting" :target-id="job.target_id" :nickname="jobName(job)" :session-key="job.session_key" />
      </template>
      <el-alert v-if="job.archive_problem" type="error" :title="job.archive_problem" :closable="false" show-icon>
        <el-button size="small" :disabled="!canControl || job.reconcile_requested" :loading="ops.busy(job.id, 'reconcile')"
          @click="retryArchive(job.id)">重试归档</el-button>
      </el-alert>
      <el-descriptions :column="2" size="small" border>
        <el-descriptions-item label="任务 ID"><CopyText :text="job.id" /></el-descriptions-item>
        <el-descriptions-item label="主播">{{ jobName(job) }}</el-descriptions-item>
        <el-descriptions-item label="状态">
          <el-tag :type="jobStatusType(job.status)" size="small">{{ jobStatusLabel(job.status) }}</el-tag>
          <span v-if="job.window_check_pending" class="warn-text">窗口状态待核对</span>
          <span v-if="job.reconcile_requested" class="muted">（已请求对账）</span>
        </el-descriptions-item>
        <el-descriptions-item label="实例">{{ job.vmindex ?? '—' }}</el-descriptions-item>
        <el-descriptions-item label="创建时间">{{ fmtTime(job.created_at) }}</el-descriptions-item>
        <el-descriptions-item label="Worker 拉起">{{ fmtTime(job.started_at) }}</el-descriptions-item>
        <el-descriptions-item label="实际开录">{{ fmtTime(job.recording_started_at) }}</el-descriptions-item>
        <el-descriptions-item label="结束时间">{{ fmtTime(job.ended_at) }}</el-descriptions-item>
        <el-descriptions-item label="中断、恢复与停止">{{ endText(job) }}</el-descriptions-item>
        <el-descriptions-item label="已录时长">{{ fmtDuration(job.elapsed_sec) }}</el-descriptions-item>
        <el-descriptions-item label="帧率">{{ fmtFps(job.fps) }}</el-descriptions-item>
        <el-descriptions-item label="身份核验">
          <el-tag v-if="job.room_identity_status" :type="identityType(job.room_identity_status)" size="small">{{ identityLabel(job.room_identity_status) }}</el-tag>
          <span v-else>—</span>
          <span class="muted">（最近报告）</span>
          <div v-if="job.room_identity_stale" class="warn-text">确认依据已过期或尚未取得</div>
          <div v-if="job.room_identity_reason">{{ reasonLabel({ code: job.room_identity_reason, detail: null }) }}</div>
        </el-descriptions-item>
        <el-descriptions-item label="最近核对">{{ fmtTime(job.room_identity_checked_at) }}</el-descriptions-item>
        <el-descriptions-item label="最近确认身份">{{ fmtTime(job.room_identity_confirmed_at) }}</el-descriptions-item>
        <el-descriptions-item v-if="['starting', 'running'].includes(job.status)" label="详细日志">
          <el-switch v-if="diagnostic" :model-value="diagnostic.enabled" :disabled="controlling"
            @change="control($event === true)" />
          <span v-else>状态待确认</span>
        </el-descriptions-item>
        <el-descriptions-item v-if="job.diagnostics?.problem" label="日志提示">
          {{ job.diagnostics.problem }}
          （缺失明细 {{ job.diagnostics.dropped.detail ?? 0 }} 条，摘要 {{ job.diagnostics.dropped.summary ?? 0 }} 条，
          错误 {{ job.diagnostics.dropped.error ?? 0 }} 条）
        </el-descriptions-item>
        <el-descriptions-item label="报告时证据年龄">{{ fmtDuration(job.room_identity_age_sec) }}</el-descriptions-item>
        <el-descriptions-item label="最近心跳">
          {{ fmtTime(job.heartbeat_at) }}
          <span v-if="(heartbeatAge(job, connection.system?.server_time) ?? 0) > STALE_HEARTBEAT_SEC" class="warn-text">
            （{{ heartbeatAge(job, connection.system?.server_time) }} 秒前）
          </span>
        </el-descriptions-item>
      </el-descriptions>

      <template v-if="!embedded && job.companion">
        <div class="section-head">
          <h4>本场伴随采集</h4>
          <div class="section-head-actions">
            <router-link
              v-if="job.companion.room_id"
              :to="`/rooms/${encodeURIComponent(job.target_id)}/${encodeURIComponent(job.companion.room_id)}`"
              class="room-shortcut-link"
            >
              <el-button size="small" type="primary" plain>查看房间数据</el-button>
            </router-link>
            <el-button
              v-if="onLocalConsole() && job.companion.directory && job.companion.room_id"
              size="small"
              :disabled="connection.ok !== true || openingCompanion"
              :loading="openingCompanion"
              @click="openCompanionFolder"
            >
              打开目录
            </el-button>
          </div>
        </div>
        <el-descriptions :column="2" size="small" border>
          <el-descriptions-item label="采集状态">
            <el-tag :type="companionStateType(job.companion.state)" size="small">
              {{ companionStateLabel(job.companion.state) }}
            </el-tag>
            <span v-if="!job.companion.enabled" class="muted gap-left">（主播开关已关闭）</span>
          </el-descriptions-item>
          <el-descriptions-item label="已记互动消息">{{ job.companion.message_count }} 条</el-descriptions-item>
          <el-descriptions-item label="千钻排行">
            变更 {{ job.companion.thousand_changes }} 次
            <span class="muted gap-left">更新于 {{ fmtTime(job.companion.thousand_updated_at) }}</span>
          </el-descriptions-item>
          <el-descriptions-item label="34 榜单">
            变更 {{ job.companion.audience34_changes }} 次
            <span class="muted gap-left">更新于 {{ fmtTime(job.companion.audience34_updated_at) }}</span>
          </el-descriptions-item>
          <el-descriptions-item label="中断缺口">{{ job.companion.gap_count }} 次</el-descriptions-item>
          <el-descriptions-item label="异常提示">
            <span v-if="job.companion.last_error" class="warn-text">{{ reasonLabel(job.companion.last_error) }}</span>
            <span v-else>—</span>
          </el-descriptions-item>
        </el-descriptions>
      </template>

      <div class="section-head">
        <h4>最近事件</h4>
        <el-button size="small" @click="$emit('log', job.id)">查看日志</el-button>
      </div>
      <el-table :data="job.recent_events" size="small" max-height="260" empty-text="暂无事件">
        <el-table-column label="时间" min-width="130">
          <template #default="{ row }">{{ fmtTime(row.timestamp ?? row.received_at) }}</template>
        </el-table-column>
        <el-table-column label="事件" min-width="110">
          <template #default="{ row }">{{ eventLabel(row.event) }}</template>
        </el-table-column>
        <el-table-column label="动作" min-width="90">
          <template #default="{ row }">{{ row.action ?? '—' }}</template>
        </el-table-column>
        <el-table-column label="原因" min-width="140">
          <template #default="{ row }">{{ reasonLabel(row.reason) }}
            <div v-if="row.review_directory">身份待核对，原件目录 {{ row.review_directory }}</div>
          </template>
        </el-table-column>
        <el-table-column label="阶段" min-width="80">
          <template #default="{ row }">{{ row.phase ?? '—' }}</template>
        </el-table-column>
        <el-table-column label="尝试" width="60">
          <template #default="{ row }">{{ row.attempt ?? '—' }}</template>
        </el-table-column>
      </el-table>

      <div class="section-head"><h4>切片（{{ segTotal }}）</h4></div>
      <SegmentTable :items="segments" :show-job="false" />
      <el-pagination
        v-if="segTotal > SEG_SIZE"
        v-model:current-page="segPage"
        :page-size="SEG_SIZE"
        :total="segTotal"
        layout="prev, pager, next"
        size="small"
      />
    </template>
    <el-skeleton v-else-if="!error" :rows="4" />
  </div>
</template>
