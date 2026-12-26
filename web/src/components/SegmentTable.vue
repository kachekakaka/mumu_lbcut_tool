<script setup lang="ts">
import { ref } from 'vue'
import { ElMessage, ElMessageBox } from 'element-plus'
import { api } from '../api'
import type { Segment, SegmentVerification } from '../api/types'
import { copyText } from '../clipboard'
import { fmtDuration, fmtSize, fmtTime, shortId } from '../format'
import { reasonLabel, segmentStatusLabel, segmentStatusType } from '../labels'
import { canControl, connection } from '../poller'
import { ops } from '../operations'
import QualityFlags from './QualityFlags.vue'

const props = withDefaults(
  defineProps<{
    items: Segment[]
    uploadEnabled?: boolean
    playbackEnabled?: boolean
    playingKey?: string
    grouped?: boolean
    compact?: boolean
    showJob?: boolean
    focusJob?: string
    focusIndex?: number | null
  }>(),
  { uploadEnabled: false, playbackEnabled: false, playingKey: '', grouped: false, compact: false, showJob: true, focusJob: '', focusIndex: null },
)
const emit = defineEmits<{ play: [row: Segment] }>()

function canPlaySegment(row: Segment): boolean {
  if (!props.playbackEnabled || !row.file_path || row.verification?.unavailable) return false
  if (row.status !== 'finished' && row.status !== 'aborted') return false
  if (row.verification && !['staged', 'archived', 'held', 'historical'].includes(row.verification.state)) return false
  return true
}

const rowClass = ({ row }: { row: Segment }) =>
  props.focusJob && row.job_id === props.focusJob && row.segment_index === props.focusIndex ? 'focus-row' : ''

const openingKey = ref<string | null>(null)
const subject = (row: Segment) => `${row.job_id}:${row.segment_index}`

function messages(check: SegmentVerification) {
  const shown = new Set<string>()
  const headline = check.first?.stage + (check.first?.kind === 'timeout' ? '超时' : '')
  for (const message of [check.detail, check.first?.detail, check.latest?.detail, check.original_reason]) {
    if (message && message !== headline && ![...shown].some(item => item.includes(message))) shown.add(message)
  }
  return [...shown]
}

async function operate(row: Segment, action: 'recheck' | 'mark-review') {
  const check = row.verification
  if (!check?.actions.includes(action) || !canControl.value || ops.busy(subject(row))) return
  const title = action === 'recheck' ? '重新校验' : '转为待核对'
  if (action === 'mark-review') {
    try {
      await ElMessageBox.confirm('这片将停止自动复验并保留原片。本场不再自动投稿，正在进行的录制会继续。', title,
        { confirmButtonText: title, cancelButtonText: '取消', type: 'warning' })
    } catch { return }
  }
  if (!ops.busy(subject(row))) ops.start(action, subject(row), title,
    key => api.segmentOperation(row.job_id, row.segment_index, action, check.version, key))
}
const playbackLabels = { pending: '待核验', failed: '校验失败', changed: '文件已变化',
  missing: '文件不可用', conflict: '校验记录不一致，待核对' }

function clipDuration(row: Segment) {
  if (row.status !== 'aborted' && row.status !== 'tail_pending') return fmtDuration(row.duration_sec)
  if (row.playback_state === 'verified' && row.playable_duration_sec != null)
    return fmtDuration(row.playable_duration_sec).replace(/^0:/, '')
  return playbackLabels[row.playback_state as keyof typeof playbackLabels] ?? '待核验'
}

function interruptionText(row: Segment): string | null {
  if (row.verification && !row.interruption_reason) return null
  if (row.interruption_reason) return reasonLabel(row.interruption_reason)
  return row.status === 'aborted' ? '原因未记录' : null
}

async function copyPath(row: Segment) {
  let path: string
  try {
    path = await api.segmentPath(row.job_id, row.segment_index)
  } catch (err) {
    ElMessage.error(err instanceof Error ? err.message : '切片文件不可用')
    return
  }
  if (await copyText(path)) {
    ElMessage.success('已复制')
  } else {
    await ElMessageBox.alert(path, '请手动复制', { confirmButtonText: '关闭' }).catch(() => undefined)
  }
}

async function handleOpenFolder(row: Segment) {
  const key = `${row.job_id}:${row.segment_index}`
  if (connection.ok !== true || openingKey.value) return
  openingKey.value = key
  try {
    await api.openSegmentFolder(row.job_id, row.segment_index)
    const isLocal = typeof window !== 'undefined' && ['localhost', '127.0.0.1', '::1'].includes(window.location.hostname)
    if (isLocal) {
      ElMessage.success('已发送打开目录请求，请在本机桌面确认')
    } else {
      ElMessage.success('已向录制机发送打开目录请求，请在录制机桌面确认')
    }
  } catch (err: any) {
    ElMessage.error(err?.message || '打开目录失败')
  } finally {
    setTimeout(() => {
      if (openingKey.value === key) {
        openingKey.value = null
      }
    }, 1500)
  }
}
</script>

<template>
  <el-table :data="items" :row-key="(r: Segment) => `${r.job_id}:${r.segment_index}`" :row-class-name="rowClass" size="small" stripe>
    <el-table-column v-if="showJob" label="主播" min-width="120">
      <template #default="{ row }">{{ row.nickname || row.target_raw || row.target_id }}</template>
    </el-table-column>
    <el-table-column v-if="showJob" label="任务" min-width="90">
      <template #default="{ row }">
        <router-link :to="{ path: '/jobs', query: { job: row.job_id } }">{{ shortId(row.job_id) }}</router-link>
      </template>
    </el-table-column>
    <el-table-column prop="segment_index" :label="grouped ? '切片' : '序号'" :width="grouped ? 94 : 68">
      <template #default="{ row }">
        <div>{{ grouped ? '切片 ' + String(row.segment_index).padStart(3, '0') : row.segment_index }}</div>
        <el-tag v-if="row.is_final" size="small" type="info" effect="plain" class="final-tag">末片</el-tag>
      </template>
    </el-table-column>
    <el-table-column label="状态" min-width="104">
      <template #default="{ row }">
        <el-tag :type="segmentStatusType(row.status)" size="small">{{ row.verification?.state === 'archived'
          ? segmentStatusLabel(row.status) : row.verification?.label ?? segmentStatusLabel(row.status) }}</el-tag>
        <div v-if="row.verification?.cleanup" class="warn-text">清理待重试</div>
        <div v-if="row.verification?.needs_attention" class="warn-text">长时间未恢复，仍在重试</div>
        <div v-if="row.verification?.recheck_reason" class="muted">暂不能复验 · {{ row.verification.recheck_reason }}</div>
        <div v-if="row.verification?.actions.length" class="media-actions">
          <el-button v-for="action in row.verification.actions" :key="action" link type="primary" size="small"
            :disabled="!canControl || ops.busy(subject(row))" @click.stop="operate(row, action)">
            {{ action === 'recheck' ? '重新校验' : '转为待核对' }}
          </el-button>
        </div>
      </template>
    </el-table-column>
    <el-table-column v-if="!compact" label="开始时间" min-width="124">
      <template #default="{ row }">{{ fmtTime(row.started_at ?? row.created_at) }}</template>
    </el-table-column>
    <el-table-column label="时长 / 大小" min-width="104">
      <template #default="{ row }">
        <div>{{ clipDuration(row) }}</div>
        <div class="muted">{{ fmtSize(row.file_size_mb) }}</div>
        <small v-if="row.playback_error && !row.verification" class="playback-error">{{ row.playback_error }}</small>
      </template>
    </el-table-column>
    <el-table-column v-if="!compact" label="质量标记" min-width="116">
      <template #default="{ row }">
        <div v-if="row.verification?.has_audio === true">双轨</div>
        <div v-if="row.verification?.audio_action">{{ row.verification.audio_action }}</div>
        <div v-for="warning in row.verification?.warnings" :key="warning" class="warn-text">{{ warning }}</div>
        <QualityFlags :flags="row.quality_flags" :saved-offline-tail="row.saved_offline_tail" :resolved="row.verification?.identity_resolved" />
      </template>
    </el-table-column>
    <el-table-column v-if="!compact" label="说明" min-width="176">
      <template #default="{ row }">
        <div v-if="interruptionText(row)" class="warn-text">中止：{{ interruptionText(row) }}</div>
        <div v-if="row.resumed_index">短片已保存，已从 {{ String(row.resumed_index).padStart(3, '0') }} 续录</div>
        <div v-if="row.retry_failure">续录尝试中断，原任务正在重试。{{ reasonLabel(row.retry_failure) }}</div>
        <div v-if="row.verification" class="media-detail">
          <div v-if="row.verification.session_eligible">{{ row.verification.single_eligible ? '可随场或单片投稿' : '仅可随场投稿' }}</div>
          <div v-else-if="row.verification.unavailable" class="warn-text">{{ row.verification.unavailable }}</div>
          <div v-if="row.verification.original_reason?.includes('末尾可能漏录')">末尾可能漏录</div>
          <div v-if="row.verification.first">首次失败为{{ row.verification.first.stage }}{{ row.verification.first.kind === 'timeout' ? '超时' : '' }}</div>
          <div v-if="row.verification.cleanup">临时副本待清理{{ row.verification.cleanup.code === 32 ? '，文件仍被占用' : '' }}</div>
          <div v-if="row.verification.next_at">下次复查 {{ fmtTime(row.verification.next_at) }}</div>
          <details>
            <summary>查看详情 · 已尝试 {{ row.verification.attempt }} 次</summary>
            <div v-if="row.verification.attempted_at">最近尝试 {{ fmtTime(row.verification.attempted_at) }}</div>
            <div v-for="message in messages(row.verification)" :key="message">{{ message }}</div>
            <div v-if="row.verification.first?.reap">进程{{ row.verification.first.reap.exited ? '已退出' : '退出待确认' }}
              {{ row.verification.first.reap.errors.join('，') }}</div>
            <div v-if="row.verification.latest && row.verification.latest.at !== row.verification.first?.at">
              最近失败阶段 {{ row.verification.latest.stage }}</div>
            <div v-if="row.verification.cleanup">{{ row.verification.cleanup.detail }}</div>
            <div v-else-if="row.verification.previous_cleanup">之前清理失败，现已处理。{{ row.verification.previous_cleanup.detail }}</div>
            <div v-for="stage in row.verification.trace" :key="stage.stage">{{ stage.stage }} {{ stage.elapsed.toFixed(2) }} / {{ stage.limit }} 秒</div>
            <div v-if="row.verification.origin === 'manual' || row.verification.preserve_reason">保留原件 {{ row.verification.source }}</div>
            <div v-for="(range, kind) in row.verification.bounds" :key="kind">
              {{ String(kind) === 'video' ? '视频' : '音频' }} {{ range[0].toFixed(3) }}～{{ range[1].toFixed(3) }} 秒
            </div>
          </details>
        </div>
        <span v-else-if="row.reason && (!row.retry_failure || row.reason.code !== 'unspecified')
          && (row.interruption_reason?.code !== row.reason.code || row.interruption_reason?.detail !== row.reason.detail)">
          {{ row.reason.code === 'unspecified' ? row.reason.detail : reasonLabel(row.reason) }}
        </span>
        <span v-else-if="!interruptionText(row) && !row.resumed_index && !row.retry_failure" class="muted">—</span>
      </template>
    </el-table-column>
    <el-table-column v-if="uploadEnabled && $slots.upload" label="上传状态" min-width="128">
      <template #default="{ row }"><slot name="upload" :row="row" /></template>
    </el-table-column>
    <el-table-column :label="grouped ? '文件' : '文件路径'" :min-width="grouped ? 146 : 220">
      <template #default="{ row }">
        <div v-if="row.file_path || row.file_hint" class="segment-file-actions">
          <span v-if="row.file_hint">{{ row.file_hint }}</span>
          <span v-if="!grouped" class="file-path-text" :title="row.file_path">{{ row.file_path }}</span>
          <div v-if="!row.verification?.unavailable" class="action-buttons">
            <el-button
              v-if="canPlaySegment(row)"
              link
              type="primary"
              size="small"
              @click.stop="emit('play', row)"
            >
              {{ playingKey === subject(row) ? '关闭回看' : '回看' }}
            </el-button>
            <el-button link type="primary" size="small" @click.stop="copyPath(row)">{{ grouped ? '复制路径' : '复制' }}</el-button>
            <el-button
              link
              type="primary"
              size="small"
              :loading="openingKey === `${row.job_id}:${row.segment_index}`"
              :disabled="connection.ok !== true || openingKey !== null"
              @click.stop="handleOpenFolder(row)"
            >
              打开目录
            </el-button>
          </div>
        </div>
        <span v-else>{{ row.status === 'aborted' ? '文件不可用' : '—' }}</span>
      </template>
    </el-table-column>
  </el-table>
</template>

<style scoped>
.final-tag { margin-top: 3px; }
.media-detail { overflow-wrap: anywhere; }
.media-detail summary { cursor: pointer; color: var(--el-color-primary); }
.media-actions { margin-top: 4px; }
.playback-error { display: block; overflow-wrap: anywhere; }
.segment-file-actions {
  display: flex;
  align-items: center;
  justify-content: space-between;
  width: 100%;
  min-width: 0;
  gap: 8px;
}
.file-path-text {
  flex: 1;
  min-width: 0;
  overflow: hidden;
  text-overflow: ellipsis;
  white-space: nowrap;
}
.action-buttons {
  flex-shrink: 0;
  display: inline-flex;
  align-items: center;
  gap: 4px;
}
</style>
