<script setup lang="ts">
import { computed, onMounted, reactive, ref, watch } from 'vue'
import { useRoute, useRouter } from 'vue-router'
import { ElMessageBox } from 'element-plus'
import { api } from '../api'
import type { Job, SessionTask, Target } from '../api/types'
import { fmtDuration, fmtFps, fmtTime, shortId } from '../format'
import { endText, heartbeatAge, STALE_HEARTBEAT_SEC } from '../jobs'
import {
  companionStateLabel, companionStateType, jobStatusLabel, jobStatusType,
  originStateLabel, originStateType, simMergeStateLabel, simMergeStateType, taskStatusLabel, taskStatusType,
} from '../labels'
import { useMobile } from '../mobile'
import { ops } from '../operations'
import { boolParam, PAGE_SIZES, rangeParams, usePager } from '../pager'
import { canControl, connection, refreshNow, usePageLoader } from '../poller'
import LogDrawer from '../components/LogDrawer.vue'
import TaskDetail from '../components/TaskDetail.vue'

const route = useRoute()
const router = useRouter()
const mobile = useMobile()
const filters = reactive({
  active: route.query.active === 'false' ? 'false' : 'true',
  target_id: typeof route.query.target_id === 'string' && !route.query.session_key ? route.query.target_id : '',
  channel: '',
  has_issue: '',
  range: null as [Date, Date] | null,
})
const items = ref<SessionTask[]>([])
const targetOptions = ref<Target[]>([])
const { page, size, total, query, fit } = usePager()

usePageLoader(async () => {
  const p = await api.tasks({
    ...query(),
    active: filters.active === 'true',
    target_id: filters.target_id || undefined,
    channel: filters.channel || undefined,
    has_issue: boolParam(filters.has_issue),
    ...rangeParams(filters.range),
  })
  items.value = p.items
  fit(p)
})

watch(filters, () => {
  page.value = 1
  void refreshNow()
}, { deep: true })

async function loadTargets() {
  try {
    targetOptions.value = (await api.targets({ limit: 200 })).items
  } catch {
    // 下拉选项读取失败不影响任务列表
  }
}
onMounted(loadTargets)

const detailJobId = computed(() => (typeof route.query.job === 'string' && route.query.job ? route.query.job : null))
const detailTargetId = computed(() => (typeof route.query.target_id === 'string' && typeof route.query.session_key === 'string' && route.query.session_key ? route.query.target_id : null))
const detailSessionKey = computed(() => (typeof route.query.session_key === 'string' && route.query.session_key ? route.query.session_key : null))
const detailOpen = computed({
  get: () => Boolean(detailJobId.value || (detailTargetId.value && detailSessionKey.value)),
  set: (open: boolean) => {
    if (!open) {
      void router.replace({
        path: '/jobs',
        query: {
          ...route.query,
          job: undefined,
          session_key: undefined,
          target_id: filters.target_id || undefined,
        },
      })
    }
  },
})

const drawerTitle = computed(() => {
  if (detailJobId.value) return `场次任务详情 · ${shortId(detailJobId.value)}`
  if (detailSessionKey.value) return `场次任务详情 · ${shortId(detailSessionKey.value)}`
  return '场次任务详情'
})

function openDetail(task: SessionTask) {
  void router.replace({
    path: '/jobs',
    query: {
      ...route.query,
      job: undefined,
      target_id: task.target_id,
      session_key: task.session_key,
    },
  })
}

const logOpen = ref(false)
const logJob = ref<string | null>(null)
function openLog(jobId: string) {
  logJob.value = jobId
  logOpen.value = true
}

function taskName(task: SessionTask): string {
  return task.nickname || task.target_raw || task.target_id
}

function staleSeconds(job: Job): number | null {
  if (job.status !== 'running') return null
  const age = heartbeatAge(job, connection.system?.server_time)
  return age !== null && age > STALE_HEARTBEAT_SEC ? age : null
}

function issueText(task: SessionTask): string {
  if (task.issue_summary) return task.issue_summary
  if (task.simulator) return endText(task.simulator.latest_job)
  return '—'
}

function onDetailLoaded(detail: { active: boolean }) {
  // 总览告警或旧链接直达已沉入历史的场次详情时，自动同步切换至「历史」视图。
  if (!detail.active && filters.active === 'true') {
    filters.active = 'false'
  }
}

async function stopSession(task: SessionTask) {
  try {
    await ElMessageBox.confirm(
      `确认停止「${taskName(task)}」本场录制？将平滑停止本场模拟器、原始流与伴随采集，且本场不再自动续录（长期开关不变）。`,
      '停止本场',
      { type: 'warning', confirmButtonText: '停止本场', cancelButtonText: '取消' },
    )
  } catch {
    return
  }
  ops.start('stop_target', task.target_id, `停止本场：${taskName(task)}`, (key) => api.stopTarget(task.target_id, task.session_key, key))
}
</script>

<template>
  <div>
    <div class="toolbar">
      <el-radio-group v-model="filters.active" size="small">
        <el-radio-button value="true">进行中</el-radio-button>
        <el-radio-button value="false">历史</el-radio-button>
      </el-radio-group>
      <el-select v-model="filters.target_id" placeholder="全部主播" clearable filterable size="small" style="width: 160px" @visible-change="(v: boolean) => v && loadTargets()">
        <el-option v-for="t in targetOptions" :key="t.id" :label="t.nickname || t.raw" :value="t.id" />
      </el-select>
      <el-select v-model="filters.channel" placeholder="包含通道" clearable size="small" style="width: 120px">
        <el-option label="含模拟器" value="simulator" />
        <el-option label="含原始流" value="origin" />
        <el-option label="含伴随" value="companion" />
      </el-select>
      <el-select v-model="filters.has_issue" placeholder="结果与告警" clearable size="small" style="width: 130px">
        <el-option label="有异常或告警" value="true" />
        <el-option label="正常无告警" value="false" />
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

    <el-table :data="items" :row-key="(r: SessionTask) => `${r.target_id}::${r.session_key}`" size="small" stripe empty-text="暂无任务">
      <el-table-column label="主播与场次" min-width="130">
        <template #default="{ row }">
          <div><strong>{{ taskName(row) }}</strong></div>
          <div class="muted">{{ row.room_id ? `房号 ${row.room_id}` : shortId(row.session_key) }}</div>
        </template>
      </el-table-column>

      <el-table-column label="状态" min-width="88">
        <template #default="{ row }">
          <el-tag :type="taskStatusType(row.overall_status)" size="small">{{ taskStatusLabel(row.overall_status) }}</el-tag>
          <div v-if="row.has_issue && row.active" class="warn-text">有异常告警</div>
        </template>
      </el-table-column>

      <el-table-column label="模拟器" min-width="150">
        <template #default="{ row }">
          <template v-if="row.simulator">
            <div class="cell-line">
              <el-tag :type="jobStatusType(row.simulator.latest_job.status)" size="small">
                {{ jobStatusLabel(row.simulator.latest_job.status) }}
              </el-tag>
              <el-tag
                v-if="row.simulator.merge_state === 'waiting_merge' || row.simulator.merge_state === 'merging'"
                :type="simMergeStateType(row.simulator.merge_state)"
                size="small"
                effect="plain"
              >
                {{ simMergeStateLabel(row.simulator.merge_state) }}
              </el-tag>
              <el-tag v-if="row.simulator.attempt_count > 1" size="small" type="info" effect="plain">
                ×{{ row.simulator.attempt_count }} 次
              </el-tag>
              <span v-if="row.simulator.latest_job.vmindex !== null" class="muted">#{{ row.simulator.latest_job.vmindex }}</span>
            </div>
            <div class="muted">
              {{ fmtDuration(row.simulator.latest_job.elapsed_sec) }}
              <span v-if="row.simulator.latest_job.fps !== null"> · {{ fmtFps(row.simulator.latest_job.fps) }}</span>
              <span v-if="(row.simulator.published_volumes ?? 0) > 0 || (row.simulator.pending_volumes ?? 0) > 0">
                · 成片 {{ row.simulator.published_volumes ?? 0 }} 卷<template v-if="(row.simulator.pending_volumes ?? 0) > 0">（合卷中 {{ row.simulator.pending_volumes }}）</template>
              </span>
              <span v-else-if="(row.simulator.staged_segment_count ?? 0) > 0">
                · 暂存 {{ row.simulator.staged_segment_count }} 段
              </span>
              <span v-else> · {{ row.simulator.finished_segment_count }}/{{ row.simulator.aborted_segment_count }} 片</span>
            </div>
            <div v-if="staleSeconds(row.simulator.latest_job) !== null" class="warn-text">
              心跳 {{ staleSeconds(row.simulator.latest_job) }} 秒前
            </div>
            <div v-if="row.simulator.latest_job.window_check_pending" class="warn-text">窗口状态待核对</div>
            <div v-if="row.simulator.latest_job.wait_reason" class="muted">
              {{ row.simulator.latest_job.wait_reason }} · {{ row.simulator.latest_job.wait_sec }} 秒
            </div>
          </template>
          <span v-else class="muted">—</span>
        </template>
      </el-table-column>

      <el-table-column label="原始流" min-width="145">
        <template #default="{ row }">
          <template v-if="row.origin">
            <div class="cell-line">
              <el-tag :type="originStateType(row.origin.state)" size="small">{{ originStateLabel(row.origin.state) }}</el-tag>
              <span v-if="row.origin.actual_label" class="muted">{{ row.origin.actual_label }} {{ row.origin.actual_resolution || '' }}</span>
            </div>
            <div class="muted">
              {{ row.origin.published_volumes }} 卷
              <span v-if="row.origin.pending_volumes > 0"> · 合卷中 {{ row.origin.pending_volumes }}</span>
              <span v-if="row.origin.reconnect_count > 0"> · 重连 {{ row.origin.reconnect_count }}</span>
            </div>
            <div v-if="row.origin.failed_volumes > 0" class="warn-text">失败 {{ row.origin.failed_volumes }} 卷</div>
            <div v-if="row.origin.cleanup_warning_volumes > 0" class="warn-text">清理告警 {{ row.origin.cleanup_warning_volumes }} 卷</div>
          </template>
          <span v-else class="muted">—</span>
        </template>
      </el-table-column>

      <el-table-column label="伴随" min-width="126">
        <template #default="{ row }">
          <template v-if="row.companion">
            <div class="cell-line">
              <el-tag :type="companionStateType(row.companion.state)" size="small">
                {{ companionStateLabel(row.companion.state) }}
              </el-tag>
            </div>
            <div class="muted">
              {{ row.companion.message_count }} 条消息
              <span v-if="row.companion.gap_count > 0"> · 缺口 {{ row.companion.gap_count }}</span>
            </div>
          </template>
          <span v-else class="muted">—</span>
        </template>
      </el-table-column>

      <el-table-column label="开始时间" min-width="118">
        <template #default="{ row }">{{ fmtTime(row.started_at) }}</template>
      </el-table-column>

      <el-table-column label="异常与提示" min-width="155">
        <template #default="{ row }">
          <span :class="{ 'warn-text': row.has_issue }">{{ issueText(row) }}</span>
        </template>
      </el-table-column>

      <el-table-column label="操作" min-width="176" :fixed="mobile ? false : 'right'">
        <template #default="{ row }">
          <div class="job-actions">
            <el-button size="small" @click="openDetail(row)">详情</el-button>
            <el-button v-if="row.simulator" size="small" @click="openLog(row.simulator.latest_job.id)">日志</el-button>
            <router-link
              v-if="row.companion?.room_id"
              :to="`/rooms/${encodeURIComponent(row.target_id)}/${encodeURIComponent(row.companion.room_id)}`"
              class="room-shortcut-link"
            >
              <el-button size="small">房间数据</el-button>
            </router-link>
            <el-button
              v-if="row.can_stop"
              size="small"
              type="warning"
              :disabled="!canControl"
              :loading="ops.busy(row.target_id, 'stop_target')"
              @click="stopSession(row)"
            >
              停止本场
            </el-button>
          </div>
        </template>
      </el-table-column>
    </el-table>

    <el-pagination v-model:current-page="page" v-model:page-size="size" :total="total" :page-sizes="PAGE_SIZES" layout="total, sizes, prev, pager, next" size="small" />

    <el-drawer v-model="detailOpen" :title="drawerTitle" :size="mobile ? '100%' : '74%'">
      <TaskDetail
        v-if="detailOpen"
        :target-id="detailTargetId"
        :session-key="detailSessionKey"
        :job-id="detailJobId"
        @log="openLog"
        @loaded="onDetailLoaded"
      />
    </el-drawer>
    <LogDrawer v-model="logOpen" :job-id="logJob" />
  </div>
</template>

<style scoped>
.cell-line {
  display: flex;
  flex-wrap: wrap;
  align-items: center;
  gap: 4px;
}
.job-actions {
  display: flex;
  flex-wrap: wrap;
  align-items: center;
  gap: 4px;
}
.job-actions :deep(.el-button + .el-button) {
  margin-left: 0;
}
.room-shortcut-link {
  display: inline-flex;
  text-decoration: none;
}
</style>
