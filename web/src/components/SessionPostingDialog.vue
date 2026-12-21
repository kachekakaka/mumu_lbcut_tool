<script setup lang="ts">
import { mediaSourceLabel, originState } from '../labels'
import { computed, onUnmounted, ref, watch } from 'vue'
import { ElMessage, ElMessageBox } from 'element-plus'
import { request } from '../api/segmentUploads'
import type { MediaSource, UploadAccount } from '../api/segmentUploads'
import { fmtTime } from '../format'
import { formatBiliCategory } from '../bilibiliCategories'
import BiliCategorySelect from './BiliCategorySelect.vue'
import UploadPanel from './UploadPanel.vue'
import SessionChoicePanel from './SessionChoicePanel.vue'
import BaiduSettings from './BaiduSettings.vue'

interface Settings {
  enabled: boolean
  media_source?: MediaSource
  default_media_source?: MediaSource
  saved: { deployment: string; category_id: number; media_source?: MediaSource; account: UploadAccount } | null
  deployment: string | null
  accounts: UploadAccount[]
  preview?: { session_key: string | null; frozen: boolean; cancelled: boolean; clip_count: number; origin_volume_count?: number }
  problem?: string
}
interface BaiduDelivery {
  id: string
  version: number
  phase: string
  batch_id: string | null
  reason: string | null
  notice: string | null
  backup_warning: string | null
  logical: number | null
  copied: number | null
  cleanup_error: string | null
  terminal?: boolean
  can_close: boolean
  issues: { id: string; status: string }[]
  counts: Record<string, number>
}
interface Session {
  baidu?: BaiduDelivery | null
  session_key: string
  started_at: number
  title: string | null
  status: string
  problem: string | null
  task_id: string | null
  observed?: string
  merge_grace_until?: number | null
  can_choose?: boolean
  origin_only: boolean
  origin_state: string | null
  origin_volumes: number
  excluded?: {asset_kind?: string; number: number; reason: string}[]
  retry_at?: number | null
  first_at?: number | null
  recovered?: number | null
  stage?: string
}

const model = defineModel<boolean>({ required: true })
const props = defineProps<{ targetId: string; nickname: string; sessionKey?: string }>()
const choosing = ref('')
const offset = ref(0)
const review = ref(false)
const hasMore = ref(false)
const settings = ref<Settings>()
const sessions = ref<Session[]>([])
const enabled = ref(false)
const mediaSource = ref<MediaSource>('simulator')
const account = ref('')
const selectedAccount = computed(() => settings.value?.accounts.find(item => item.id === account.value))
const category = ref<number>()
const loading = ref(false)
const saving = ref(false)
const accountsOpen = ref(false)
const error = ref('')
const statusError = ref('')
const closing = ref('')
const cloudStates: Record<string, string> = {
  recording: '录制中', waiting: '等待交付', prepared: '已准备', sending: '确认受理中', tracking: '平台已受理',
  paused: '已暂停', review: '待核对', cancelled: '已作废', closed: '人工结案', succeeded: '全部成功',
}
let generation = 0
let timer: ReturnType<typeof setInterval> | undefined
let statusGeneration = -1
const path = computed(() => '/session-uploads/' + props.targetId)
const statuses: Record<string, string> = {
  recording: '录制中', waiting_close: '等待本场结束', waiting_archive: '等待录像归档',
  waiting_merge: '等待合场',
  checking: '正在核对切片', only_record: '只录',
  pending: '待交付', review: '待核对', delivered: '平台已受理',
}

function sessionStatusLabel(row: Session): string {
  if (row.status === 'waiting_merge') {
    if (typeof row.merge_grace_until === 'number') {
      const remainSec = row.merge_grace_until - Date.now() / 1000
      if (remainSec > 0) {
        const mins = Math.max(1, Math.ceil(remainSec / 60))
        return `等待合场（剩余 ${mins} 分）`
      }
      return '等待合场（即将交单）'
    }
    return '等待合场'
  }
  return statuses[row.status] || row.status
}

function recoverMessage(cause: unknown) {
  return cause instanceof Error ? cause.message : '本机投稿服务未响应'
}

async function closeCloud(item: BaiduDelivery) {
  if (closing.value || !item.can_close) return
  const current = generation
  closing.value = item.id
  try {
    await ElMessageBox.confirm('请确认已核实批次 ' + item.batch_id +
      ' 的异常，不再重试。请勿在其他窗口同时重提。核实结束后将释放快照，原录像和档案保留。', '核实结案',
      { type: 'warning', confirmButtonText: '确认不再重试', cancelButtonText: '保留快照' })
    if (current !== generation) return
    await request(path.value + '/baidu-deliveries/' + item.id + '/close',
      { confirmed: true, version: item.version }, 90000)
    if (current !== generation) return
    ElMessage.success('已人工结案，释放前会再次核对引用')
    await loadSessions()
  } catch (cause) {
    if (current === generation && cause instanceof Error) ElMessage.error(cause.message)
  } finally {
    closing.value = ''
  }
}

async function loadSessions() {
  const current = generation
  if (statusGeneration === current) return
  statusGeneration = current
  try {
    const query = offset.value || review.value ? '?offset=' + offset.value + '&review=' + review.value : ''
    const { items, has_more } = await request<{items: Session[]; has_more?: boolean}>(path.value + query)
    if (current !== generation || query !== (offset.value || review.value ? '?offset=' + offset.value + '&review=' + review.value : '')) return
    sessions.value = items
    hasMore.value = !!has_more
    statusError.value = ''
  } catch (cause) {
    if (current === generation) statusError.value = recoverMessage(cause)
  } finally {
    if (statusGeneration === current) statusGeneration = -1
  }
}

function page(start: number) {
  offset.value = start
  statusGeneration = -1
  sessions.value = []
  void loadSessions()
}

function returnToList() {
  choosing.value = ''
  page(offset.value)
  void refreshAccounts()
}

async function open() {
  const current = ++generation
  settings.value = undefined
  sessions.value = []
  error.value = statusError.value = ''
  loading.value = true
  void loadSessions()
  try {
    const data = await request<Settings>(path.value + '/settings')
    if (current !== generation) return
    settings.value = data
    enabled.value = data.enabled
    mediaSource.value = data.saved?.media_source ?? data.media_source ?? data.default_media_source ?? 'simulator'
    account.value = data.saved?.deployment === data.deployment ? data.saved?.account.id ?? '' : ''
    category.value = data.saved?.category_id
  } catch (cause) {
    if (current === generation) error.value = recoverMessage(cause)
  } finally {
    if (current === generation) loading.value = false
  }
}

async function save() {
  if (saving.value || !settings.value) return
  const current = generation
  const next = enabled.value
  const selected = settings.value.accounts.find(item => item.id === account.value)
  if (next && (!selected || !category.value)) return
  saving.value = true
  error.value = ''
  try {
    await request(path.value + '/settings', next ? {
      enabled: true, deployment: settings.value.deployment, account_id: account.value, category_id: category.value,
      remote_user_id: selected?.remote_user_id, media_source: mediaSource.value, preview: settings.value.preview,
    } : { enabled: false, preview: settings.value.preview })
    ElMessage.success(next ? '已保存自动投稿' : '已关闭自动投稿')
    if (current === generation) await open()
  } catch (cause) {
    if (current === generation) {
      error.value = recoverMessage(cause)
      if (error.value.includes('重新确认')) {
        await refreshAccounts()
        await loadSessions()
      }
    }
  } finally {
    saving.value = false
  }
}

async function refreshAccounts() {
  const current = generation
  try {
    const data = await request<Settings>(path.value + '/settings')
    if (current === generation) settings.value = data
  } catch (cause) {
    if (current === generation) error.value = recoverMessage(cause)
  }
}

watch(() => [model.value, props.targetId], () => {
  clearInterval(timer)
  if (model.value) {
    choosing.value = props.sessionKey ?? ''
    offset.value = 0
    review.value = false
    void open()
    timer = setInterval(() => { if (!choosing.value && !document.hidden) void loadSessions() }, 4000)
  } else {
    generation++
  }
}, { immediate: true })
onUnmounted(() => { clearInterval(timer); generation++ })
</script>

<template>
  <el-dialog v-model="model" :title="(choosing ? '本场录像 · ' : '自动投稿与网盘 · ') + nickname" width="min(870px, 96vw)" destroy-on-close>
    <el-alert v-if="error" :title="error" type="error" :closable="false" show-icon />
    <SessionChoicePanel v-if="choosing" :path="path" :session-key="choosing" :accounts="settings?.accounts ?? []"
      :deployment="settings?.deployment" :default-category-id="settings?.saved?.category_id"
      @close="returnToList" @refresh="refreshAccounts" />
    <template v-else>
    <div v-loading="loading">
      <template v-if="settings">
        <el-form label-position="top" @submit.prevent="save">
          <el-form-item label="B 站自动投稿">
            <el-switch v-model="enabled" :disabled="saving" aria-label="自动投稿" />
          </el-form-item>
          <el-form-item v-if="settings.saved" label="已保存设置">
            {{ settings.saved.account.display_name }}（MID {{ settings.saved.account.remote_user_id }}）
            · {{ formatBiliCategory(settings.saved.category_id) }}
            · {{ mediaSourceLabel(settings.saved.media_source ?? 'simulator') }}
          </el-form-item>
          <el-form-item v-if="enabled && settings.deployment" label="投稿视频源">
            <el-radio-group v-model="mediaSource" :disabled="saving">
              <el-radio value="simulator">模拟器录像</el-radio>
              <el-radio value="origin_stream">原始流</el-radio>
              <el-radio value="both">都传</el-radio>
            </el-radio-group>
            <div class="muted" style="width: 100%; line-height: 1.5; margin-top: 4px">
              选择「都传」时按“模拟器在前、原始流在后”合为同一份多 P 投稿，并自动收录本场实际开启的通道。
            </div>
          </el-form-item>
          <el-form-item v-if="enabled && settings.deployment" label="投稿账号">
            <el-select v-model="account" :disabled="saving" placeholder="选择当前部署的可用账号">
              <el-option v-for="item in settings.accounts" :key="item.id" :value="item.id"
                :label="item.display_name + '（MID ' + item.remote_user_id + '）'" />
            </el-select>
          </el-form-item>
          <el-form-item v-if="enabled && settings.deployment" label="B 站投稿分区">
            <BiliCategorySelect v-model="category" :disabled="saving" />
          </el-form-item>
          <p v-if="settings.preview?.frozen">
            {{ settings.preview.cancelled ? '原单已取消，未发出，请人工核对。' : '本场原单已冻结，保留原账号与片单。' }}
            同场补录片请人工核对，新设置从下一场生效。
          </p>
          <p v-else-if="enabled && settings.preview?.session_key && !settings.preview.clip_count && !(settings.preview.origin_volume_count ?? 0)">
            本场暂未产出可投稿录像（模拟器 0 片、原始流 0 卷），后续录出后将按当前所选视频源核对交付。
          </p>
          <p v-else-if="enabled && selectedAccount && settings.preview?.session_key">
            本场将使用账号 {{ selectedAccount.display_name }} 投稿，包含此前已录的片段和后续录像。
            本场已开始录制模拟器 {{ settings.preview.clip_count }} 片、原始流 {{ settings.preview.origin_volume_count ?? 0 }} 卷，交付前还会核对完整性。
          </p>
          <p class="muted">发布范围为仅自己可见。保存关闭会取消本主播未派发的整场安排，已发出的请求只查回原单。录制继续。</p>
          <p v-if="settings.problem" class="muted">{{ settings.problem }}</p>
          <el-button @click="accountsOpen = true">管理投稿账号</el-button>
          <el-button native-type="submit" type="primary" :loading="saving"
            :disabled="enabled && (!settings.deployment || !category || !settings.accounts.some(a => a.id === account))">
            保存
          </el-button>
        </el-form>
      </template>
    </div>
    <BaiduSettings v-if="model" :path="path" @saved="loadSessions" @manage="accountsOpen = true" />
    <h3>最近场次</h3>
    <div class="pages">
      <el-checkbox v-model="review" @change="page(0)">只看待核对</el-checkbox>
      <el-button size="small" :disabled="!offset" @click="page(offset - 30)">上一页</el-button>
      第 {{ offset / 30 + 1 }} 页
      <el-button size="small" :disabled="!hasMore" @click="page(offset + 30)">下一页</el-button>
    </div>
    <el-alert v-if="statusError" :title="statusError" type="warning" :closable="false" />
    <el-table :data="sessions" size="small" empty-text="暂无场次记录">
      <el-table-column label="开录时间 / 标题" min-width="120">
        <template #default="{ row }">{{ fmtTime(row.started_at) }}<div>{{ row.title }}</div>
          <div v-if="row.origin_state" class="muted">原始流 {{ originState[row.origin_state] }} · {{ row.origin_volumes }} 卷</div>
          <el-button v-if="row.can_choose" link type="primary" @click="choosing = row.session_key">选择录像</el-button>
        </template>
      </el-table-column>
      <el-table-column label="B 站交付结果" min-width="150">
        <template #default="{ row }">
          <div>
            {{ sessionStatusLabel(row) }}<template v-if="row.observed === 'UNCERTAIN'"> · 平台待核验</template>
            <el-tag v-if="row.origin_only" size="small" type="info" style="margin-left: 6px">纯原始流</el-tag>
          </div>
          <router-link v-if="row.task_id" :to="'/uploads/tasks/' + row.task_id">查看任务</router-link>
          <div v-if="row.problem" class="muted">{{ row.problem }}</div>
          <div v-if="row.can_choose && row.status === 'review'">等待选择录像</div>
          <div v-if="row.first_at && !row.recovered && row.retry_at" class="warn-text">
            {{ row.stage }} · 仍在自动重试，下次 {{ fmtTime(row.retry_at) }}
          </div>
          <details v-if="row.excluded?.length"><summary>查看未选录像</summary>
            <div v-for="item in row.excluded" :key="(item.asset_kind ?? 'simulator') + '-' + item.number">
              {{ item.asset_kind === 'origin_stream' ? '原始流-' : '' }}{{ String(item.number).padStart(3, '0') }} · {{ item.reason }}
            </div>
          </details>
        </template>
      </el-table-column>
      <el-table-column label="百度网盘" min-width="200">
        <template #default="{ row }">
          <template v-if="row.baidu">
            <strong>{{ row.baidu.phase === 'succeeded' && row.baidu.backup_warning
              ? '可用文件已备份，有缺口' : cloudStates[row.baidu.phase] || row.baidu.phase }}</strong>
            <router-link v-if="row.baidu.batch_id" :to="'/uploads/batches/' + row.baidu.batch_id"> 查看批次</router-link>
            <div class="muted">{{ row.baidu.reason }}</div>
            <div class="warn-text">{{ row.baidu.notice }}</div>
            <div v-if="row.baidu.backup_warning" class="warn-text">{{ row.baidu.backup_warning }}</div>
            <div v-if="row.baidu.logical">快照 {{ row.baidu.logical.toLocaleString() }} 字节，
              实际复制 {{ (row.baidu.copied ?? 0).toLocaleString() }} 字节</div>
            <div class="warn-text">{{ row.baidu.cleanup_error }}</div>
            <details v-if="Object.keys(row.baidu.counts).length">
              <summary>查看结果 · 异常 {{ row.baidu.issues.length }} 项</summary>
              <div v-for="(count, state) in row.baidu.counts" :key="state">{{ state }} × {{ count }}</div>
              <div v-for="issue in row.baidu.issues" :key="issue.id">{{ issue.status }} · {{ issue.id }}</div>
            </details>
            <el-button v-if="row.baidu.can_close" link type="warning" :disabled="!!closing"
              :loading="closing === row.baidu.id" @click="closeCloud(row.baidu)">核实结案并释放快照</el-button>
          </template>
          <span v-else class="muted">未安排</span>
        </template>
      </el-table-column>
    </el-table>
    </template>
    <el-dialog v-model="accountsOpen" title="上传平台账号" width="min(960px, 96vw)" append-to-body destroy-on-close>
      <UploadPanel v-if="accountsOpen" page="accounts" compact @account-updated="refreshAccounts" />
    </el-dialog>
  </el-dialog>
</template>

<style scoped>
.pages { display: flex; flex-wrap: wrap; gap: 8px; align-items: center; }
.pages .el-button { margin: 0; }
</style>
