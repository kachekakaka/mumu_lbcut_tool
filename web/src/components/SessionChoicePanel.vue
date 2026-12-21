<script setup lang="ts">
import { computed, ref, watch } from 'vue'
import { ElMessage } from 'element-plus'
import { request, type UploadAccount } from '../api/segmentUploads'
import type { QualityFlag } from '../api/types'
import { fmtDuration, fmtSize } from '../format'
import { formatBiliCategory } from '../bilibiliCategories'
import BiliCategorySelect from './BiliCategorySelect.vue'
import QualityFlags from './QualityFlags.vue'

interface Clip {
  number: number
  path: string | null
  selectable: boolean
  interrupted: boolean
  reason: string | null
  quality_flags: QualityFlag[]
  notes: string[]
  has_audio?: boolean | null
  identity_resolved?: boolean
}
interface OriginClip {
  number: number
  path: string | null
  size_bytes?: number | null
  duration_sec?: number | null
  has_audio?: boolean | null
  actual_label?: string | null
  actual_resolution?: string | null
  state?: string | null
  selectable: boolean
  reason: string | null
}
interface View {
  locked?: string | null
  name: string
  name_source: string
  version: number
  snapshot: string
  session_key: string
  items: Clip[]
  origin_items?: OriginClip[]
}
const props = defineProps<{
  path: string
  sessionKey: string
  deployment?: string | null
  accounts: UploadAccount[]
  defaultCategoryId?: number
}>()
const emit = defineEmits<{ close: []; refresh: [] }>()
const view = ref<View>()
const selected = ref<number[]>([])
const selectedOrigin = ref<number[]>([])
const action = ref<'keep' | 'submit'>()
const category = ref<number | undefined>(props.defaultCategoryId)
const account = ref('')
const busy = ref(false)
const error = ref('')
const playingKey = ref<string>()
const number = (n: number) => String(n).padStart(3, '0')
const url = computed(() => '?session_key=' + encodeURIComponent(props.sessionKey))
const clips = computed(() => view.value?.items ?? [])
const originClips = computed(() => view.value?.origin_items ?? [])
const eligible = computed(() => clips.value.filter(item => item.selectable))
const eligibleOrigin = computed(() => originClips.value.filter(item => item.selectable))
const chosen = computed(() => clips.value.filter(item => item.selectable && selected.value.includes(item.number)))
const chosenOrigin = computed(() => originClips.value.filter(item => item.selectable && selectedOrigin.value.includes(item.number)))
const totalClips = computed(() => clips.value.length + originClips.value.length)
const totalEligible = computed(() => eligible.value.length + eligibleOrigin.value.length)
const totalChosen = computed(() => chosen.value.length + chosenOrigin.value.length)
const dualChosen = computed(() => chosen.value.length > 0 && chosenOrigin.value.length > 0)
const chosenList = computed(() => [
  ...chosen.value.map(item => ({
    key: 'sim:' + item.number,
    label: dualChosen.value
      ? `模拟器-${number(item.number)}${item.interrupted ? '-中断' : ''}`
      : `录像 ${number(item.number)}${item.interrupted ? ' · 中断' : ''}`,
  })),
  ...chosenOrigin.value.map(item => ({
    key: 'origin:' + item.number,
    label: `原始流-${number(item.number)}`,
  })),
])
const excluded = computed(() => [
  ...clips.value
    .filter(item => action.value === 'keep' || !chosen.value.includes(item))
    .map(item => ({ key: 'sim:' + item.number, label: number(item.number), reason: item.reason })),
  ...originClips.value
    .filter(item => action.value === 'keep' || !chosenOrigin.value.includes(item))
    .map(item => ({ key: 'origin:' + item.number, label: '原始流-' + number(item.number), reason: item.reason })),
])
const current = computed(() => props.accounts.find(a => a.id === account.value))
const canSubmit = computed(() => !!(props.deployment && current.value && category.value && totalChosen.value))
let requestId = ''
let generation = 0

function selectAll() {
  selected.value = eligible.value.map(c => c.number)
  selectedOrigin.value = eligibleOrigin.value.map(c => c.number)
}

function clearSelection() {
  selected.value = []
  selectedOrigin.value = []
}

function togglePlay(key: string) {
  playingKey.value = playingKey.value === key ? undefined : key
}

async function load() {
  const attempt = ++generation
  error.value = ''
  action.value = playingKey.value = undefined
  selected.value = []
  selectedOrigin.value = []
  view.value = undefined
  try {
    const result = await request<View>(props.path + '/clips' + url.value)
    if (attempt === generation) view.value = result
  } catch (e) {
    if (attempt === generation) error.value = e instanceof Error ? e.message : '读取本场录像失败'
  }
}
watch(() => [props.path, props.sessionKey], () => {
  category.value = props.defaultCategoryId
  void load()
}, { immediate: true })
watch(() => props.defaultCategoryId, next => {
  if (category.value === undefined && next !== undefined) category.value = next
})

function preview(next: 'submit' | 'keep') {
  if (next === 'submit' && !canSubmit.value) return
  action.value = next
  requestId = crypto.randomUUID()
  playingKey.value = undefined
  error.value = ''
}

async function confirm() {
  if (!action.value || busy.value || !view.value || (action.value === 'submit' && !canSubmit.value)) return
  busy.value = true
  error.value = ''
  const submit = action.value === 'submit'
  const hasOriginSection = originClips.value.length > 0 || chosenOrigin.value.length > 0
  try {
    await request(props.path + '/choice', {
      session_key: props.sessionKey, request_id: requestId, version: view.value.version, snapshot: view.value.snapshot,
      action: action.value, selected: submit ? chosen.value.map(c => c.number) : [],
      ...(hasOriginSection ? { selected_origin: submit ? chosenOrigin.value.map(c => c.number) : [] } : {}),
      ...(submit ? { deployment: props.deployment, account_id: account.value,
        remote_user_id: current.value?.remote_user_id, category_id: category.value } : {}),
    })
    ElMessage.success(submit ? '已登记本次合投，请在最近场次查看进度' : '已决定仅保留本场录像')
    emit('close')
  } catch (e) {
    error.value = e instanceof Error ? e.message : '未取得回执，可重试同一次确认'
  } finally {
    busy.value = false
  }
}
</script>

<template>
  <section class="choice">
    <div class="bar">
      <el-button :disabled="busy" @click="emit('close')">返回最近场次</el-button>
      <el-button :disabled="busy" @click="emit('refresh'); load()">刷新本场</el-button>
    </div>
    <p class="muted">场次 {{ sessionKey }}<template v-if="view"> · {{ view.name }}（{{ view.name_source }}）</template></p>
    <el-alert v-if="error" :title="error" type="error" :closable="false" />
    <p v-if="!view && !error">正在核对录像…</p>
    <template v-else-if="view && !action">
      <h3>{{ view.locked ? '本场录像' : '选择本场录像' }}</h3>
      <el-alert v-if="view.locked" :title="view.locked" type="info" :closable="false" />
      <div v-else class="bar">
        <el-button :disabled="!totalEligible" @click="selectAll">全选合格片</el-button>
        <el-button :disabled="!selected.length && !selectedOrigin.length" @click="clearSelection">清空选择</el-button>
        <span v-if="!originClips.length">已选 {{ chosen.length }} / {{ clips.length }} 片</span>
        <span v-else>
          已选 {{ totalChosen }} / {{ totalClips }} 项（模拟器 {{ chosen.length }}/{{ clips.length }}，原始流 {{ chosenOrigin.length }}/{{ originClips.length }}）
        </span>
      </div>
      <template v-if="clips.length">
        <h4 v-if="originClips.length" class="section-title">模拟器切片</h4>
        <div v-for="item in clips" :key="'sim-' + item.number" class="clip">
          <div class="bar">
            <label><input v-if="!view.locked" v-model="selected" type="checkbox" :value="item.number" :disabled="!item.selectable">
              录像 {{ number(item.number) }}{{ item.interrupted ? ' · 中断' : '' }}</label>
            <span v-if="item.has_audio === true">双轨</span>
            <el-button v-if="item.path" link type="primary" @click="togglePlay('sim:' + item.number)">
              {{ playingKey === 'sim:' + item.number ? '关闭回看' : '回看' }}
            </el-button>
          </div>
          <div v-if="item.reason" class="warn-text">不可选 · {{ item.reason }}</div>
          <div v-if="item.notes.length">{{ item.notes.join('，') }}</div>
          <QualityFlags v-if="item.quality_flags.length" :flags="item.quality_flags" :resolved="item.identity_resolved" />
          <details v-if="item.path"><summary>查看文件位置</summary>{{ item.path }}</details>
          <video v-if="playingKey === 'sim:' + item.number" controls preload="metadata"
            :src="'/api/uploads' + path + '/media/' + item.number + url" />
        </div>
      </template>
      <template v-if="originClips.length">
        <h4 class="section-title">原始流分卷</h4>
        <div v-for="item in originClips" :key="'origin-' + item.number" class="clip">
          <div class="bar">
            <label><input v-if="!view.locked" v-model="selectedOrigin" type="checkbox" :value="item.number" :disabled="!item.selectable">
              原始流-{{ number(item.number) }}</label>
            <span v-if="item.actual_label || item.actual_resolution" class="muted">
              {{ [item.actual_label, item.actual_resolution].filter(Boolean).join(' · ') }}
            </span>
            <span v-if="item.duration_sec != null" class="muted">{{ fmtDuration(item.duration_sec) }}</span>
            <span v-if="item.size_bytes != null" class="muted">{{ fmtSize(item.size_bytes / 1048576) }}</span>
            <span v-if="item.has_audio === true">双轨</span>
            <span v-else-if="item.has_audio === false" class="muted">无音轨</span>
            <el-button v-if="item.path" link type="primary" @click="togglePlay('origin:' + item.number)">
              {{ playingKey === 'origin:' + item.number ? '关闭回看' : '回看' }}
            </el-button>
          </div>
          <div v-if="item.reason" class="warn-text">不可选 · {{ item.reason }}</div>
          <details v-if="item.path"><summary>查看文件位置</summary>{{ item.path }}</details>
          <video v-if="playingKey === 'origin:' + item.number" controls preload="metadata"
            :src="'/api/uploads' + path + '/media/' + item.number + url + '&kind=origin_stream'" />
        </div>
      </template>
      <template v-if="totalEligible">
        <p>本次合投仅自己可见，不修改长期自动投稿设置。同时勾选模拟器与原始流时，将按“模拟器在前、原始流在后”合为同一份多 P 投稿。</p>
        <el-form label-position="top" @submit.prevent>
          <el-form-item label="本次投稿账号">
            <el-select v-model="account" placeholder="选择本次使用的账号">
              <el-option v-for="a in accounts" :key="a.id" :value="a.id" :label="a.display_name + '（MID ' + a.remote_user_id + '）'" />
            </el-select>
          </el-form-item>
          <el-form-item label="本次 B 站投稿分区">
            <BiliCategorySelect v-model="category" />
          </el-form-item>
        </el-form>
        <p v-if="!deployment || !accounts.length" class="warn-text">本机上传服务或账号暂不可用，恢复后请刷新。</p>
      </template>
      <p v-else-if="!view.locked">没有可合投的录像，可回看或仅保留录像。</p>
      <div v-if="!view.locked" class="bar">
        <el-button v-if="totalEligible" type="primary" :disabled="!canSubmit" @click="preview('submit')">核对合投摘要</el-button>
        <el-button @click="preview('keep')">仅保留录像</el-button>
      </div>
    </template>
    <template v-else-if="view && action">
      <h3>确认本场决定</h3>
      <template v-if="action === 'submit'">
        <p>原 {{ totalClips }} 项，将提交 {{ totalChosen }} 项。仅自己可见。</p>
        <p>{{ current?.display_name }}（MID {{ current?.remote_user_id }}） · {{ formatBiliCategory(category) }} · 部署 {{ deployment }}</p>
        <p>分 P 顺序</p>
        <div v-for="(item, index) in chosenList" :key="item.key">P{{ index + 1 }} · {{ item.label }}</div>
      </template>
      <p v-else>本场 {{ totalClips }} 项只保留录像，不生成投稿安排。同号复播也不会自动提交。</p>
      <p v-if="excluded.length">未选录像</p>
      <div v-for="item in excluded" :key="item.key">
        {{ item.label }} 未选 · {{ item.reason || (action === 'keep' ? '仅保留录像' : '人工未选') }}
      </div>
      <p>本次决定不修改长期设置。确认后不能改选。</p>
      <div class="bar">
        <el-button :disabled="busy" @click="action = undefined">返回修改</el-button>
        <el-button type="primary" :loading="busy" @click="confirm">{{ action === 'submit' ? '确认合投' : '确认仅保留' }}</el-button>
      </div>
    </template>
  </section>
</template>

<style scoped>
.choice { overflow-wrap: anywhere; }
.section-title { margin: 14px 0 4px; font-size: 14px; color: var(--el-text-color-primary); }
.clip { padding: 12px 0; border-bottom: 1px solid var(--el-border-color-lighter); }
.bar { display: flex; gap: 10px; align-items: center; flex-wrap: wrap; }
.bar .el-button { margin: 0; }
label, summary { cursor: pointer; }
details { margin-top: 6px; color: var(--el-text-color-secondary); }
video { display: block; width: 100%; max-height: 42vh; margin-top: 10px; }
</style>
