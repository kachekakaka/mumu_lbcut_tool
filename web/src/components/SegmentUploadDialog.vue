<script setup lang="ts">
import { computed, ref } from 'vue'
import { useRouter } from 'vue-router'
import type { QualityFlag } from '../api/types'
import { arrangementStatus, isOriginVolumeTarget, originVolumeUploads, segmentUploads, simulatorVolumeUploads } from '../api/segmentUploads'
import type { Arrangement, Parameters, Preview, UploadAssetTarget, UploadContext } from '../api/segmentUploads'
import { qualityFlagLabel } from '../labels'
import { formatBiliCategory } from '../bilibiliCategories'
import BiliCategorySelect from './BiliCategorySelect.vue'

const emit = defineEmits<{ changed: [] }>()
const router = useRouter()
const open = ref(false)
const busy = ref(false)
const error = ref('')
const segment = ref<UploadAssetTarget>()
const context = ref<UploadContext>()
const detail = ref<Arrangement>()
const preview = ref<Preview>()
const params = ref<Parameters>()
const accountId = ref('')
const tags = ref('')
const quality = ref(false)
const revise = ref<string>()
const selected = computed(() => context.value?.accounts.find(a => a.id === accountId.value))
let generation = 0

function qualityLabels(flags: QualityFlag[]) {
  return flags.map(f => qualityFlagLabel(f.flag, context.value?.saved_offline_tail)).join('、')
}

async function run(action: (current: number) => Promise<void>) {
  if (busy.value) return
  busy.value = true
  error.value = ''
  const current = generation
  try {
    await action(current)
  } catch (cause) {
    if (current === generation) error.value = cause instanceof Error ? cause.message : '本机投稿服务暂不可用'
  } finally {
    if (current === generation) busy.value = false
  }
}

function show(row: UploadAssetTarget, existing?: Arrangement, edit?: string) {
  if (existing?.task_id) {
    void router.push('/uploads/tasks/' + existing.task_id)
    return
  }
  generation++
  open.value = true
  busy.value = false
  segment.value = row
  detail.value = existing
  context.value = preview.value = undefined
  revise.value = edit
  quality.value = false
  void run(async current => {
    if (existing) {
      const record = await segmentUploads.detail(existing.id)
      if (current === generation) handleRecord(record)
    } else {
      const data = await (isOriginVolumeTarget(row)
        ? originVolumeUploads.context(row, edit)
        : simulatorVolumeUploads.context(row, edit))
      if (current !== generation) return
      context.value = data
      params.value = { ...data.defaults }
      accountId.value = data.account_id ?? (data.accounts.length === 1 ? data.accounts[0]!.id : '')
      tags.value = data.defaults.tags.join('，')
    }
  })
}

function handleRecord(record: Arrangement) {
  detail.value = record
  preview.value = undefined
  emit('changed')
  if (record.task_id) {
    open.value = false
    void router.push('/uploads/tasks/' + record.task_id)
  }
}

function makePreview() {
  const row = segment.value
  const form = params.value
  const account = selected.value
  const deployment = context.value?.deployment
  if (!row || !form || !account || !deployment) return
  void run(async current => {
    const cleanParams = {
      ...form, source: form.copyright === 1 ? '' : form.source,
      tags: tags.value.split(/[,，]/).map(tag => tag.trim()).filter(Boolean),
    }
    const data = await (isOriginVolumeTarget(row)
      ? originVolumeUploads.preview(row, deployment, account, cleanParams, revise.value)
      : simulatorVolumeUploads.preview(row, deployment, account, cleanParams, revise.value))
    if (current === generation) {
      preview.value = data
      quality.value = false
    }
  })
}

function confirm() {
  const ticket = preview.value?.ticket
  if (!ticket) return
  void run(async current => {
    const result = await segmentUploads.confirm(ticket, quality.value)
    if (current === generation) handleRecord(result)
    else emit('changed')
  })
}

function refresh(resume = false) {
  if (!detail.value) return
  const id = detail.value.id
  void run(async current => {
    const record = await (resume ? segmentUploads.resume(id) : segmentUploads.detail(id))
    if (current === generation) handleRecord(record)
  })
}

function cancel() {
  generation++
  busy.value = false
  open.value = false
}

defineExpose({ show })
</script>

<template>
  <el-dialog v-model="open" title="安排上传" width="min(740px, 96vw)" @close="cancel">
    <div v-loading="busy" class="upload-dialog">
      <el-alert v-if="error" :title="error" type="error" :closable="false" show-icon />
      <template v-if="preview">
        <div class="preview-layout">
          <video controls preload="metadata" :src="preview.media_url" aria-label="切片预览" class="preview-video" />
          <dl>
            <dt>录像</dt><dd>{{ preview.video }}</dd>
            <dt>标题</dt><dd>{{ preview.work.title }}</dd>
            <dt v-if="preview.work.description">简介</dt><dd v-if="preview.work.description">{{ preview.work.description }}</dd>
            <dt>标签</dt><dd>{{ preview.work.tags.join('、') }}</dd>
            <dt>账号</dt><dd>{{ preview.account.display_name }}（MID {{ preview.account.remote_user_id }}）</dd>
            <dt>可见范围</dt><dd>{{ preview.options.publish_mode === 'self_only' ? '仅自己可见' : '公开' }}</dd>
            <dt>分区</dt><dd>{{ formatBiliCategory(preview.options.category_id) }}</dd>
            <dt>版权</dt><dd>{{ preview.options.copyright === 2 ? '转载 · ' + preview.options.source : '自制' }}</dd>
          </dl>
        </div>
        <el-alert v-for="warning in preview.warnings" :key="warning" :title="warning" type="warning" :closable="false" />
        <el-checkbox v-if="preview.quality_flags.length" v-model="quality">
          已核对质量提示（{{ qualityLabels(preview.quality_flags) }}）
        </el-checkbox>
        <div class="actions">
          <el-button :disabled="busy" @click="preview = undefined; error = ''">返回修改</el-button>
          <el-button :disabled="busy" @click="cancel">取消</el-button>
          <el-button type="primary" :loading="busy" :disabled="preview.quality_flags.length > 0 && !quality" @click="confirm">确认安排</el-button>
        </div>
      </template>
      <template v-else-if="detail">
        <p>{{ arrangementStatus(detail) }}</p>
        <p v-if="detail.problem">{{ detail.problem }}</p>
        <div class="actions">
          <el-button :disabled="busy" @click="refresh()">查回原任务</el-button>
          <el-button v-if="detail.can_continue" :disabled="busy" @click="refresh(true)">继续原安排</el-button>
          <el-button v-if="detail.can_revise && segment" :disabled="busy" @click="show(segment, undefined, detail.id)">重新预览</el-button>
        </div>
      </template>
      <template v-else-if="context && params">
        <div class="context-head">
          <strong>{{ context.filename }}</strong>
          <span v-if="context.quality_flags.length" class="warn-text">质量提示 · {{ qualityLabels(context.quality_flags) }}</span>
        </div>
        <el-alert v-if="!context.accounts.length" title="当前没有可选账号" type="warning" :closable="false" />
        <div v-if="!context.accounts.length" style="margin: 6px 0 10px">
          <router-link to="/accounts">打开上传平台账号</router-link>
        </div>
        <el-form label-position="top" :disabled="busy" class="compact-upload-form" @submit.prevent="makePreview">
          <div class="upload-grid-2">
            <el-form-item label="投稿账号">
              <el-select v-model="accountId" placeholder="选择可用账号">
                <el-option v-for="account in context.accounts" :key="account.id" :value="account.id"
                  :label="account.display_name + '（MID ' + account.remote_user_id + '）'" />
              </el-select>
            </el-form-item>
            <el-form-item label="B 站投稿分区">
              <BiliCategorySelect v-model="params.category_id" />
            </el-form-item>
          </div>
          <el-form-item label="标题"><el-input v-model="params.title" /></el-form-item>
          <el-form-item label="简介">
            <el-input v-model="params.description" type="textarea" :rows="2" placeholder="默认带入本场直播间标题，可自由编辑" />
          </el-form-item>
          <div class="upload-grid-2">
            <el-form-item label="标签（用逗号分隔）"><el-input v-model="tags" /></el-form-item>
            <el-form-item label="可见范围">
              <el-radio-group v-model="params.publish_mode">
                <el-radio value="self_only">仅自己可见</el-radio>
                <el-radio value="public">公开</el-radio>
              </el-radio-group>
            </el-form-item>
          </div>
          <div class="upload-grid-2">
            <el-form-item label="版权">
              <el-radio-group v-model="params.copyright">
                <el-radio :value="1">自制</el-radio>
                <el-radio :value="2">转载</el-radio>
              </el-radio-group>
            </el-form-item>
            <el-form-item v-if="params.copyright === 2" label="转载来源">
              <el-input v-model="params.source" />
            </el-form-item>
          </div>
          <div class="actions">
            <el-button native-type="submit" type="primary" :disabled="!selected || !params.category_id || !params.title.trim()">生成预览</el-button>
          </div>
        </el-form>
      </template>
    </div>
  </el-dialog>
</template>

<style scoped>
.upload-dialog { min-height: 48px; overflow-wrap: anywhere; }
.context-head {
  display: flex;
  flex-wrap: wrap;
  align-items: center;
  gap: 10px;
  margin-bottom: 10px;
}
.compact-upload-form :deep(.el-form-item) {
  margin-bottom: 12px;
}
.upload-grid-2 {
  display: grid;
  grid-template-columns: repeat(2, minmax(0, 1fr));
  gap: 0 16px;
}
.preview-layout {
  display: grid;
  grid-template-columns: minmax(180px, 240px) minmax(0, 1fr);
  gap: 14px;
  align-items: start;
  margin-top: 8px;
}
.preview-video {
  width: 100%;
  max-height: 44vh;
  background: #111;
  border-radius: 6px;
  object-fit: contain;
}
dl { display: grid; grid-template-columns: max-content 1fr; gap: 6px 12px; margin: 0; }
dd { margin: 0; }
.actions { display: flex; flex-wrap: wrap; justify-content: flex-end; gap: 8px; margin-top: 12px; }
.actions .el-button { margin: 0; }
@media (max-width: 640px) {
  .upload-grid-2, .preview-layout { grid-template-columns: 1fr; }
}
</style>
