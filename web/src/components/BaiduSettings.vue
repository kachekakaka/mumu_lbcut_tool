<script setup lang="ts">
import { computed, onUnmounted, ref, watch } from 'vue'
import { ElMessage } from 'element-plus'
import { request, type UploadAccount } from '../api/segmentUploads'

interface Settings {
  enabled: boolean
  revision: number
  saved: { account: UploadAccount; deployment: string; parent: string; include_companion: boolean; include_origin_stream: boolean } | null
  accounts: (UploadAccount & { default_directory?: string })[]
  deployment: string | null
  problem?: string
}

const props = defineProps<{ path: string }>()
const emit = defineEmits<{ saved: []; manage: [] }>()
const data = ref<Settings>()
const selected = ref('')
const account = computed(() => data.value?.accounts.find(a => a.id === selected.value))
const parent = ref('')
const include = ref(true)
const includeOrigin = ref(true)
const enabled = ref(false)
const confirmed = ref(false)
const busy = ref(false)
const error = ref('')
let generation = 0

async function refresh() {
  const current = ++generation
  busy.value = true
  error.value = ''
  data.value = undefined
  confirmed.value = false
  try {
    const result = await request<Settings>(props.path + '/baidu-settings', undefined, 55000)
    if (current !== generation) return
    data.value = result
    enabled.value = result.enabled
    const saved = result.saved
    selected.value = saved && result.deployment === saved.deployment && result.accounts.some(a =>
      a.id === saved.account.id && a.remote_user_id === saved.account.remote_user_id) ? saved.account.id : ''
    include.value = saved?.include_companion ?? true
    includeOrigin.value = saved?.include_origin_stream ?? true
    parent.value = saved?.parent ?? ''
  } catch (cause) {
    if (current === generation) error.value = cause instanceof Error ? cause.message : '读取网盘设置失败'
  } finally {
    if (current === generation) busy.value = false
  }
}

function choose() {
  parent.value = account.value?.default_directory ?? ''
}

const incomplete = computed(() => enabled.value && (!account.value || !parent.value || !confirmed.value))
async function save() {
  if (!data.value || busy.value || incomplete.value) return
  const current = generation
  const body = { revision: data.value.revision, enabled: enabled.value }
  busy.value = true
  error.value = ''
  try {
    const result = await request<Pick<Settings, 'revision' | 'enabled' | 'saved'>>(props.path + '/baidu-settings',
      enabled.value ? { ...body, deployment: data.value.deployment, account_id: account.value!.id,
        remote_user_id: account.value!.remote_user_id, parent: parent.value, confirmed: true, include_companion: include.value,
        include_origin_stream: includeOrigin.value }
        : body, 55000)
    if (current !== generation) return
    Object.assign(data.value, result)
    parent.value = result.saved?.parent ?? ''
    confirmed.value = false
    ElMessage.success(result.enabled ? '已保存百度网盘设置' : '已关闭百度自动上传')
    emit('saved')
  } catch (cause) {
    if (current === generation) error.value = cause instanceof Error ? cause.message : '保存网盘设置失败'
  } finally {
    if (current === generation) busy.value = false
  }
}

watch(() => props.path, refresh, { immediate: true })
watch([selected, parent, include, includeOrigin, enabled], () => { confirmed.value = false })
onUnmounted(() => { generation++ })
</script>

<template>
  <section class="cloud">
    <h3>百度网盘自动上传</h3>
    <el-alert v-if="error" type="error" :title="error" :closable="false" />
    <el-form v-if="data" label-position="top" :disabled="busy" @submit.prevent="save">
      <el-switch v-model="enabled" aria-label="百度网盘自动上传" active-text="自动上传整场" />
      <p v-if="data.saved">已保存 {{ data.saved.account.display_name }}（UID {{ data.saved.account.remote_user_id }}） ·
        {{ data.saved.parent }} · {{ data.saved.include_companion ? '含伴随' : '不含伴随' }}
        · {{ data.saved.include_origin_stream ? '含原始流' : '不含原始流' }}</p>
      <p v-if="data.problem" class="warn-text">{{ data.problem }}</p>
      <template v-if="enabled">
        <el-form-item label="就绪的百度账号">
          <el-select v-model="selected" placeholder="请选择账号" @change="choose">
            <el-option v-for="item in data.accounts" :key="item.id" :value="item.id"
              :label="item.display_name + '（UID ' + item.remote_user_id + '）'" />
          </el-select>
        </el-form-item>
        <el-form-item label="网盘父目录（下设原场次目录，同名冲突时停止）">
          <el-input v-model="parent" placeholder="/直播回放" />
        </el-form-item>
        <el-checkbox v-model="include">包含伴随文件</el-checkbox>
        <el-checkbox v-model="includeOrigin">包含原始流文件</el-checkbox>
        <p v-if="!includeOrigin" class="muted">纯原始流场次没有可上传的录像，将转待核对。</p>
        <p class="muted">自然下播后按原编号备份可用视频，缺项会在最近场次提示。身份或授权有冲突时整场待核对。</p>
        <p v-if="include" class="warn-text">会原样上传互动消息、榜单和游客标识。采集中有断线也会上传已封口的档案，
          确认缺失或损坏时整套伴随不上传。</p>
        <p v-else class="muted">仅上传视频，不备份伴随档案。</p>
        <el-checkbox v-model="confirmed" :disabled="!account || !parent">我已确认账号、父目录和上传范围</el-checkbox>
      </template>
      <p class="muted">新场开始录原始流或收到模拟器首片时生效，以先到的为准。改设置会暂停旧场未发单，关闭会作废未发单。已尝试发送的只查原单，无法撤回。</p>
      <el-button @click="emit('manage')">管理账号</el-button>
      <el-button type="primary" native-type="submit" :loading="busy" :disabled="incomplete">保存网盘设置</el-button>
    </el-form>
    <el-button link type="primary" :loading="busy" @click="refresh">刷新网盘设置和账号</el-button>
  </section>
</template>

<style scoped>
.cloud { margin: 20px 0; padding: 4px 0 14px; border-block: 1px solid var(--el-border-color-light); overflow-wrap: anywhere; }
.cloud .el-form-item { margin: 12px 0 4px; }
.cloud .el-button.is-link { margin-top: 10px; }
</style>
