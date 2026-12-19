<script setup lang="ts">
import { computed, ref, watch } from 'vue'
import { ElMessage, ElMessageBox } from 'element-plus'
import {
  companionApi,
  type CompanionCredentialStatus,
  type CompanionSettingsResponse,
} from '../api/companion'
import { onLocalConsole } from '../api/segmentUploads'
import { fmtTime } from '../format'

const model = defineModel<boolean>({ required: true })
const emit = defineEmits<{ updated: [status: CompanionCredentialStatus] }>()

const isLocal = computed(() => onLocalConsole())
const loading = ref(false)
const savingSettings = ref(false)
const savingCred = ref(false)
const verifyingCred = ref(false)
const deletingCred = ref(false)
const error = ref('')
const credential = ref<CompanionCredentialStatus>({
  mode: null,
  state: 'unconfigured',
  collector_uid: null,
  nickname: null,
  source_path: null,
  verified_at: null,
  last_error: null,
})

const thousandIntervalSec = ref<number>(60)
const audience34IntervalSec = ref<number>(120)
const httpMinIntervalSec = ref<number>(1.5)
const mergeGraceSec = ref<number>(300)
const saveRawArchive = ref<boolean>(true)

const credMode = ref<'inline' | 'import_yaml' | 'external_yaml'>('inline')
const cookieInput = ref('')
const pathInput = ref('')

const modeLabel: Record<string, string> = {
  inline: '本机粘贴 Cookie',
  import_yaml: '导入 YAML 副本',
  external_yaml: '只读引用外部 YAML / 目录',
}

function formatMode(mode: string | null): string {
  if (!mode) return '—'
  return modeLabel[mode] || mode
}

const graceHint = computed(() => {
  const sec = Number(mergeGraceSec.value ?? 0)
  if (sec === 0) return '设为 0：自然下播后不等待，立即交单'
  const mins = (sec / 60).toFixed(sec % 60 === 0 ? 0 : 1)
  return `约 ${mins} 分钟（等待期内同房号复播将合为一场投稿）`
})

function applyResponse(res: CompanionSettingsResponse) {
  thousandIntervalSec.value = res.thousand_interval_sec
  audience34IntervalSec.value = res.audience34_interval_sec
  httpMinIntervalSec.value = res.http_min_interval_sec
  mergeGraceSec.value = res.merge_grace_sec
  saveRawArchive.value = res.save_raw_archive ?? true
  credential.value = res.credential
}

async function load(preserveError = false) {
  if (!isLocal.value) return
  loading.value = true
  if (!preserveError) error.value = ''
  try {
    const res = await companionApi.getSettings()
    applyResponse(res)
  } catch (err) {
    if (!preserveError) error.value = err instanceof Error ? err.message : '无法读取伴随采集配置'
  } finally {
    loading.value = false
  }
}

async function saveConfig() {
  savingSettings.value = true
  error.value = ''
  try {
    const res = await companionApi.saveSettings({
      thousand_interval_sec: Number(thousandIntervalSec.value),
      audience34_interval_sec: Number(audience34IntervalSec.value),
      http_min_interval_sec: Number(httpMinIntervalSec.value),
      merge_grace_sec: Number(mergeGraceSec.value),
      save_raw_archive: Boolean(saveRawArchive.value),
    })
    applyResponse(res)
    ElMessage.success('已保存伴随采集与合场参数')
  } catch (err) {
    error.value = err instanceof Error ? err.message : '保存参数失败'
  } finally {
    savingSettings.value = false
  }
}

async function submitCredential() {
  savingCred.value = true
  error.value = ''
  try {
    const payload =
      credMode.value === 'inline'
        ? { mode: 'inline' as const, cookie: cookieInput.value }
        : { mode: credMode.value, path: pathInput.value.trim() }
    const { credential: saved } = await companionApi.saveCredential(payload)
    credential.value = saved
    cookieInput.value = ''
    emit('updated', saved)
    ElMessage.success('凭据核验通过并已保存')
  } catch (err) {
    error.value = err instanceof Error ? err.message : '凭据核验失败'
  } finally {
    savingCred.value = false
  }
}

async function verifyCurrent() {
  verifyingCred.value = true
  error.value = ''
  try {
    const { credential: saved } = await companionApi.verifyCredential()
    credential.value = saved
    emit('updated', saved)
    ElMessage.success('当前凭据有效')
  } catch (err) {
    error.value = err instanceof Error ? err.message : '凭据复核失败'
    await load(true)
  } finally {
    verifyingCred.value = false
  }
}

async function clearCurrent() {
  try {
    await ElMessageBox.confirm('确认清除本机网页采集凭据？已采集的历史伴随档案不会被删除。', '清除凭据', {
      type: 'warning',
      confirmButtonText: '清除',
      cancelButtonText: '取消',
    })
  } catch {
    return
  }
  deletingCred.value = true
  error.value = ''
  try {
    const { credential: cleared } = await companionApi.deleteCredential()
    credential.value = cleared
    emit('updated', cleared)
    ElMessage.success('已清除本机网页采集凭据')
  } catch (err) {
    error.value = err instanceof Error ? err.message : '清除凭据失败'
  } finally {
    deletingCred.value = false
  }
}

watch(
  () => model.value,
  (open) => {
    if (open) {
      cookieInput.value = ''
      void load()
    }
  },
  { immediate: true },
)
</script>

<template>
  <el-dialog v-model="model" title="伴随采集与合场设置（本机）" width="min(680px, 96vw)">
    <el-alert
      v-if="!isLocal"
      type="warning"
      :closable="false"
      show-icon
      title="仅录制机本机可配置"
      description="出于登录态安全考虑，请在录制机本机打开 http://127.0.0.1:8000 配置网页采集凭据、榜单周期与合场静默等待期。"
    />
    <div v-else v-loading="loading">
      <el-alert v-if="error" :title="error" type="error" :closable="false" show-icon />

      <h3>抖音网页采集凭据</h3>
      <el-descriptions :column="2" size="small" border>
        <el-descriptions-item label="当前状态">
          <el-tag v-if="credential.state === 'valid'" type="success" size="small">已核验有效</el-tag>
          <el-tag v-else-if="credential.state === 'invalid'" type="danger" size="small">已失效</el-tag>
          <el-tag v-else type="info" size="small">未配置</el-tag>
        </el-descriptions-item>
        <el-descriptions-item label="核验账号">
          <template v-if="credential.collector_uid">
            {{ credential.nickname || '已登录账号' }}（UID {{ credential.collector_uid }}）
          </template>
          <template v-else>—</template>
        </el-descriptions-item>
        <el-descriptions-item label="来源方式">
          {{ formatMode(credential.mode) }}
        </el-descriptions-item>
        <el-descriptions-item label="最近核验">{{ fmtTime(credential.verified_at) }}</el-descriptions-item>
        <el-descriptions-item v-if="credential.source_path" label="来源路径" :span="2">
          {{ credential.source_path }}
        </el-descriptions-item>
        <el-descriptions-item v-if="credential.last_error" label="最近异常" :span="2">
          <span class="warn-text">{{ credential.last_error }}</span>
        </el-descriptions-item>
      </el-descriptions>

      <div class="form-row">
        <el-button
          size="small"
          :disabled="credential.state === 'unconfigured'"
          :loading="verifyingCred"
          @click="verifyCurrent"
        >
          复核当前凭据
        </el-button>
        <el-button
          size="small"
          type="danger"
          plain
          :disabled="credential.state === 'unconfigured'"
          :loading="deletingCred"
          @click="clearCurrent"
        >
          清除凭据
        </el-button>
      </div>

      <el-form label-position="top" class="form-row" @submit.prevent="submitCredential">
        <el-form-item label="配置方式">
          <el-radio-group v-model="credMode" size="small">
            <el-radio-button value="inline">粘贴 Cookie</el-radio-button>
            <el-radio-button value="import_yaml">导入 YAML 副本</el-radio-button>
            <el-radio-button value="external_yaml">只读引用 YAML / 账号目录</el-radio-button>
          </el-radio-group>
        </el-form-item>
        <el-form-item v-if="credMode === 'inline'" label="抖音网页 Cookie（仅提交核验，不回显）">
          <el-input
            v-model="cookieInput"
            type="textarea"
            :rows="3"
            placeholder="粘贴 live.douyin.com 已登录请求头中的 Cookie 字符串"
            autocomplete="off"
          />
        </el-form-item>
        <el-form-item v-else label="本机 douyin_live_lab 凭据 YAML 或账号目录路径">
          <el-input
            v-model="pathInput"
            placeholder="例如 D:\path\to\credential.yaml 或 douyin_live_lab\private\accounts"
          />
        </el-form-item>
        <p class="muted">
          凭据仅保存在录制机本机工作目录，绝不向前端或局域网回传明文；不修改模拟器抖音无登录基线。若同机同时运行
          douyin_live_lab，请勿共用同一账号，建议错开运行或使用独立/备用账号。
        </p>
        <el-button
          native-type="submit"
          type="primary"
          size="small"
          :loading="savingCred"
          :disabled="credMode === 'inline' ? !cookieInput.trim() : !pathInput.trim()"
        >
          核验并保存凭据
        </el-button>
      </el-form>

      <h3>榜单采集周期与自然下播合场静默等待</h3>
      <el-form label-position="top" @submit.prevent="saveConfig">
        <div class="cards">
          <el-form-item label="千钻排行周期（秒，15～3600）">
            <el-input-number v-model="thousandIntervalSec" :min="15" :max="3600" :step="15" :precision="0" />
          </el-form-item>
          <el-form-item label="34 榜单周期（秒，30～3600）">
            <el-input-number v-model="audience34IntervalSec" :min="30" :max="3600" :step="30" :precision="0" />
          </el-form-item>
          <el-form-item label="单账号最小间隔（秒，0.5～60）">
            <el-input-number v-model="httpMinIntervalSec" :min="0.5" :max="60" :step="0.5" :precision="1" />
          </el-form-item>
          <el-form-item label="自然下播合场等待（秒，0～3600）">
            <el-input-number v-model="mergeGraceSec" :min="0" :max="3600" :step="60" :precision="0" />
          </el-form-item>
        </div>
        <p class="muted">{{ graceHint }}</p>
        <el-form-item label="原始报文留存（伴随数据/raw/）">
          <el-switch v-model="saveRawArchive" active-text="留存压缩原始报文（用于后续补提点赞或新字段）" />
        </el-form-item>
        <p class="muted">
          仅留存下行 WebSocket 原始帧与上榜人员变化时的榜单 HTTP 响应体，按轮次编号只读压缩，绝不保存任何 Cookie、请求头或签名地址。
        </p>
        <el-button native-type="submit" type="primary" size="small" :loading="savingSettings">
          保存参数
        </el-button>
      </el-form>
    </div>
  </el-dialog>
</template>
