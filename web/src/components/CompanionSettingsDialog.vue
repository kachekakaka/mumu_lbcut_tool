<script setup lang="ts">
import { computed, ref, watch } from 'vue'
import { ElMessage, ElMessageBox } from 'element-plus'
import {
  COMPANION_ITEM_META,
  cloneCompanionItems,
  companionApi,
  companionItemsAnyEnabled,
  type CompanionCredentialStatus,
  type CompanionItems,
  type CompanionSettingsResponse,
} from '../api/companion'
import { onLocalConsole } from '../api/segmentUploads'
import { fmtTime } from '../format'
import HelpTip from './HelpTip.vue'

const model = defineModel<boolean>({ required: true })
const emit = defineEmits<{ updated: [status: CompanionCredentialStatus] }>()

const isLocal = computed(() => onLocalConsole())
const activeTab = ref<'items' | 'credential' | 'schedule'>('items')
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
const audience30IntervalSec = ref<number>(30)
const httpMinIntervalSec = ref<number>(1.5)
const mergeGraceSec = ref<number>(300)
const saveRawArchive = ref<boolean>(true)
const defaultItems = ref<CompanionItems>(cloneCompanionItems())

const chatMeta = COMPANION_ITEM_META.filter((i) => i.group === 'chat')
const rankMeta = COMPANION_ITEM_META.filter((i) => i.group === 'rank')
const visitorMeta = COMPANION_ITEM_META.filter((i) => i.group === 'visitor')

const anyItemEnabled = computed(() => companionItemsAnyEnabled(defaultItems.value))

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

function selectAllItems() {
  defaultItems.value = cloneCompanionItems()
}

function selectGuestOnlyItems() {
  defaultItems.value = {
    ...cloneCompanionItems(),
    gift: false,
    rank_thousand: false,
  }
}

function applyResponse(res: CompanionSettingsResponse) {
  thousandIntervalSec.value = res.thousand_interval_sec
  audience34IntervalSec.value = res.audience34_interval_sec
  audience30IntervalSec.value = res.audience30_interval_sec ?? 30
  httpMinIntervalSec.value = res.http_min_interval_sec
  mergeGraceSec.value = res.merge_grace_sec
  saveRawArchive.value = res.save_raw_archive ?? true
  defaultItems.value = cloneCompanionItems(res.default_items)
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
  if (!anyItemEnabled.value) {
    error.value = '至少保留一项全局默认采集内容，如需完全停止请关闭各主播的伴随总开关'
    return
  }
  savingSettings.value = true
  error.value = ''
  try {
    const res = await companionApi.saveSettings({
      thousand_interval_sec: Number(thousandIntervalSec.value),
      audience34_interval_sec: Number(audience34IntervalSec.value),
      audience30_interval_sec: Number(audience30IntervalSec.value),
      http_min_interval_sec: Number(httpMinIntervalSec.value),
      merge_grace_sec: Number(mergeGraceSec.value),
      save_raw_archive: Boolean(saveRawArchive.value),
      default_items: cloneCompanionItems(defaultItems.value),
    })
    applyResponse(res)
    ElMessage.success('已保存伴随采集与合场参数（在播场次将立即生效）')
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
      activeTab.value = 'items'
      cookieInput.value = ''
      void load()
    }
  },
  { immediate: true },
)
</script>

<template>
  <el-dialog v-model="model" title="伴随采集与合场设置（本机）" width="min(700px, 96vw)">
    <el-alert
      v-if="!isLocal"
      type="warning"
      :closable="false"
      show-icon
      title="仅录制机本机可配置"
      description="出于登录态安全考虑，请在录制机本机打开 http://127.0.0.1:8000 配置网页采集凭据、榜单周期与合场静默等待期。"
    />
    <div v-else v-loading="loading">
      <el-alert v-if="error" :title="error" type="error" :closable="false" show-icon class="mb-gap" />

      <div class="capsule-tabs" role="tablist" aria-label="伴随设置分组">
        <button
          type="button"
          role="tab"
          :aria-selected="activeTab === 'items'"
          :class="['capsule-tab', { active: activeTab === 'items' }]"
          @click="activeTab = 'items'"
        >
          采集项
        </button>
        <button
          type="button"
          role="tab"
          :aria-selected="activeTab === 'credential'"
          :class="['capsule-tab', { active: activeTab === 'credential' }]"
          @click="activeTab = 'credential'"
        >
          网页凭据
          <span
            v-if="credential.state === 'invalid'"
            class="tab-dot tab-dot-danger"
            title="当前凭据已失效"
            aria-hidden="true"
          />
          <span
            v-else-if="credential.state === 'valid'"
            class="tab-dot tab-dot-ok"
            title="凭据有效"
            aria-hidden="true"
          />
        </button>
        <button
          type="button"
          role="tab"
          :aria-selected="activeTab === 'schedule'"
          :class="['capsule-tab', { active: activeTab === 'schedule' }]"
          @click="activeTab = 'schedule'"
        >
          周期与合场
        </button>
      </div>

      <!-- Tab 1: 采集项 -->
      <el-form v-if="activeTab === 'items'" label-position="top" @submit.prevent="saveConfig">
        <div class="items-toolbar">
          <div class="section-heading">
            <span>全局默认采集项</span>
            <HelpTip content="单主播可在主播页单独覆盖；仅标「需登录」的两项需要登录凭据，缺凭据时自动降级纯游客保底续采。" />
          </div>
          <div class="quick-actions">
            <el-button size="small" @click="selectAllItems">全选</el-button>
            <el-button size="small" @click="selectGuestOnlyItems">仅纯游客</el-button>
          </div>
        </div>
        <div v-if="!anyItemEnabled" class="warn-text mb-gap">至少保留一项采集内容</div>

        <div class="item-group">
          <div class="item-group-title">公屏互动（写入 messages.jsonl）</div>
          <div class="item-checks">
            <el-tooltip v-for="item in chatMeta" :key="item.key" :content="item.hint" placement="top">
              <el-checkbox v-model="defaultItems[item.key]">
                {{ item.label }}
                <el-tag v-if="item.needsLogin" size="small" type="warning" effect="plain" class="login-pill">需登录</el-tag>
              </el-checkbox>
            </el-tooltip>
          </div>
        </div>

        <div class="item-group">
          <div class="item-group-title">HTTP 榜单（按去重人员集合变化留快照）</div>
          <div class="item-checks">
            <el-tooltip v-for="item in rankMeta" :key="item.key" :content="item.hint" placement="top">
              <el-checkbox v-model="defaultItems[item.key]">
                {{ item.label }}
                <el-tag v-if="item.needsLogin" size="small" type="warning" effect="plain" class="login-pill">需登录</el-tag>
              </el-checkbox>
            </el-tooltip>
          </div>
        </div>

        <div class="item-group">
          <div class="item-group-title">观众档案补充</div>
          <div class="item-checks">
            <el-tooltip v-for="item in visitorMeta" :key="item.key" :content="item.hint" placement="top">
              <el-checkbox v-model="defaultItems[item.key]">
                {{ item.label }}
              </el-checkbox>
            </el-tooltip>
          </div>
        </div>

        <div class="tab-footer">
          <el-button native-type="submit" type="primary" size="small" :loading="savingSettings" :disabled="!anyItemEnabled">
            保存参数
          </el-button>
        </div>
      </el-form>

      <!-- Tab 2: 网页凭据 -->
      <div v-else-if="activeTab === 'credential'">
        <div class="section-heading mb-gap">
          <span>抖音网页采集凭据</span>
          <HelpTip content="凭据仅保存在录制机本机工作目录且不回传前端，切勿与 douyin_live_lab 共用同一登录号同时采集相同房间。仅「礼物与千钻里程碑」及「千钻排行」需登录，其余互动与 34/30 榜始终可走纯游客通道。" />
        </div>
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
      </div>

      <!-- Tab 3: 周期与合场 -->
      <el-form v-else label-position="top" @submit.prevent="saveConfig">
        <div class="schedule-grid">
          <el-form-item label="千钻排行周期（秒）">
            <el-input-number v-model="thousandIntervalSec" :min="15" :max="3600" :step="15" :precision="0" size="small" />
          </el-form-item>
          <el-form-item label="34 榜单周期（秒）">
            <el-input-number v-model="audience34IntervalSec" :min="30" :max="3600" :step="30" :precision="0" size="small" />
          </el-form-item>
          <el-form-item label="30 在线榜周期（秒）">
            <el-input-number v-model="audience30IntervalSec" :min="10" :max="3600" :step="10" :precision="0" size="small" />
          </el-form-item>
          <el-form-item label="登录账号最小间隔（秒）">
            <el-input-number v-model="httpMinIntervalSec" :min="0.5" :max="60" :step="0.5" :precision="1" size="small" />
          </el-form-item>
          <el-form-item label="自然下播合场等待（秒）">
            <el-input-number v-model="mergeGraceSec" :min="0" :max="3600" :step="60" :precision="0" size="small" />
          </el-form-item>
        </div>
        <p class="muted compact-hint">{{ graceHint }}</p>
        <el-form-item>
          <template #label>
            <span>原始报文留存（伴随数据/raw/）</span>
            <HelpTip content="仅留存实际收到的下行 WebSocket 原始帧与上榜人员变化时的榜单 HTTP 响应体，按轮次编号只读压缩，用于后续补提点赞或新字段；绝不保存任何 Cookie、请求头或签名地址。" />
          </template>
          <el-switch v-model="saveRawArchive" active-text="留存压缩原始报文" />
        </el-form-item>
        <div class="tab-footer">
          <el-button native-type="submit" type="primary" size="small" :loading="savingSettings" :disabled="!anyItemEnabled">
            保存参数
          </el-button>
        </div>
      </el-form>
    </div>
  </el-dialog>
</template>

<style scoped>
.mb-gap {
  margin-bottom: 10px;
}
.tab-dot {
  width: 7px;
  height: 7px;
  border-radius: 50%;
}
.tab-dot-ok {
  background: var(--el-color-success);
}
.tab-dot-danger {
  background: var(--el-color-danger);
}
.capsule-tab.active .tab-dot-ok {
  background: #c2f0b6;
}
.items-toolbar {
  display: flex;
  flex-wrap: wrap;
  align-items: center;
  justify-content: space-between;
  gap: 8px;
  margin-bottom: 10px;
}
.section-heading {
  display: inline-flex;
  align-items: center;
  font-weight: 600;
  font-size: 14px;
}
.quick-actions {
  display: inline-flex;
  align-items: center;
  gap: 6px;
}
.item-group {
  margin-bottom: 10px;
  padding: 8px 10px;
  border: 1px solid var(--el-border-color-lighter);
  border-radius: 6px;
}
.item-group-title {
  font-size: 12px;
  color: var(--el-text-color-secondary);
  margin-bottom: 6px;
}
.item-checks {
  display: flex;
  flex-wrap: wrap;
  gap: 8px 14px;
}
.login-pill {
  margin-left: 4px;
}
.schedule-grid {
  display: grid;
  grid-template-columns: repeat(auto-fill, minmax(190px, 1fr));
  gap: 4px 14px;
}
.compact-hint {
  margin: 0 0 12px;
  font-size: 12px;
}
.tab-footer {
  display: flex;
  justify-content: flex-end;
  margin-top: 10px;
}
</style>
