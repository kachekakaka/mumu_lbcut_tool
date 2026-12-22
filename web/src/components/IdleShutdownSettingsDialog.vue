<script setup lang="ts">
import { computed, ref, watch } from 'vue'
import { ElMessage } from 'element-plus'
import { api } from '../api'
import type { IdleShutdownSettings } from '../api/types'
import { onLocalConsole } from '../api/segmentUploads'
import HelpTip from './HelpTip.vue'

const model = defineModel<boolean>({ required: true })
const props = defineProps<{ initial?: IdleShutdownSettings | null }>()
const emit = defineEmits<{ saved: [settings: IdleShutdownSettings] }>()

const isLocal = computed(() => onLocalConsole())
const loading = ref(false)
const saving = ref(false)
const error = ref('')

const enabled = ref(true)
const startHour = ref(3)
const endHour = ref(7)
const idleMinutes = ref(30)
const isolatedTestDisabled = ref(false)

const hourOptions = Array.from({ length: 24 }, (_, hour) => ({
  value: hour,
  label: `${String(hour).padStart(2, '0')}:00`,
}))

const windowHint = computed(() => {
  if (startHour.value === endHour.value) {
    return '开始与结束小时相同：全天 24 小时均允许在连续空闲满阈值后自动关机。'
  }
  const startText = `${String(startHour.value).padStart(2, '0')}:00`
  const endText = `${String(endHour.value).padStart(2, '0')}:00`
  if (startHour.value > endHour.value) {
    return `跨午夜检测窗口：每天 ${startText} 至次日 ${endText}（本机时间）。`
  }
  return `检测窗口：每天 ${startText} 至 ${endText}（本机时间）。`
})

function applyPolicy(policy: IdleShutdownSettings) {
  enabled.value = policy.enabled
  startHour.value = policy.start_hour
  endHour.value = policy.end_hour
  idleMinutes.value = policy.idle_minutes
  isolatedTestDisabled.value = policy.isolated_test_disabled
}

async function load() {
  if (!isLocal.value) return
  if (props.initial) applyPolicy(props.initial)
  loading.value = true
  error.value = ''
  try {
    const res = await api.idleShutdown()
    applyPolicy(res)
  } catch (err) {
    error.value = err instanceof Error ? err.message : '无法读取闲时关机配置'
  } finally {
    loading.value = false
  }
}

async function save() {
  saving.value = true
  error.value = ''
  try {
    const saved = await api.saveIdleShutdown({
      enabled: Boolean(enabled.value),
      start_hour: Number(startHour.value),
      end_hour: Number(endHour.value),
      idle_minutes: Number(idleMinutes.value),
    })
    applyPolicy(saved)
    emit('saved', saved)
    ElMessage.success('已保存模拟器闲时自动关机策略')
    model.value = false
  } catch (err) {
    error.value = err instanceof Error ? err.message : '保存闲时关机策略失败'
  } finally {
    saving.value = false
  }
}

watch(
  () => model.value,
  (open) => {
    if (open) void load()
  },
  { immediate: true },
)
</script>

<template>
  <el-dialog v-model="model" title="模拟器闲时自动关机设置（本机）" width="min(520px, 95vw)">
    <el-alert
      v-if="!isLocal"
      type="warning"
      :closable="false"
      show-icon
      title="仅录制机本机可修改"
      description="请在录制机本机打开 http://127.0.0.1:8000 修改模拟器闲时自动关机策略。"
    />
    <div v-else v-loading="loading">
      <el-alert v-if="error" :title="error" type="error" :closable="false" show-icon class="mb-gap" />
      <el-alert
        v-if="isolatedTestDisabled"
        type="info"
        :closable="false"
        show-icon
        class="mb-gap"
        title="当前为隔离测试模式，闲时自动关机已自动禁用（保存配置仅作持久化）"
      />
      <el-form label-position="top" @submit.prevent="save">
        <el-form-item>
          <template #label>
            <span>闲时自动关机总开关</span>
            <HelpTip content="只关闭已启用且连续空闲满阈值的安卓实例以释放内存，保留 MuMu 主管理器常驻、绝不触碰未启用实例；下次主播开播时会自动按需开机恢复录制。" />
          </template>
          <el-switch v-model="enabled" active-text="允许在指定时段自动关闭空闲的已启用安卓实例" />
        </el-form-item>
        <div class="hour-row">
          <el-form-item label="开始时段（本机小时）">
            <select v-model.number="startHour" class="hour-select" aria-label="开始时段">
              <option v-for="opt in hourOptions" :key="opt.value" :value="opt.value">{{ opt.label }}</option>
            </select>
          </el-form-item>
          <el-form-item label="结束时段（本机小时）">
            <select v-model.number="endHour" class="hour-select" aria-label="结束时段">
              <option v-for="opt in hourOptions" :key="opt.value" :value="opt.value">{{ opt.label }}</option>
            </select>
          </el-form-item>
        </div>
        <p class="muted">{{ windowHint }}</p>
        <el-form-item label="连续空闲阈值（分钟，5～1440）">
          <el-input-number v-model="idleMinutes" :min="5" :max="1440" :step="5" :precision="0" size="small" />
        </el-form-item>
        <div class="dialog-actions">
          <el-button size="small" @click="model = false">取消</el-button>
          <el-button native-type="submit" type="primary" size="small" :loading="saving">保存策略</el-button>
        </div>
      </el-form>
    </div>
  </el-dialog>
</template>

<style scoped>
.mb-gap {
  margin-bottom: 12px;
}
.hour-row {
  display: flex;
  gap: 16px;
  flex-wrap: wrap;
}
.hour-select {
  background: var(--el-bg-color);
  color: var(--el-text-color-regular);
  font: inherit;
  border: 1px solid var(--el-border-color);
  border-radius: 4px;
  height: 28px;
  min-width: 120px;
  padding: 0 8px;
}
.dialog-actions {
  display: flex;
  justify-content: flex-end;
  gap: 8px;
  margin-top: 12px;
}
</style>
