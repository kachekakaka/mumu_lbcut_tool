<script setup lang="ts">
import { computed, ref } from 'vue'
import { ElMessage } from 'element-plus'
import { api } from '../api'
import type { Target } from '../api/types'
import { originState } from '../labels'

const props = defineProps<{ target: Target; writable: boolean }>()
const emit = defineEmits<{ saved: [] }>()
const tiers = ['标清', '540P', '720P', '1080P', '原画']
const min = computed(() => props.target.origin_stream_min_tier ?? 5)
const max = computed(() => props.target.origin_stream_max_tier ?? 5)
const current = computed(() => props.target.origin_stream)
const busy = ref(false)

async function save(enabled: boolean, low: number, high: number) {
  if (!props.writable || busy.value) return
  busy.value = true
  try {
    await api.setOrigin(props.target.id, { enabled, min_tier: low, max_tier: high })
    emit('saved')
    if (enabled && current.value?.state === 'recording') ElMessage.info('清晰度将在下次重连或下场生效')
  } catch (error) {
    ElMessage.error(error instanceof Error ? error.message : '保存原始流设置失败')
  } finally {
    busy.value = false
  }
}

function change(event: Event, lower: boolean) {
  const select = event.target as HTMLSelectElement
  const tier = Number(select.value)
  select.value = String(lower ? min.value : max.value)
  void save(Boolean(props.target.origin_stream_enabled), lower ? tier : Math.min(min.value, tier),
    lower ? Math.max(max.value, tier) : tier)
}
</script>

<template>
  <div class="settings">
    <el-switch v-if="writable" :model-value="Boolean(target.origin_stream_enabled)" aria-label="原始流录制"
      :loading="busy" :before-change="() => { save(!target.origin_stream_enabled, min, max); return false }" />
    <span v-else>{{ target.origin_stream_enabled ? '开' : '关' }}</span>
    <template v-if="writable">
      <select aria-label="最低期望" title="最低期望" :disabled="busy" :value="min" @change="change($event, true)">
        <option v-for="(label, i) in tiers" :key="label" :value="i+1">{{ label }}</option>
      </select>～
      <select aria-label="最高期望" title="最高期望" :disabled="busy" :value="max" @change="change($event, false)">
        <option v-for="(label, i) in tiers" :key="label" :value="i+1">{{ label }}</option>
      </select>
    </template>
    <span v-else>{{ tiers[min-1] }} ～ {{ tiers[max-1] }}</span>
  </div>
  <div v-if="current" class="muted">
    {{ originState[current.state] }} {{ current.actual_label }} {{ current.actual_resolution }} · {{ current.volume_count }} 卷
    <div v-if="current.reconnect_count">重连 {{ current.reconnect_count }} 次，估计中断 {{ Math.round(current.estimated_gap_sec) }} 秒</div>
  </div>
</template>

<style scoped>
.settings { display: flex; align-items: center; gap: 4px; }
select {
  background: var(--el-bg-color); color: var(--el-text-color-regular); font: inherit;
  border: 1px solid var(--el-border-color); border-radius: 4px; height: 25px;
}
</style>
