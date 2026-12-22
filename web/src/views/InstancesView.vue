<script setup lang="ts">
import { computed, onMounted, reactive, ref, watch } from 'vue'
import { api } from '../api'
import type { IdleShutdownSettings, Instance } from '../api/types'
import { onLocalConsole } from '../api/segmentUploads'
import { fmtTime, shortId } from '../format'
import { disableInstanceReason, hostPowerHint } from '../instances'
import { INSTANCE_STATUS, instanceReasonLabel, instanceStatusLabel, instanceStatusType } from '../labels'
import { ops } from '../operations'
import { boolParam, PAGE_SIZES, usePager } from '../pager'
import { canControl, connection, refreshNow, usePageLoader } from '../poller'
import IdleShutdownSettingsDialog from '../components/IdleShutdownSettingsDialog.vue'

const filters = reactive({ status: '', enabled: '' })
const items = ref<Instance[]>([])
const idlePolicy = ref<IdleShutdownSettings | null>(null)
const idleDialogOpen = ref(false)
const { page, size, total, query, fit } = usePager()
const discovered = computed(() => connection.system?.discovered_instance_count)
const bypassOnly = computed(() => connection.system?.mumu_mode === 'bypass_only')
const waiting = computed(() => !bypassOnly.value && discovered.value === null)
const emptyText = computed(() => {
  if (bypassOnly.value) return '无模拟器运行态（本机未安装 MuMu 模拟器）'
  if (discovered.value == null) return '正在读取实例列表'
  return discovered.value === 0 ? '未发现实例' : '没有符合条件的实例'
})
const canEditIdleShutdown = computed(() => onLocalConsole() && (idlePolicy.value ? idlePolicy.value.local_editable : true))
const idlePolicySummary = computed(() => {
  const p = idlePolicy.value
  if (!p) return ''
  if (p.isolated_test_disabled) return '闲时关机：隔离测试模式已自动禁用'
  if (!p.enabled) return '闲时关机：已关闭'
  const hh = (h: number) => `${String(h).padStart(2, '0')}:00`
  if (p.start_hour === p.end_hour) {
    return `闲时关机：全天连续空闲满 ${p.idle_minutes} 分钟自动关闭`
  }
  return `闲时关机：每天 ${hh(p.start_hour)}～${hh(p.end_hour)} 连续空闲满 ${p.idle_minutes} 分钟自动关闭`
})

async function loadIdlePolicy() {
  try {
    idlePolicy.value = await api.idleShutdown()
  } catch {
    // 读取策略失败不影响实例列表展示
  }
}

onMounted(() => {
  void loadIdlePolicy()
})

usePageLoader(async () => {
  const p = await api.instances({
    ...query(),
    status: filters.status || undefined,
    enabled: boolParam(filters.enabled),
  })
  items.value = p.items
  fit(p)
})
watch(filters, () => {
  page.value = 1
  void refreshNow()
}, { deep: true })

function toggleEnabled(row: Instance) {
  const next = !row.enabled
  ops.start(
    'instance',
    String(row.vmindex),
    `${next ? '启用' : '停用'}实例：#${row.vmindex} ${row.name || ''}`.trim(),
    (key) => api.setInstanceEnabled(row.vmindex, next, key),
  )
  return false
}

function toggleLoggedIn(row: Instance) {
  const next = !row.douyin_logged_in
  ops.start(
    'instance',
    String(row.vmindex),
    `${next ? '标记已登录抖音' : '取消已登录抖音'}：#${row.vmindex} ${row.name || ''}`.trim(),
    (key) => api.setInstanceLoggedIn(row.vmindex, next, key),
  )
  return false
}
</script>

<template>
  <div>
    <el-alert v-if="bypassOnly" type="info" :closable="false" show-icon
      title="本机未安装 MuMu 模拟器，当前以无模拟器运行态运行"
      :description="connection.system?.mumu_status_detail || '仅支持原始流录制、伴随采集与上传平台；不拉起模拟器且不执行闲时关机。'" />
    <el-alert v-else-if="waiting" type="info" :closable="false"
      title="正在等待 MuMu 响应，将自动重试。"
      :description="items.length ? '下表为上次记录，取得本次实例列表后才会分配录制任务。' : undefined" />
    <el-alert v-else-if="discovered === 0 && items.length" type="info" :closable="false"
      title="未发现实例。下表保留了已有的实例记录。" />
    <div class="toolbar">
      <el-select v-model="filters.enabled" placeholder="参与录播" clearable size="small" style="width: 120px">
        <el-option label="仅已启用" value="true" />
        <el-option label="仅未启用" value="false" />
      </el-select>
      <el-select v-model="filters.status" placeholder="全部状态" clearable size="small" style="width: 140px">
        <el-option v-for="(label, key) in INSTANCE_STATUS" :key="key" :label="label" :value="key" />
      </el-select>
      <el-button v-if="canEditIdleShutdown" size="small" @click="idleDialogOpen = true">闲时关机设置</el-button>
      <span v-if="idlePolicySummary" class="muted">
        {{ idlePolicySummary }}<template v-if="!canEditIdleShutdown">（仅录制机本机可修改）</template>
      </span>
      <span class="muted">勾选“参与录播”后调度器才会向该模拟器派发任务，修改立即持久化</span>
    </div>
    <el-table :data="items" row-key="vmindex" size="small" stripe :empty-text="emptyText">
      <el-table-column prop="vmindex" label="编号" width="70" />
      <el-table-column prop="name" label="名称" min-width="120" />
      <el-table-column label="参与录播" width="95">
        <template #default="{ row }">
          <el-tooltip :disabled="!disableInstanceReason(row)" :content="disableInstanceReason(row)" placement="top">
            <span>
              <el-switch
                :model-value="row.enabled"
                :loading="ops.busy(String(row.vmindex), 'instance')"
                :disabled="!canControl || !!disableInstanceReason(row)"
                :before-change="() => toggleEnabled(row)"
              />
            </span>
          </el-tooltip>
        </template>
      </el-table-column>
      <el-table-column label="已登录抖音" width="100">
        <template #default="{ row }">
          <el-switch
            :model-value="Boolean(row.douyin_logged_in)"
            :loading="ops.busy(String(row.vmindex), 'instance')"
            :disabled="!canControl"
            aria-label="已登录抖音"
            :before-change="() => toggleLoggedIn(row)"
          />
        </template>
      </el-table-column>
      <el-table-column label="状态" min-width="150">
        <template #default="{ row }">
          <template v-if="row.enabled || row.status === 'reconcile'">
            <el-tag :type="instanceStatusType(row.status)" size="small">{{ instanceStatusLabel(row.status) }}</el-tag>
          </template>
          <template v-else>
            <el-tag type="info" size="small">未启用</el-tag>
            <span class="muted gap-left">（{{ hostPowerHint(row) }}）</span>
          </template>
        </template>
      </el-table-column>
      <el-table-column label="当前任务" min-width="160">
        <template #default="{ row }">
          <router-link v-if="row.job_id" :to="{ path: '/jobs', query: { job: row.job_id } }">{{ shortId(row.job_id) }}</router-link>
          <span v-if="row.job_id" class="gap-left">{{ row.nickname || row.target_id || '' }}</span>
          <span v-else>—</span>
        </template>
      </el-table-column>
      <el-table-column label="原因" min-width="180">
        <template #default="{ row }">
          <div v-if="row.login_expired_at">
            <el-tag type="warning" size="small">抖音登录已失效，自动取消登录标记，请核查后重新开启</el-tag>
          </div>
          <span v-if="row.reason || !row.login_expired_at">{{ instanceReasonLabel(row.reason) }}</span>
        </template>
      </el-table-column>
      <el-table-column label="状态更新时间" min-width="130">
        <template #default="{ row }">{{ fmtTime(row.updated_at) }}</template>
      </el-table-column>
    </el-table>
    <el-pagination v-model:current-page="page" v-model:page-size="size" :total="total" :page-sizes="PAGE_SIZES" layout="total, sizes, prev, pager, next" size="small" />
    <IdleShutdownSettingsDialog
      v-model="idleDialogOpen"
      :initial="idlePolicy"
      @saved="(next) => { idlePolicy = next }"
    />
  </div>
</template>
