<script setup lang="ts">
import { computed, ref } from 'vue'
import { useRouter } from 'vue-router'
import { api } from '../api'
import type { Alert, Instance, Overview } from '../api/types'
import { fmtClock, fmtTime, shortId } from '../format'
import { alertTypeLabel, alertTypeType, instanceReasonLabel, instanceStatusLabel, instanceStatusType, reasonLabel } from '../labels'
import { disabledInstanceCount, visibleOverviewInstances } from '../instances'
import { usePageLoader } from '../poller'
import { PAGE_SIZES, usePager } from '../pager'
import { onLocalConsole } from '../api/segmentUploads'
import CompanionSettingsDialog from '../components/CompanionSettingsDialog.vue'

const router = useRouter()
const overview = ref<Overview | null>(null)
const instances = ref<Instance[]>([])
const companionSettingsOpen = ref(false)
const { page, size, total, query, fit } = usePager(20)

usePageLoader(async () => {
  const [o, i] = await Promise.all([
    api.overview(query()),
    api.instances({ limit: 200 }),
  ])
  overview.value = o
  instances.value = i.items
  fit(o.alerts)
})

const counts = computed(() => overview.value?.instance_counts ?? {})
const bypassOnly = computed(() => overview.value?.mumu_mode === 'bypass_only')
const bypassBannerTitle = computed(() =>
  overview.value?.mumu_status_detail
    || '本机未安装 MuMu 模拟器，当前以无模拟器运行态运行：原始流录制、伴随采集与上传平台均可正常使用',
)
const visibleInstances = computed(() => visibleOverviewInstances(instances.value))
const disabledCount = computed(() => disabledInstanceCount(instances.value))
const hasDegradedCredentialAlert = computed(() =>
  (overview.value?.alerts?.items ?? []).some((a) => a.type === 'companion_credential_invalid'),
)
const showCredentialBanner = computed(
  () => overview.value?.companion_credential_state === 'invalid' || hasDegradedCredentialAlert.value,
)
const credentialBannerType = computed<'error' | 'warning'>(() =>
  overview.value?.companion_credential_state === 'invalid' ? 'error' : 'warning',
)
const credentialBannerTitle = computed(() =>
  overview.value?.companion_credential_state === 'invalid'
    ? '抖音网页采集凭据已失效，需登录的礼物与千钻榜已暂停，其余项目已自动降级纯游客采集（视频录制与自动投稿不受影响）'
    : '本机尚未配置抖音网页采集凭据，开启礼物或千钻榜的场次当前处于纯游客降级采集中（视频录制与自动投稿不受影响）',
)

function objectName(a: Alert): string {
  if (a.object_type === 'system') return a.nickname || '系统运行状态'
  if (a.object_type === 'companion') return a.nickname ? `网页采集账号 · ${a.nickname}` : '网页采集凭据'
  const name = a.nickname || a.target_raw || (a.target_id ? `主播 ${shortId(a.target_id)}` : '')
  if (a.object_type === 'segment') return `${name} · 任务 ${shortId(a.job_id)} 第 ${a.segment_index} 片`
  if (a.object_type === 'simulator_volume') return `${name} · 模拟器第 ${a.segment_index} 卷`
  if (a.object_type === 'origin_volume') return `${name} · 原始流第 ${a.segment_index} 卷`
  if (a.object_type === 'job') return `${name} · 任务 ${shortId(a.job_id)}`
  return name || '—'
}

function detail(a: Alert): string {
  if (a.type === 'retrying') {
    const next = (a.retry_at ?? 0) > (overview.value?.generated_at ?? 0) ? `下次 ${fmtClock(a.retry_at)}` : '等待重试'
    return `第 ${a.attempts ?? '—'} 次，${next}；${reasonLabel(a.reason)}`
  }
  return reasonLabel(a.reason)
}

function open(a: Alert) {
  if (a.object_type === 'companion' || a.type === 'companion_credential_invalid') {
    if (onLocalConsole()) companionSettingsOpen.value = true
  } else if (a.object_type === 'simulator_volume' && a.target_id && a.session_key) {
    router.push({ path: '/segments', query: { target_id: a.target_id, session_key: a.session_key } })
  } else if (a.object_type === 'origin_volume' && a.target_id && a.session_key) {
    router.push({ path: '/jobs', query: { target_id: a.target_id, session_key: a.session_key } })
  } else if (a.type.startsWith('companion_') && a.target_id && a.session_key) {
    router.push({ path: '/jobs', query: { target_id: a.target_id, session_key: a.session_key } })
  } else if (a.type === 'retrying' || a.type === 'needs_fix' || a.object_type === 'origin_volume') {
    router.push({ path: '/targets', query: { notice: 'true', focus: a.target_id ?? '' } })
  } else if (a.object_type === 'segment' && a.job_id) {
    router.push({ path: '/segments', query: { job_id: a.job_id, focus: String(a.segment_index ?? '') } })
  } else if (a.job_id) {
    router.push({ path: '/jobs', query: { job: a.job_id } })
  }
}
</script>

<template>
  <div>
    <el-alert
      v-if="bypassOnly"
      type="info"
      :closable="false"
      show-icon
      :title="bypassBannerTitle"
      style="margin-bottom: 12px"
    />
    <el-alert
      v-if="showCredentialBanner"
      :type="credentialBannerType"
      :closable="false"
      show-icon
      :title="credentialBannerTitle"
    >
      <el-button v-if="onLocalConsole()" size="small" type="primary" @click="companionSettingsOpen = true">
        {{ overview?.companion_credential_state === 'invalid' ? '更新网页采集凭据' : '配置网页采集凭据' }}
      </el-button>
      <span v-else class="muted">请在录制机本机 http://127.0.0.1:8000 配置或更新凭据</span>
    </el-alert>
    <div class="cards">
      <el-card shadow="never"><div class="metric-label">正在录制</div><div class="metric">{{ overview?.recording_count ?? '—' }}</div></el-card>
      <el-card shadow="never"><div class="metric-label">排队任务</div><div class="metric">{{ overview?.pending_count ?? '—' }}</div></el-card>
      <el-card shadow="never">
        <div class="metric-label">空闲 / 离线实例</div>
        <div class="metric">{{ counts.idle ?? '—' }} / {{ counts.offline ?? '—' }}</div>
        <div v-if="counts.booting" class="warn-text">开机中 {{ counts.booting }}</div>
        <div v-if="counts.reconcile" class="warn-text">待对账 {{ counts.reconcile }}</div>
      </el-card>
      <el-card shadow="never">
        <div class="metric-label">今日完成成片</div>
        <div class="metric">{{ overview?.today_finished_segments ?? '—' }}</div>
        <div class="muted">按北京时间当日计（{{ overview?.statistics_timezone ?? 'Asia/Shanghai' }}）</div>
      </el-card>
    </div>

    <div class="section-head">
      <h3>实例</h3>
      <span v-if="disabledCount" class="muted">
        另有 {{ disabledCount }} 个本机实例未启用 ·
        <router-link to="/instances">前往实例页设置</router-link>
      </span>
    </div>
    <div class="instance-strip">
      <router-link
        v-for="i in visibleInstances"
        :key="i.vmindex"
        class="instance-card"
        :to="i.job_id ? { path: '/jobs', query: { job: i.job_id } } : '/instances'"
      >
        <div><strong>#{{ i.vmindex }}</strong> {{ i.name }}</div>
        <el-tag :type="instanceStatusType(i.status)" size="small">{{ instanceStatusLabel(i.status) }}</el-tag>
        <div class="muted">{{ i.nickname || (i.reason ? instanceReasonLabel(i.reason) : '—') }}</div>
      </router-link>
      <span v-if="!visibleInstances.length" class="muted">
        <template v-if="disabledCount">
          暂无已启用实例 · <router-link to="/instances">去实例页启用</router-link>
        </template>
        <template v-else-if="bypassOnly">无模拟器运行态（不依赖 MuMu 实例）</template>
        <template v-else>暂无实例</template>
      </span>
    </div>

    <h3>告警（{{ total }}）</h3>
    <el-table :data="overview?.alerts.items ?? []" size="small" empty-text="暂无告警" @row-click="open">
      <el-table-column label="时间" min-width="130">
        <template #default="{ row }">{{ fmtTime(row.timestamp) }}</template>
      </el-table-column>
      <el-table-column label="类型" min-width="110">
        <template #default="{ row }"><el-tag :type="alertTypeType(row.type)" size="small">{{ alertTypeLabel(row.type) }}</el-tag></template>
      </el-table-column>
      <el-table-column label="对象" min-width="200">
        <template #default="{ row }">{{ objectName(row) }}</template>
      </el-table-column>
      <el-table-column label="说明" min-width="240">
        <template #default="{ row }">{{ detail(row) }}</template>
      </el-table-column>
    </el-table>
    <el-pagination
      v-model:current-page="page"
      v-model:page-size="size"
      :total="total"
      :page-sizes="PAGE_SIZES"
      layout="total, sizes, prev, pager, next"
      size="small"
    />
    <CompanionSettingsDialog v-model="companionSettingsOpen" />
  </div>
</template>
