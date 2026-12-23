<script setup lang="ts">
import { computed, onUnmounted, ref, watch } from 'vue'
import { roomsApi, type RoomUserInfo, type VisitorCardResponse } from '../api/rooms'
import { fmtClock } from '../format'
import {
  fmtLevels,
  fmtNumber,
  fmtUserDisplay,
  privacyBadgeClass,
  rankPrivacyBadge,
  stableHistoryKey,
} from '../rooms/formatting'

export interface VisitorCardPkContext {
  anchorNickname: string | null
  isHost: boolean
  modeLabel: string
  scoreValue: string | null
  rankPosition: number | null
}

const model = defineModel<boolean>({ required: true })
const props = defineProps<{
  targetId: string | null
  roomId: string | null
  userKey: string | null
  fallbackLabel: string
  fallbackUser?: Partial<RoomUserInfo> | null
  pkContext?: VisitorCardPkContext | null
}>()

const emit = defineEmits<{
  'filter-room': [payload: { userKey: string; label: string }]
  'lookup-history': [payload: { userKey: string; label: string }]
}>()

const loading = ref(false)
const error = ref('')
const card = ref<VisitorCardResponse | null>(null)
let cardGen = 0
let cardAbort: AbortController | null = null

function cancelCardLoad() {
  cardGen++
  cardAbort?.abort()
  cardAbort = null
}

const effectiveUser = computed<Partial<RoomUserInfo>>(() => card.value?.user ?? props.fallbackUser ?? {})
const displayTitle = computed(() => {
  const name = fmtUserDisplay(effectiveUser.value)
  return name !== '未知观众' ? name : (props.fallbackLabel || '未知观众')
})
const badge = computed(() => rankPrivacyBadge(effectiveUser.value))
const historyKey = computed(() => stableHistoryKey(effectiveUser.value, props.userKey))
const canFilterInRoom = computed(() => {
  if (!props.userKey) return false
  if (props.pkContext && !props.pkContext.isHost) {
    return Boolean(card.value?.activity?.is_active || card.value?.in_visitor_archive)
  }
  return true
})
const realNickname = computed(() => {
  const real = effectiveUser.value.nickname?.trim()
  const shown = effectiveUser.value.display_name?.trim()
  return real && shown && real !== shown ? real : null
})

async function loadCard() {
  if (!model.value || !props.targetId || !props.roomId || !props.userKey) return
  cancelCardLoad()
  const gen = cardGen
  const controller = new AbortController()
  cardAbort = controller
  loading.value = true
  error.value = ''
  card.value = null
  try {
    if (typeof roomsApi.visitorCard === 'function') {
      const res = await roomsApi.visitorCard(props.targetId, props.roomId, props.userKey, controller.signal)
      if (gen !== cardGen) return
      card.value = res
    }
  } catch (err) {
    if (gen === cardGen && !controller.signal.aborted) {
      error.value = err instanceof Error ? err.message : '无法加载完整游客档案，已展示当前上下文信息'
    }
  } finally {
    if (gen === cardGen) {
      cardAbort = null
      loading.value = false
    }
  }
}

watch(
  () => [model.value, props.targetId, props.roomId, props.userKey],
  ([open]) => {
    if (open) void loadCard()
    else cancelCardLoad()
  },
  { immediate: true },
)

onUnmounted(() => cancelCardLoad())

function filterRoom() {
  if (!props.userKey) return
  emit('filter-room', { userKey: props.userKey, label: displayTitle.value })
  model.value = false
}

function lookupHistory() {
  if (!historyKey.value) return
  emit('lookup-history', { userKey: historyKey.value, label: displayTitle.value })
  model.value = false
}
</script>

<template>
  <el-dialog v-model="model" title="游客信息卡片" width="min(460px, 94vw)" class="visitor-card-dialog">
    <div v-loading="loading" class="vc-body">
      <div class="vc-header">
        <div class="vc-title-line">
          <strong class="vc-name">{{ displayTitle }}</strong>
          <span v-if="badge" :class="privacyBadgeClass(badge)">{{ badge }}</span>
          <el-tag v-if="card?.in_visitor_archive" size="small" type="info" effect="plain">已入本场游客库</el-tag>
          <el-tag v-else-if="pkContext && !pkContext.isHost" size="small" type="warning" effect="plain">
            外房 PK 贡献者
          </el-tag>
        </div>
        <div v-if="pkContext" class="vc-pk-context">
          <span>{{ pkContext.modeLabel }}</span>
          <span v-if="pkContext.anchorNickname">· {{ pkContext.isHost ? '本房' : '对方主播' }} {{ pkContext.anchorNickname }}</span>
          <span v-if="pkContext.rankPosition">· 榜 #{{ pkContext.rankPosition }}</span>
          <span v-if="pkContext.scoreValue">· {{ pkContext.scoreValue }} 分</span>
        </div>
        <div v-if="realNickname" class="muted vc-sub">已关联真名：{{ realNickname }}</div>
        <div class="muted vc-sub">
          <span v-if="fmtLevels(effectiveUser)">{{ fmtLevels(effectiveUser) }}</span>
          <span v-else>暂无粉丝团 / 荣耀等级信息</span>
        </div>
      </div>

      <el-alert v-if="error" :title="error" type="info" :closable="false" class="vc-alert" />

      <div v-if="card?.activity" class="vc-stats">
        <div class="vc-stat">
          <span class="vc-stat-label">本场送礼</span>
          <strong class="vc-stat-val gold">
            {{ card.activity.gift_diamonds > 0 ? `约 ${fmtNumber(card.activity.gift_diamonds)} 钻` : '—' }}
          </strong>
          <span v-if="card.activity.gift_count > 0" class="muted">{{ card.activity.gift_count }} 笔</span>
        </div>
        <div class="vc-stat">
          <span class="vc-stat-label">本场发言</span>
          <strong class="vc-stat-val">{{ fmtNumber(card.activity.chat_count) }} 条</strong>
        </div>
        <div class="vc-stat">
          <span class="vc-stat-label">千钻排行</span>
          <strong class="vc-stat-val">
            {{ card.activity.thousand_rank ? `千钻 #${card.activity.thousand_rank}` : (card.activity.thousand_milestone ? '千钻达标' : '—') }}
          </strong>
        </div>
        <div class="vc-stat">
          <span class="vc-stat-label">34 榜单</span>
          <strong class="vc-stat-val">{{ card.activity.audience34_rank ? `34榜 #${card.activity.audience34_rank}` : '—' }}</strong>
        </div>
      </div>

      <div class="vc-meta">
        <div v-if="card?.activity.last_active_at" class="vc-meta-row">
          <span class="muted">本场最近活动</span>
          <span>{{ fmtClock(card.activity.last_active_at) }}</span>
        </div>
        <div class="vc-meta-row">
          <span class="muted">账号标识</span>
          <span v-if="historyKey" class="vc-id">{{ historyKey }}</span>
          <span v-else class="muted">仅本场临时标识（无跨场稳定号）</span>
        </div>
      </div>
    </div>

    <template #footer>
      <div class="vc-footer">
        <el-button size="small" @click="model = false">关闭</el-button>
        <el-button
          v-if="historyKey"
          size="small"
          :type="canFilterInRoom ? 'default' : 'primary'"
          @click="lookupHistory"
        >
          查 TA 跨场历史
        </el-button>
        <el-button v-if="canFilterInRoom" size="small" type="primary" @click="filterRoom">
          {{ pkContext && !pkContext.isHost ? '在本房公屏仅看 TA' : '只看 TA 本场' }}
        </el-button>
      </div>
    </template>
  </el-dialog>
</template>

<style scoped>
.vc-body { display: flex; flex-direction: column; gap: 12px; min-height: 80px; }
.vc-header { display: flex; flex-direction: column; gap: 4px; }
.vc-title-line { display: flex; flex-wrap: wrap; align-items: center; gap: 6px; }
.vc-name { font-size: 16px; color: #0f172a; }
.vc-sub { font-size: 12px; }
.vc-pk-context {
  display: flex;
  flex-wrap: wrap;
  gap: 5px;
  font-size: 12px;
  color: #9a3412;
  background: #fff7ed;
  border: 1px solid #fed7aa;
  border-radius: 6px;
  padding: 4px 8px;
}
.vc-alert { margin: 0; }
.vc-stats {
  display: grid;
  grid-template-columns: repeat(2, minmax(0, 1fr));
  gap: 8px;
}
.vc-stat {
  display: flex;
  flex-direction: column;
  gap: 2px;
  padding: 8px 10px;
  border-radius: 8px;
  background: #f8fafc;
  border: 1px solid #eef2f6;
}
.vc-stat-label { font-size: 11px; color: #64748b; }
.vc-stat-val { font-size: 14px; color: #0f172a; font-variant-numeric: tabular-nums; }
.vc-stat-val.gold { color: #d97706; }
.vc-meta {
  display: flex;
  flex-direction: column;
  gap: 4px;
  padding-top: 8px;
  border-top: 1px solid var(--el-border-color-lighter);
  font-size: 12px;
}
.vc-meta-row {
  display: flex;
  align-items: center;
  justify-content: space-between;
  gap: 10px;
}
.vc-id {
  font-family: ui-monospace, SFMono-Regular, Consolas, monospace;
  color: #334155;
  overflow: hidden;
  text-overflow: ellipsis;
  white-space: nowrap;
  max-width: 260px;
}
.vc-footer {
  display: flex;
  flex-wrap: wrap;
  justify-content: flex-end;
  gap: 8px;
}
</style>
