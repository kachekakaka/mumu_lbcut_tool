<script setup lang="ts">
import { computed, onBeforeUnmount, onMounted, ref, watch } from 'vue'
import { useRoute, useRouter } from 'vue-router'
import { ElMessage } from 'element-plus'
import {
  roomsApi,
  type CompanionEventType,
  type RankSource,
  type RoomListItem,
  type RoomMessageItem,
  type RoomRanksResponse,
  type RoomSummaryResponse,
} from '../api/rooms'
import { onLocalConsole } from '../api/segmentUploads'
import { fmtClock, fmtDuration, fmtTime } from '../format'
import { companionStateLabel, companionStateType, reasonLabel } from '../labels'
import { useMobile } from '../mobile'
import { errorText } from '../poller'
import type { ClickedBucketWindow, TrendSeriesKey } from '../rooms/chartOption'
import {
  ALL_MESSAGE_TYPES,
  DEFAULT_MESSAGE_TYPES,
  eventTypeLabel,
  eventTypeTag,
  fmtGiftSummary,
  fmtNumber,
  fmtSegmentOffset,
  fmtUserDisplay,
} from '../rooms/formatting'
import RoomRankPanel from '../components/RoomRankPanel.vue'
import RoomTrendChart from '../components/RoomTrendChart.vue'

const route = useRoute()
const router = useRouter()
const mobile = useMobile()
const isLocal = computed(() => onLocalConsole())

// 左侧场次列表状态
const listQuery = ref('')
const liveOnly = ref(false)
const targetFilter = computed(() => {
  const raw = route.query.target_id
  return typeof raw === 'string' && raw.trim() ? raw.trim() : undefined
})
const rooms = ref<RoomListItem[]>([])
const roomsTotal = ref(0)
const listLoading = ref(false)
const listError = ref('')

// 当前选中的场次
const selectedTargetId = ref<string | null>(null)
const selectedRoomId = ref<string | null>(null)

// 单场看板状态
const summary = ref<RoomSummaryResponse | null>(null)
const summaryError = ref('')
const bucketSec = ref<60 | 300>(60)
const seriesSelection = ref<TrendSeriesKey[]>(['chat', 'diamonds'])

// 互动明细筛选与分页
const selectedTypes = ref<CompanionEventType[]>([...DEFAULT_MESSAGE_TYPES])
const collapseGifts = ref(true)
const msgKeyword = ref('')
const msgOrder = ref<'asc' | 'desc'>('desc')
const msgPage = ref(1)
const msgPageSize = ref(100)
const messages = ref<RoomMessageItem[]>([])
const messagesTotal = ref(0)
const messagesLoading = ref(false)
const timeWindow = ref<ClickedBucketWindow | null>(null)
const selectedUser = ref<{ userKey: string; label: string } | null>(null)

// 榜单状态
const rankSource = ref<RankSource>('thousand')
const selectedRankSeq = ref<number | null>(null)
const rankData = ref<RoomRanksResponse | null>(null)
const rankLoading = ref(false)

// 在播自动刷新
const autoRefresh = ref(true)
const refreshing = ref(false)
const openingFolder = ref(false)
let pollTimer: ReturnType<typeof setInterval> | null = null
let detailGen = 0
let msgGen = 0
let rankGen = 0

const currentRoomMeta = computed(() =>
  rooms.value.find((r) => r.target_id === selectedTargetId.value && r.room_id === selectedRoomId.value) ?? null,
)
const isCurrentLive = computed(() => Boolean(summary.value?.room.is_live ?? currentRoomMeta.value?.is_live))

async function loadRoomList(selectDefault = false) {
  listLoading.value = true
  try {
    const res = await roomsApi.list({
      target_id: targetFilter.value,
      q: listQuery.value.trim() || undefined,
      live_only: liveOnly.value ? true : undefined,
      limit: 100,
      offset: 0,
    })
    rooms.value = res.items
    roomsTotal.value = res.total
    listError.value = ''

    const paramTid = typeof route.params.targetId === 'string' ? route.params.targetId : null
    const paramRid = typeof route.params.roomId === 'string' ? route.params.roomId : null
    if (paramTid && paramRid) {
      if (selectedTargetId.value !== paramTid || selectedRoomId.value !== paramRid) {
        selectRoom(paramTid, paramRid, false)
      }
    } else if (selectDefault && !selectedRoomId.value && res.items.length > 0) {
      selectRoom(res.items[0].target_id, res.items[0].room_id, false)
    }
  } catch (err) {
    listError.value = errorText(err)
  } finally {
    listLoading.value = false
  }
}

function selectRoom(targetId: string, roomId: string, pushRoute = true) {
  const changed = selectedTargetId.value !== targetId || selectedRoomId.value !== roomId
  selectedTargetId.value = targetId
  selectedRoomId.value = roomId
  if (changed) {
    summary.value = null
    summaryError.value = ''
    messages.value = []
    messagesTotal.value = 0
    rankData.value = null
    selectedRankSeq.value = null
    timeWindow.value = null
    selectedUser.value = null
    msgPage.value = 1
    msgOrder.value = 'desc'
    selectedTypes.value = [...DEFAULT_MESSAGE_TYPES]
  }
  if (pushRoute) {
    const nextPath = `/rooms/${encodeURIComponent(targetId)}/${encodeURIComponent(roomId)}`
    if (route.path !== nextPath) {
      void router.push({ path: nextPath, query: route.query })
    }
  }
  void refreshSelectedRoom()
}

async function loadSummary() {
  if (!selectedTargetId.value || !selectedRoomId.value) return
  const tid = selectedTargetId.value
  const rid = selectedRoomId.value
  const gen = ++detailGen
  try {
    const res = await roomsApi.summary(tid, rid, bucketSec.value)
    if (gen !== detailGen || tid !== selectedTargetId.value || rid !== selectedRoomId.value) return
    summary.value = res
    summaryError.value = ''
  } catch (err) {
    if (gen !== detailGen) return
    summaryError.value = errorText(err)
  }
}

async function loadMessages() {
  if (!selectedTargetId.value || !selectedRoomId.value) return
  const tid = selectedTargetId.value
  const rid = selectedRoomId.value
  const gen = ++msgGen
  messagesLoading.value = true
  try {
    // 按观众筛选时放开全部类型，便于一眼看到该观众进房、发言和送礼完整记录
    if (!selectedUser.value && selectedTypes.value.length === 0) {
      messages.value = []
      messagesTotal.value = 0
      return
    }
    const typesParam = selectedUser.value ? undefined : selectedTypes.value.join(',')
    const res = await roomsApi.messages(tid, rid, {
      types: typesParam,
      collapse_gifts: collapseGifts.value,
      q: msgKeyword.value.trim() || undefined,
      user_key: selectedUser.value?.userKey,
      from_time: timeWindow.value?.fromTime,
      to_time: timeWindow.value?.toTime,
      order: msgOrder.value,
      limit: msgPageSize.value,
      offset: (msgPage.value - 1) * msgPageSize.value,
    })
    if (gen !== msgGen || tid !== selectedTargetId.value || rid !== selectedRoomId.value) return
    messages.value = res.items
    messagesTotal.value = res.total
  } catch (err) {
    if (gen === msgGen) ElMessage.error(`加载互动明细失败：${errorText(err)}`)
  } finally {
    if (gen === msgGen) messagesLoading.value = false
  }
}

async function loadRanks() {
  if (!selectedTargetId.value || !selectedRoomId.value) return
  const tid = selectedTargetId.value
  const rid = selectedRoomId.value
  const src = rankSource.value
  const seq = selectedRankSeq.value
  const gen = ++rankGen
  rankLoading.value = true
  try {
    const res = await roomsApi.ranks(tid, rid, src, seq ?? undefined)
    if (gen !== rankGen || tid !== selectedTargetId.value || rid !== selectedRoomId.value || src !== rankSource.value) return
    rankData.value = res
  } catch (err) {
    if (gen === rankGen) ElMessage.error(`加载榜单失败：${errorText(err)}`)
  } finally {
    if (gen === rankGen) rankLoading.value = false
  }
}

async function refreshSelectedRoom(isAuto = false) {
  if (!selectedTargetId.value || !selectedRoomId.value) return
  if (isAuto && refreshing.value) return
  refreshing.value = true
  try {
    const tasks: Promise<unknown>[] = [loadSummary(), loadMessages()]
    // 自动刷新时，如果用户正在回看历史快照，不强制切回最新快照
    if (!isAuto || selectedRankSeq.value === null) {
      tasks.push(loadRanks())
    }
    await Promise.all(tasks)
  } finally {
    refreshing.value = false
  }
}

function toggleEventType(type: CompanionEventType) {
  const next = new Set(selectedTypes.value)
  if (next.has(type)) next.delete(type)
  else next.add(type)
  selectedTypes.value = ALL_MESSAGE_TYPES.filter((t) => next.has(t))
  msgPage.value = 1
  void loadMessages()
}

function handleSelectBucket(win: ClickedBucketWindow) {
  timeWindow.value = win
  msgOrder.value = 'asc'
  msgPage.value = 1
  void loadMessages()
}

function clearTimeWindow() {
  timeWindow.value = null
  msgOrder.value = 'desc'
  msgPage.value = 1
  void loadMessages()
}

function handleSelectUser(payload: { userKey: string; label: string }) {
  selectedUser.value = payload
  msgPage.value = 1
  void loadMessages()
}

function clearUserFilter() {
  selectedUser.value = null
  msgPage.value = 1
  void loadMessages()
}

function clearTargetFilter() {
  void router.push({ path: '/rooms' })
}

async function openRoomFolder() {
  if (!selectedTargetId.value || !selectedRoomId.value || openingFolder.value) return
  openingFolder.value = true
  try {
    await roomsApi.openFolder(selectedTargetId.value, selectedRoomId.value)
    ElMessage.success('已发送打开伴随目录请求，请在录制机桌面确认')
  } catch (err) {
    ElMessage.error(errorText(err))
  } finally {
    setTimeout(() => { openingFolder.value = false }, 1200)
  }
}

function restartLivePolling() {
  if (pollTimer !== null) {
    clearInterval(pollTimer)
    pollTimer = null
  }
  if (!isCurrentLive.value || !autoRefresh.value) return
  pollTimer = setInterval(() => {
    void loadRoomList(false)
    void refreshSelectedRoom(true)
  }, 5000)
}

watch([listQuery, liveOnly, targetFilter], () => void loadRoomList(true))
watch(
  () => [route.params.targetId, route.params.roomId],
  ([tid, rid]) => {
    if (typeof tid === 'string' && typeof rid === 'string' && tid && rid) {
      if (tid !== selectedTargetId.value || rid !== selectedRoomId.value) {
        selectRoom(tid, rid, false)
      }
    }
  },
)
watch(bucketSec, () => void loadSummary())
watch([collapseGifts, msgOrder, msgPage, msgPageSize], () => void loadMessages())
watch(rankSource, () => {
  selectedRankSeq.value = null
  void loadRanks()
})
watch(selectedRankSeq, () => void loadRanks())
watch([isCurrentLive, autoRefresh], () => restartLivePolling(), { immediate: true })

onMounted(() => {
  void loadRoomList(true)
})
onBeforeUnmount(() => {
  if (pollTimer !== null) {
    clearInterval(pollTimer)
    pollTimer = null
  }
})

function roomOptionLabel(item: RoomListItem): string {
  const liveTag = item.is_live ? '[在播] ' : ''
  return `${liveTag}${item.nickname || item.web_rid || item.target_id} · ${fmtTime(item.started_at)} (${item.message_count}条)`
}

function formatMessageContent(row: RoomMessageItem): string {
  if (row.gift_summary) {
    return fmtGiftSummary(row.content || String(row.detail?.gift_name || '礼物'), row.gift_summary)
  }
  return row.content || '—'
}

function mobileSelectRoom(val: string) {
  const [tid, rid] = val.split('::')
  if (tid && rid) selectRoom(tid, rid)
}
</script>

<template>
  <div class="rooms-layout">
    <!-- 左侧场次栏（桌面宽屏） -->
    <aside v-if="!mobile" class="rooms-sidebar">
      <div class="rooms-sidebar-head">
        <el-input v-model="listQuery" placeholder="搜主播名 / 房号" clearable size="small" />
        <div class="rooms-sidebar-filters">
          <el-checkbox v-model="liveOnly" size="small">仅看在播</el-checkbox>
          <el-button v-if="targetFilter" size="small" link type="primary" @click="clearTargetFilter">查看全部主播</el-button>
        </div>
      </div>
      <el-alert v-if="listError" type="error" :title="listError" :closable="false" show-icon />
      <div v-if="listLoading && !rooms.length" class="muted" style="padding: 12px">加载场次中…</div>
      <div v-else-if="!rooms.length" class="muted" style="padding: 12px">
        暂无已开启伴随采集的场次数据。请先在「主播」页为主播开启「伴随采集」。
      </div>
      <div v-else class="room-list">
        <button
          v-for="item in rooms"
          :key="`${item.target_id}:${item.room_id}`"
          type="button"
          class="room-list-item"
          :class="{ active: item.target_id === selectedTargetId && item.room_id === selectedRoomId }"
          @click="selectRoom(item.target_id, item.room_id)"
        >
          <div class="room-item-top">
            <span class="room-item-name">{{ item.nickname || item.web_rid || item.target_id }}</span>
            <el-tag :type="item.is_live ? 'success' : companionStateType(item.state)" size="small">
              {{ item.is_live ? '在播采集' : companionStateLabel(item.state) }}
            </el-tag>
          </div>
          <div class="room-item-meta muted">
            <span>{{ fmtTime(item.started_at) }}</span>
            <span>房号 {{ item.room_id }}</span>
          </div>
          <div class="room-item-counts muted">
            <span>互动 {{ fmtNumber(item.message_count) }}</span>
            <span>千钻 {{ item.thousand_changes }}变</span>
            <span>34榜 {{ item.audience34_changes }}变</span>
            <span v-if="item.segment_count">切片 {{ item.segment_count }}</span>
          </div>
        </button>
      </div>
    </aside>

    <!-- 主内容区 -->
    <section class="rooms-main">
      <!-- 手机窄屏场次切换条 -->
      <div v-if="mobile" class="mobile-room-picker">
        <div class="toolbar">
          <el-input v-model="listQuery" placeholder="搜主播/房号" clearable size="small" style="flex: 1" />
          <el-checkbox v-model="liveOnly" size="small">仅在播</el-checkbox>
          <el-button v-if="targetFilter" size="small" @click="clearTargetFilter">全部</el-button>
        </div>
        <el-select
          :model-value="selectedTargetId && selectedRoomId ? `${selectedTargetId}::${selectedRoomId}` : ''"
          placeholder="选择直播场次"
          size="small"
          style="width: 100%"
          @update:model-value="mobileSelectRoom"
        >
          <el-option
            v-for="item in rooms"
            :key="`${item.target_id}:${item.room_id}`"
            :value="`${item.target_id}::${item.room_id}`"
            :label="roomOptionLabel(item)"
          />
        </el-select>
      </div>

      <el-empty v-if="!selectedTargetId || !selectedRoomId" description="请选择一场直播查看互动情况与榜单变化" />

      <template v-else>
        <el-alert v-if="summaryError" type="error" :title="summaryError" :closable="false" show-icon />
        <el-alert
          v-if="summary?.room.has_partial_line_skipped"
          type="info"
          title="检测到末尾有正在写入中的不完整记录，已自动忽略并在下次刷新自动补全"
          :closable="false"
          show-icon
        />
        <el-alert
          v-if="summary?.room.last_error"
          type="warning"
          :title="`伴随采集提示：${reasonLabel(summary.room.last_error)}`"
          :closable="false"
          show-icon
        />

        <!-- 场次标题与控制栏 -->
        <div class="room-header-bar">
          <div class="room-header-info">
            <h2 class="room-title">{{ summary?.room.nickname || currentRoomMeta?.nickname || '直播场次' }}</h2>
            <el-tag :type="isCurrentLive ? 'success' : companionStateType(summary?.room.state ?? currentRoomMeta?.state)" size="small">
              {{ isCurrentLive ? '在播采集中' : companionStateLabel(summary?.room.state ?? currentRoomMeta?.state) }}
            </el-tag>
            <span class="muted">房号 {{ selectedRoomId }}</span>
            <span v-if="summary?.room.started_at" class="muted">开播 {{ fmtTime(summary.room.started_at) }}</span>
            <span v-if="summary?.room.duration_sec !== null && summary?.room.duration_sec !== undefined" class="muted">
              时长 {{ fmtDuration(summary.room.duration_sec) }}
            </span>
          </div>
          <div class="room-header-actions">
            <template v-if="isCurrentLive">
              <el-button
                size="small"
                :type="autoRefresh ? 'success' : 'info'"
                plain
                @click="autoRefresh = !autoRefresh"
              >
                {{ autoRefresh ? '暂停刷新（5s）' : '恢复自动刷新' }}
              </el-button>
            </template>
            <el-button size="small" :loading="refreshing" @click="refreshSelectedRoom(false)">立即刷新</el-button>
            <el-button
              v-if="isLocal && summary?.room.directory_ready"
              size="small"
              :loading="openingFolder"
              @click="openRoomFolder"
            >
              打开目录
            </el-button>
          </div>
        </div>

        <!-- 5 项核心指标卡片 -->
        <div v-if="summary" class="cards room-metric-cards">
          <el-card shadow="never">
            <div class="metric-label">聊天互动（含表情）</div>
            <div class="metric">{{ fmtNumber(summary.metrics.total_chat_count) }}</div>
            <div class="muted">文字 {{ fmtNumber(summary.metrics.chat_count) }} · 表情 {{ fmtNumber(summary.metrics.emoji_chat_count) }}</div>
          </el-card>
          <el-card shadow="never">
            <div class="metric-label">送礼估算钻数（非平台结算）</div>
            <div class="metric metric-gold">{{ fmtNumber(summary.metrics.estimated_total_diamonds) }}</div>
            <div class="muted">
              {{ fmtNumber(summary.metrics.gift_sender_count) }} 位标准送礼人 · 标 {{ fmtNumber(summary.metrics.standard_gift_diamonds) }} / 轻 {{ fmtNumber(summary.metrics.light_gift_diamonds) }} 钻
            </div>
          </el-card>
          <el-card shadow="never">
            <div class="metric-label">进场人次 / 独立观众</div>
            <div class="metric">{{ fmtNumber(summary.metrics.member_events) }}</div>
            <div class="muted">独立进场 {{ fmtNumber(summary.metrics.unique_member_users) }} 人 · 关注/粉丝团 {{ fmtNumber(summary.metrics.social_count + summary.metrics.fansclub_count) }}</div>
          </el-card>
          <el-card shadow="never">
            <div class="metric-label">千钻榜 / 34 榜人数</div>
            <div class="metric">{{ summary.metrics.thousand_count }} / {{ summary.metrics.audience34_count }}</div>
            <div class="muted">千钻在线 {{ summary.metrics.thousand_online_count }} · 变更 {{ summary.room.thousand_changes }} / {{ summary.room.audience34_changes }} 次</div>
          </el-card>
          <el-card shadow="never">
            <div class="metric-label">本场切片与采集缺口</div>
            <div class="metric">{{ summary.segments.length }} 片 / {{ summary.metrics.gap_count }} 缺口</div>
            <div class="muted">
              总记录 {{ fmtNumber(summary.metrics.total_messages) }} 条<span v-if="summary.metrics.gap_total_sec > 0"> · 缺口共 {{ Math.round(summary.metrics.gap_total_sec) }} 秒</span>
            </div>
          </el-card>
        </div>

        <!-- 互动趋势图 -->
        <el-card v-if="summary" shadow="never" class="room-section-card">
          <div class="section-head trend-head">
            <div class="trend-title-row">
              <h4>互动趋势时间轴</h4>
              <span class="muted">点击任意时段可直接定位下方明细 · 支持滚轮/滑块缩放</span>
            </div>
            <div class="trend-controls">
              <el-checkbox-group v-model="seriesSelection" size="small">
                <el-checkbox-button value="chat">聊天/表情</el-checkbox-button>
                <el-checkbox-button value="diamonds">估算钻数</el-checkbox-button>
                <el-checkbox-button value="giftCount">礼物次数</el-checkbox-button>
                <el-checkbox-button value="member">进场人次</el-checkbox-button>
              </el-checkbox-group>
              <el-radio-group v-model="bucketSec" size="small">
                <el-radio-button :value="60">1 分钟</el-radio-button>
                <el-radio-button :value="300">5 分钟</el-radio-button>
              </el-radio-group>
            </div>
          </div>
          <RoomTrendChart
            :buckets="summary.buckets"
            :bucket-sec="summary.bucket_sec"
            :segments="summary.segments"
            :gaps="summary.gaps"
            :series-selection="seriesSelection"
            :selected-from-time="timeWindow?.fromTime ?? null"
            @select-bucket="handleSelectBucket"
          />
        </el-card>

        <!-- 互动内容明细 -->
        <el-card shadow="never" class="room-section-card">
          <div class="section-head">
            <h4>互动内容明细（共 {{ fmtNumber(messagesTotal) }} 条）</h4>
            <div class="msg-right-controls">
              <el-switch v-model="collapseGifts" active-text="合并礼物连击" size="small" />
              <el-radio-group v-model="msgOrder" size="small">
                <el-radio-button value="desc">最新在前</el-radio-button>
                <el-radio-button value="asc">按时间正序</el-radio-button>
              </el-radio-group>
            </div>
          </div>

          <div class="toolbar msg-filter-bar">
            <div class="type-chips">
              <el-check-tag
                v-for="t in ALL_MESSAGE_TYPES"
                :key="t"
                :checked="selectedUser ? true : selectedTypes.includes(t)"
                :disabled="Boolean(selectedUser)"
                @change="toggleEventType(t)"
              >
                {{ eventTypeLabel(t) }}
                <span v-if="summary">({{ fmtNumber(summary.type_counts[t]) }})</span>
              </el-check-tag>
            </div>
            <el-input
              v-model="msgKeyword"
              placeholder="搜索弹幕内容 / 礼物 / 昵称"
              clearable
              size="small"
              style="width: 210px"
              @keyup.enter="msgPage = 1; loadMessages()"
              @clear="msgPage = 1; loadMessages()"
            />
            <el-button size="small" @click="msgPage = 1; loadMessages()">搜索</el-button>
          </div>

          <div v-if="timeWindow || selectedUser" class="active-filter-tags">
            <el-tag v-if="timeWindow" type="warning" closable size="small" @close="clearTimeWindow">
              时间定位：{{ timeWindow.label }}
            </el-tag>
            <el-tag v-if="selectedUser" type="primary" closable size="small" @close="clearUserFilter">
              仅看观众：{{ selectedUser.label }}（含进场/聊天/送礼全记录）
            </el-tag>
          </div>

          <!-- 桌面表格 -->
          <el-table v-if="!mobile" :data="messages" v-loading="messagesLoading" size="small" stripe empty-text="当前筛选条件下暂无互动记录">
            <el-table-column label="时间" width="90">
              <template #default="{ row }">{{ fmtClock(row.received_at) }}</template>
            </el-table-column>
            <el-table-column label="类型" width="88">
              <template #default="{ row }">
                <el-tag :type="eventTypeTag(row.event_type)" size="small">{{ eventTypeLabel(row.event_type) }}</el-tag>
              </template>
            </el-table-column>
            <el-table-column label="观众" min-width="130">
              <template #default="{ row }">
                <button
                  v-if="row.user_key"
                  type="button"
                  class="user-filter-link"
                  @click="handleSelectUser({ userKey: row.user_key, label: fmtUserDisplay(row.sender) })"
                >
                  {{ fmtUserDisplay(row.sender) }}
                </button>
                <span v-else class="muted">{{ row.event_type === 'light_gift' ? '平台未提供' : fmtUserDisplay(row.sender) }}</span>
              </template>
            </el-table-column>
            <el-table-column label="互动内容" min-width="260">
              <template #default="{ row }">
                <span :class="{ 'gift-text': Boolean(row.gift_summary) }">{{ formatMessageContent(row) }}</span>
              </template>
            </el-table-column>
            <el-table-column label="对应切片（估算）" width="150">
              <template #default="{ row }">
                <span v-if="row.segment_ref" class="seg-chip">{{ fmtSegmentOffset(row.segment_ref) }}</span>
                <span v-else class="muted">—</span>
              </template>
            </el-table-column>
          </el-table>

          <!-- 手机窄屏卡片流 -->
          <div v-else class="mobile-msg-list">
            <div v-if="!messages.length && !messagesLoading" class="muted" style="padding: 12px 0">当前筛选条件下暂无互动记录</div>
            <div v-for="row in messages" :key="row.seq" class="mobile-msg-item">
              <div class="mobile-msg-top">
                <el-tag :type="eventTypeTag(row.event_type)" size="small">{{ eventTypeLabel(row.event_type) }}</el-tag>
                <button
                  v-if="row.user_key"
                  type="button"
                  class="user-filter-link"
                  @click="handleSelectUser({ userKey: row.user_key, label: fmtUserDisplay(row.sender) })"
                >
                  {{ fmtUserDisplay(row.sender) }}
                </button>
                <span v-else class="muted">{{ row.event_type === 'light_gift' ? '平台未提供' : fmtUserDisplay(row.sender) }}</span>
                <span class="muted">{{ fmtClock(row.received_at) }}</span>
              </div>
              <div class="mobile-msg-body">
                <span :class="{ 'gift-text': Boolean(row.gift_summary) }">{{ formatMessageContent(row) }}</span>
              </div>
              <div v-if="row.segment_ref" class="muted">{{ fmtSegmentOffset(row.segment_ref) }}</div>
            </div>
          </div>

          <el-pagination
            v-if="messagesTotal > msgPageSize"
            v-model:current-page="msgPage"
            v-model:page-size="msgPageSize"
            :total="messagesTotal"
            :page-sizes="[50, 100, 200]"
            layout="total, sizes, prev, pager, next"
            small
          />
          <p class="muted" style="margin: 8px 0 0">
            提示：默认隐藏“进场”消息以避免刷屏，点上方「进场」标签可随时展开；礼物钻数按互动流估算（轻量礼物平台不返回发送者），不等同平台精准结算；切片位置按消息接收时刻估算。
          </p>
        </el-card>

        <!-- 千钻排行与 34 榜单 -->
        <RoomRankPanel
          :source="rankSource"
          :data="rankData"
          :selected-seq="selectedRankSeq"
          :loading="rankLoading"
          @update:source="rankSource = $event"
          @select-seq="selectedRankSeq = $event"
          @select-user="handleSelectUser"
        />
      </template>
    </section>
  </div>
</template>
