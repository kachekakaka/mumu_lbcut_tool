<script setup lang="ts">
import { computed, nextTick, onBeforeUnmount, onMounted, reactive, ref, watch } from 'vue'
import { useRoute, useRouter } from 'vue-router'
import { ElMessage } from 'element-plus'
import { api } from '../api'
import {
  roomsApi,
  type CompanionEventType,
  type PkContributorUser,
  type RankSource,
  type RoomHighlight,
  type RoomListItem,
  type RoomMessageItem,
  type RoomPkResponse,
  type RoomRanksResponse,
  type RoomSummaryResponse,
  type RoomUserInfo,
  type RoomVisitorsResponse,
  type VisitorSortMode,
} from '../api/rooms'
import { onLocalConsole } from '../api/segmentUploads'
import { fmtClock, fmtDuration, fmtTime } from '../format'
import { companionChannelModeLabel, companionStateLabel, companionStateType, reasonLabel } from '../labels'
import { useMobile } from '../mobile'
import { errorText } from '../poller'
import type { ClickedBucketWindow, TrendSeriesKey } from '../rooms/chartOption'
import {
  ALL_MESSAGE_TYPES,
  DEFAULT_MESSAGE_TYPES,
  eventTypeLabel,
  fmtGiftSummary,
  fmtLevels,
  fmtNumber,
  fmtSegmentOffset,
  fmtShortMinute,
  fmtUserDisplay,
  privacyBadgeClass,
  rankPrivacyBadge,
  stableHistoryKey,
} from '../rooms/formatting'
import RoomPkBar from '../components/RoomPkBar.vue'
import RoomRankPanel, { type RankPanelTab } from '../components/RoomRankPanel.vue'
import RoomTrendChart from '../components/RoomTrendChart.vue'
import VisitorCardDialog, { type VisitorCardPkContext } from '../components/VisitorCardDialog.vue'
import VisitorSearchDrawer, { type TargetOption } from '../components/VisitorSearchDrawer.vue'

type FeedPreset = 'highlights' | 'chat' | 'gifts' | 'pk' | 'all' | 'custom'

const route = useRoute()
const router = useRouter()
const mobile = useMobile()
const isLocal = computed(() => onLocalConsole())

// 场次切换抽屉状态
const drawerOpen = ref(false)
// 跨场搜观众抽屉状态（T95）
const visitorDrawerOpen = ref(false)
const visitorDrawerUser = ref<{ userKey: string; label: string } | null>(null)
const targetOptions = ref<TargetOption[]>([])
let targetsLoaded = false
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

// 单场概览与趋势图
const summary = ref<RoomSummaryResponse | null>(null)
const summaryError = ref('')
const bucketSec = ref<60 | 300>(60)
const seriesSelection = ref<TrendSeriesKey[]>(['chat', 'diamonds'])

// 互动公屏筛选与分页（T123 默认正序时间、最新在下）
const MEMBER_COLLAPSED_KEY = 'rooms.memberBoxCollapsed'
function readMemberCollapsed(): boolean {
  try {
    return typeof localStorage !== 'undefined' && localStorage.getItem(MEMBER_COLLAPSED_KEY) === '1'
  } catch {
    return false
  }
}

const selectedTypes = ref<CompanionEventType[]>([...DEFAULT_MESSAGE_TYPES])
const prevWholeRoomTypes = ref<CompanionEventType[]>([...DEFAULT_MESSAGE_TYPES])
const showCustomTypes = ref(false)
const collapseGifts = ref(true)
const msgKeyword = ref('')
const msgOrder = ref<'asc' | 'desc'>('asc')
const msgPage = ref(1)
const msgPageSize = ref(100)
const messages = ref<RoomMessageItem[]>([])
const messagesTotal = ref(0)
const messagesLoading = ref(false)
const userTypeCounts = ref<Record<CompanionEventType, number> | null>(null)
const timeWindow = ref<ClickedBucketWindow | null>(null)
const selectedUser = ref<{ userKey: string; label: string } | null>(null)
const feedScrollRef = ref<HTMLElement | null>(null)
const isFeedPinnedBottom = ref(true)

// T118 主公屏下方独立可折叠「实时进场」小窗
const memberBoxCollapsed = ref<boolean>(readMemberCollapsed())
const memberMessages = ref<RoomMessageItem[]>([])
const memberTotal = ref(0)
const memberScrollRef = ref<HTMLElement | null>(null)
let memberGen = 0

// T121 轻量游客信息卡片弹窗（T134 支持外房 PK 贡献者上下文）
const visitorCard = reactive<{
  open: boolean
  userKey: string | null
  label: string
  user: Partial<RoomUserInfo> | null
  pkContext: VisitorCardPkContext | null
}>({
  open: false,
  userKey: null,
  label: '',
  user: null,
  pkContext: null,
})

// 右侧榜单、送礼榜与 PK 战局状态
const rankTab = ref<RankPanelTab>('thousand')
const selectedRankSeq = ref<number | null>(null)
const rankData = ref<RoomRanksResponse | null>(null)
const rankLoading = ref(false)
const pkData = ref<RoomPkResponse | null>(null)
const pkLoading = ref(false)
const selectedPkBattleId = ref<string | null>(null)
const selectedPkAnchorId = ref<string | null>(null)
const pkFetchingAnchorId = ref<string | null>(null)

// 手机窄屏底部双 Tab（公屏 / 榜单）
const mobileSectionTab = ref<'feed' | 'ranks'>('feed')

const roomPage = ref(1)
const roomPageSize = 100
const clipLabel = { normal: '正常片', aborted: '中断片', review: '待核对原片' }
let listGen = 0
const visitors = ref<RoomVisitorsResponse | null>(null)
const visitorPage = ref(1)
const visitorSort = ref<VisitorSortMode>('weight')
const visitorActiveOnly = ref(false)
const visitorError = ref('')
const visitorLoading = ref(false)
const pageVisible = ref(!document.hidden)
const visitorVisible = computed(() => rankTab.value === 'visitors' && pageVisible.value &&
  (!mobile.value || mobileSectionTab.value === 'ranks') && !!selectedTargetId.value && !!selectedRoomId.value)
let activeVisitor: AbortController | null = null
let refreshGen = 0
const refreshFailed = ref(false)
const retryDelay = ref(5000)

// 在播与收尾共用轮询，交单等待不在其中。
const autoRefresh = ref(true)
const refreshing = ref(false)
const openingFolder = ref(false)
let pollTimer: ReturnType<typeof setInterval> | null = null
let detailGen = 0
let msgGen = 0
let rankGen = 0
let pkGen = 0

// T152：在播自动轮询水位指纹，按需只刷新确实发生变化的子面板
interface RoomWatermarks {
  roomKey: string
  stateSig: string
  mainFeedSig: string
  memberSig: string
  thousandSig: string
  audience34Sig: string
  audience30Sig: string
  visitorsSig: string
  pkSig: string
}
let lastWatermarks: RoomWatermarks | null = null

function buildRoomWatermarks(s: RoomSummaryResponse): RoomWatermarks {
  const r = s.room
  const m = s.metrics
  const tc = s.type_counts ?? ({} as Record<CompanionEventType, number>)
  const nonMemberParts = ALL_MESSAGE_TYPES.filter((t) => t !== 'member')
    .map((t) => `${t}:${tc[t] ?? 0}`)
    .join(',')
  const pkActive = s.pk_summary?.active_battle
  const pkScores = pkActive?.anchors
    ?.map((a) => `${a.anchor_id}:${a.value ?? ''}:${a.battle_rank ?? ''}`)
    .join(',') ?? ''
  return {
    roomKey: `${r.target_id}::${r.room_id}`,
    stateSig: `${r.is_live ? 1 : 0}|${r.finalizing ? 1 : 0}|${r.state}|${r.pending_segments ?? 0}|${s.segments?.length ?? 0}`,
    mainFeedSig: `${nonMemberParts}|${m.estimated_total_diamonds}|${m.standard_gift_groups}|${m.light_gift_count}`,
    memberSig: `${m.member_events}|${m.unique_member_users}`,
    thousandSig: `${r.thousand_changes}|${m.thousand_count}|${m.thousand_supplement_count}|${m.thousand_online_count}`,
    audience34Sig: `${r.audience34_changes}|${m.audience34_count}`,
    audience30Sig: `${r.audience30_changes}|${r.audience30_updated_at ?? ''}|${m.audience30_count}`,
    visitorsSig: `${m.total_messages}|${m.like_visitor_count}|${r.thousand_changes}|${r.audience34_changes}|${r.audience30_changes}|${r.data_updated_at ?? ''}`,
    pkSig: `${s.pk_summary?.battle_count ?? 0}|${pkActive?.battle_id ?? ''}|${pkActive?.phase ?? ''}|${pkActive?.state ?? ''}|${pkActive?.last_received_at ?? ''}|${pkScores}`,
  }
}

const currentRoomMeta = computed(() =>
  rooms.value.find((r) => r.target_id === selectedTargetId.value && r.room_id === selectedRoomId.value) ?? null,
)
const isCurrentLive = computed(() => Boolean(summary.value?.room.is_live ?? currentRoomMeta.value?.is_live))
const isFinalizing = computed(() => Boolean(summary.value?.room.finalizing ?? currentRoomMeta.value?.finalizing))
const needsPolling = computed(() => isCurrentLive.value || isFinalizing.value || refreshFailed.value)
const highlights = computed(() => summary.value?.highlights ?? [])
const topGifters = computed(() => summary.value?.top_gifters ?? [])
const activePkBattle = computed(() => summary.value?.pk_summary?.active_battle ?? null)
const pkBattleCount = computed(() => summary.value?.pk_summary?.battle_count ?? pkData.value?.battle_count ?? 0)
const activeTypeCounts = computed<Record<CompanionEventType, number> | null>(() => {
  if (selectedUser.value && userTypeCounts.value) return userTypeCounts.value
  return summary.value?.type_counts ?? null
})

function onFeedScroll() {
  const el = feedScrollRef.value
  if (!el) return
  isFeedPinnedBottom.value = el.scrollHeight - el.scrollTop - el.clientHeight <= 48
}

async function scrollFeedToBottom() {
  await nextTick()
  const el = feedScrollRef.value
  if (el && msgOrder.value === 'asc') {
    el.scrollTop = el.scrollHeight
    isFeedPinnedBottom.value = true
  }
}

async function scrollMemberToBottom() {
  await nextTick()
  const el = memberScrollRef.value
  if (el) el.scrollTop = el.scrollHeight
}

function toggleMemberBox() {
  memberBoxCollapsed.value = !memberBoxCollapsed.value
  try {
    localStorage.setItem(MEMBER_COLLAPSED_KEY, memberBoxCollapsed.value ? '1' : '0')
  } catch {
    // 忽略受限存储环境错误
  }
  if (!memberBoxCollapsed.value) void loadMemberMessages(true)
}

const activePreset = computed<FeedPreset>(() => {
  const cur = [...selectedTypes.value].sort().join(',')
  if (cur === [...DEFAULT_MESSAGE_TYPES].sort().join(',')) return 'highlights'
  if (cur === ['chat', 'emoji_chat'].sort().join(',')) return 'chat'
  if (cur === ['gift', 'light_gift'].sort().join(',')) return 'gifts'
  if (cur === 'pk') return 'pk'
  if (cur === [...ALL_MESSAGE_TYPES].sort().join(',')) return 'all'
  return 'custom'
})

function resetPageAndLoadMessages() {
  if (msgPage.value !== 1) msgPage.value = 1
  else void loadMessages(true)
}

function applyPreset(preset: Exclude<FeedPreset, 'custom'>) {
  if (preset === 'highlights') selectedTypes.value = [...DEFAULT_MESSAGE_TYPES]
  else if (preset === 'chat') selectedTypes.value = ['chat', 'emoji_chat']
  else if (preset === 'gifts') selectedTypes.value = ['gift', 'light_gift']
  else if (preset === 'pk') selectedTypes.value = ['pk']
  else selectedTypes.value = [...ALL_MESSAGE_TYPES]
  resetPageAndLoadMessages()
}

function switchPage(page: number) {
  roomPage.value = page
  void loadRoomList()
}

async function loadRoomList(selectDefault = false): Promise<boolean> {
  const gen = ++listGen
  listLoading.value = true
  try {
    const res = await roomsApi.list({
      target_id: targetFilter.value,
      q: listQuery.value.trim() || undefined,
      live_only: liveOnly.value ? true : undefined,
      limit: roomPageSize,
      offset: (roomPage.value - 1) * roomPageSize,
    })
    if (gen !== listGen) return true
    const last = Math.max(1, Math.ceil(res.total / roomPageSize))
    if (roomPage.value > last) {
      roomPage.value = last
      return loadRoomList(selectDefault)
    }
    rooms.value = res.items
    roomsTotal.value = res.total
    listError.value = ''

    const paramTid = typeof route.params.targetId === 'string' ? route.params.targetId : null
    const paramRid = typeof route.params.roomId === 'string' ? route.params.roomId : null
    if (selectDefault && paramTid && paramRid) {
      if (selectedTargetId.value !== paramTid || selectedRoomId.value !== paramRid) {
        selectRoom(paramTid, paramRid, false)
      }
    } else if (selectDefault && !selectedRoomId.value && res.items.length > 0) {
      selectRoom(res.items[0].target_id, res.items[0].room_id, false)
    }
    return true
  } catch (err) {
    if (gen === listGen) listError.value = errorText(err)
    return gen !== listGen
  } finally {
    if (gen === listGen) listLoading.value = false
  }
}

function selectRoom(
  targetId: string,
  roomId: string,
  pushRoute = true,
  initialSelectedUser: { userKey: string; label: string } | null = null,
  initialPkFocus: { battleId: string; peerAnchorId?: string | null } | null = null,
) {
  const changed = selectedTargetId.value !== targetId || selectedRoomId.value !== roomId
  selectedTargetId.value = targetId
  selectedRoomId.value = roomId
  drawerOpen.value = false
  if (changed) {
    resetVisitors()
    visitorSort.value = 'weight'
    visitorActiveOnly.value = false
    refreshFailed.value = false
    retryDelay.value = 5000
    lastWatermarks = null
    summary.value = null
    summaryError.value = ''
    messages.value = []
    messagesTotal.value = 0
    userTypeCounts.value = null
    memberMessages.value = []
    memberTotal.value = 0
    visitorCard.open = false
    visitorCard.pkContext = null
    isFeedPinnedBottom.value = true
    rankData.value = null
    selectedRankSeq.value = null
    pkData.value = null
    selectedPkBattleId.value = null
    selectedPkAnchorId.value = null
    pkFetchingAnchorId.value = null
    timeWindow.value = null
    selectedUser.value = initialSelectedUser
    msgPage.value = 1
    msgOrder.value = 'asc'
    prevWholeRoomTypes.value = [...DEFAULT_MESSAGE_TYPES]
    selectedTypes.value = initialSelectedUser ? [...ALL_MESSAGE_TYPES] : [...DEFAULT_MESSAGE_TYPES]
  } else if (initialSelectedUser) {
    if (!selectedUser.value) prevWholeRoomTypes.value = [...selectedTypes.value]
    selectedUser.value = initialSelectedUser
    selectedTypes.value = [...ALL_MESSAGE_TYPES]
    msgPage.value = 1
  }
  if (initialPkFocus) {
    selectedPkBattleId.value = initialPkFocus.battleId
    selectedPkAnchorId.value = initialPkFocus.peerAnchorId ?? null
    rankTab.value = 'pk'
    if (mobile.value) mobileSectionTab.value = 'ranks'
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
    return true
  } catch (err) {
    if (gen !== detailGen) return
    summaryError.value = errorText(err)
    return false
  }
}

async function loadMessages(forceScrollBottom = false) {
  if (!selectedTargetId.value || !selectedRoomId.value) return
  const tid = selectedTargetId.value
  const rid = selectedRoomId.value
  const gen = ++msgGen
  messagesLoading.value = true
  try {
    if (selectedTypes.value.length === 0) {
      messages.value = []
      messagesTotal.value = 0
      return
    }
    const isAllSelected = selectedTypes.value.length === ALL_MESSAGE_TYPES.length
    const typesParam = selectedUser.value && isAllSelected ? undefined : selectedTypes.value.join(',')
    // 「最新在下」模式且未锁定历史时间窗时，向后端按 desc 取最新页再反转为正序，
    // 确保超过单页上限（100 条）的直播间第 1 页永远展示最新弹幕并支持在播实时滚底。
    const reverseNewestBottom = msgOrder.value === 'asc' && !timeWindow.value
    const apiOrder: 'asc' | 'desc' = reverseNewestBottom ? 'desc' : msgOrder.value
    const res = await roomsApi.messages(tid, rid, {
      types: typesParam,
      collapse_gifts: collapseGifts.value,
      q: msgKeyword.value.trim() || undefined,
      user_key: selectedUser.value?.userKey,
      from_time: timeWindow.value?.fromTime,
      to_time: timeWindow.value?.toTime,
      order: apiOrder,
      limit: msgPageSize.value,
      offset: (msgPage.value - 1) * msgPageSize.value,
    })
    if (gen !== msgGen || tid !== selectedTargetId.value || rid !== selectedRoomId.value) return
    messages.value = reverseNewestBottom ? [...res.items].reverse() : res.items
    messagesTotal.value = res.total
    userTypeCounts.value = selectedUser.value ? (res.user_type_counts ?? null) : null
    if (msgOrder.value === 'asc' && (forceScrollBottom || isFeedPinnedBottom.value)) {
      void scrollFeedToBottom()
    }
  } catch (err) {
    if (gen === msgGen) {
      ElMessage.error(`加载互动公屏失败：${errorText(err)}`)
      return false
    }
  } finally {
    if (gen === msgGen) messagesLoading.value = false
  }
}

async function loadMemberMessages(forceScrollBottom = false) {
  if (memberBoxCollapsed.value || !selectedTargetId.value || !selectedRoomId.value) return
  const tid = selectedTargetId.value
  const rid = selectedRoomId.value
  const gen = ++memberGen
  try {
    const res = await roomsApi.messages(tid, rid, {
      types: 'member',
      order: 'desc',
      limit: 30,
      offset: 0,
    })
    if (gen !== memberGen || tid !== selectedTargetId.value || rid !== selectedRoomId.value) return
    memberMessages.value = [...res.items].reverse()
    memberTotal.value = res.total
    if (forceScrollBottom) void scrollMemberToBottom()
    else {
      const el = memberScrollRef.value
      if (!el || el.scrollHeight - el.scrollTop - el.clientHeight <= 36) void scrollMemberToBottom()
    }
  } catch {
    // 独立进场小窗拉取失败不打断主公屏展示
  }
}

function resetVisitors() {
  activeVisitor?.abort()
  activeVisitor = null
  visitorPage.value = 1
  visitors.value = null
  visitorError.value = ''
  visitorLoading.value = false
}

async function loadVisitors(page = visitorPage.value, force = false) {
  if (!visitorVisible.value || !selectedTargetId.value || !selectedRoomId.value || (!force && activeVisitor && page === visitorPage.value)) return
  activeVisitor?.abort()
  const controller = new AbortController()
  activeVisitor = controller
  visitorLoading.value = true
  visitorPage.value = page
  try {
    const data = await roomsApi.visitors(
      selectedTargetId.value,
      selectedRoomId.value,
      (page - 1) * 50,
      controller.signal,
      { sort: visitorSort.value, active_only: visitorActiveOnly.value },
    )
    if (activeVisitor !== controller || !visitorVisible.value) return
    visitors.value = data
    visitorError.value = ''
  } catch (err) {
    if (activeVisitor !== controller) return
    visitorError.value = errorText(err)
    return false
  } finally {
    if (activeVisitor === controller) {
      activeVisitor = null
      visitorLoading.value = false
    }
  }
}

function handleVisitorSortChange(sort: VisitorSortMode) {
  if (visitorSort.value === sort) return
  visitorSort.value = sort
  void loadVisitors(1, true)
}

function handleVisitorActiveOnlyChange(val: boolean) {
  if (visitorActiveOnly.value === val) return
  visitorActiveOnly.value = val
  void loadVisitors(1, true)
}

function visibilityChanged() {
  const visible = !document.hidden
  const wasHidden = !pageVisible.value
  pageVisible.value = visible
  if (visible && wasHidden && needsPolling.value && autoRefresh.value) {
    void refreshSelectedRoom(true)
  }
}

async function loadRanks() {
  if (
    !selectedTargetId.value
    || !selectedRoomId.value
    || rankTab.value === 'gifters'
    || rankTab.value === 'visitors'
    || rankTab.value === 'pk'
  ) return
  const tid = selectedTargetId.value
  const rid = selectedRoomId.value
  const src: RankSource = rankTab.value
  const seq = selectedRankSeq.value
  const gen = ++rankGen
  rankLoading.value = true
  try {
    const res = await roomsApi.ranks(tid, rid, src, seq ?? undefined)
    if (gen !== rankGen || tid !== selectedTargetId.value || rid !== selectedRoomId.value || src !== rankTab.value) return
    rankData.value = res
  } catch (err) {
    if (gen === rankGen) {
      ElMessage.error(`加载榜单失败：${errorText(err)}`)
      return false
    }
  } finally {
    if (gen === rankGen) rankLoading.value = false
  }
}

async function loadPk(battleId = selectedPkBattleId.value) {
  if (!selectedTargetId.value || !selectedRoomId.value) return
  const tid = selectedTargetId.value
  const rid = selectedRoomId.value
  const gen = ++pkGen
  pkLoading.value = true
  try {
    const res = await roomsApi.pk(tid, rid, battleId ?? undefined)
    if (gen !== pkGen || tid !== selectedTargetId.value || rid !== selectedRoomId.value) return
    pkData.value = res
    if (res.selected_battle && !selectedPkBattleId.value) {
      selectedPkBattleId.value = res.selected_battle.battle_id
    }
  } catch (err) {
    if (gen === pkGen) {
      ElMessage.error(`加载 PK 战局失败：${errorText(err)}`)
      return false
    }
  } finally {
    if (gen === pkGen) pkLoading.value = false
  }
}

function openPkBattle(battleId: string, anchorId?: string | null) {
  selectedPkBattleId.value = battleId
  selectedPkAnchorId.value = anchorId ?? null
  if (mobile.value) mobileSectionTab.value = 'ranks'
  if (rankTab.value !== 'pk') {
    rankTab.value = 'pk'
  } else {
    void loadPk(battleId)
  }
}

function handleSelectPkBattle(battleId: string) {
  selectedPkBattleId.value = battleId
  selectedPkAnchorId.value = null
  void loadPk(battleId)
}

async function handleFetchPkRanklist(payload: {
  battleId: string
  anchorId: string
  secAnchorId?: string | null
  channelId?: string | null
}) {
  if (!selectedTargetId.value || !selectedRoomId.value || pkFetchingAnchorId.value) return
  const tid = selectedTargetId.value
  const rid = selectedRoomId.value
  pkFetchingAnchorId.value = payload.anchorId
  try {
    const res = await roomsApi.fetchPkRanklist(tid, rid, {
      battle_id: payload.battleId,
      anchor_id: payload.anchorId,
      sec_anchor_id: payload.secAnchorId ?? undefined,
      channel_id: payload.channelId ?? undefined,
    })
    if (tid !== selectedTargetId.value || rid !== selectedRoomId.value) return
    if (res.pk) pkData.value = res.pk
    else void loadPk(payload.battleId)
    ElMessage.success(`已刷新完整榜（展示 ${res.user_count} 人${res.total_uv ? ` / 总助力 ${res.total_uv} 人` : ''}）`)
  } catch (err) {
    ElMessage.error(errorText(err))
  } finally {
    if (pkFetchingAnchorId.value === payload.anchorId) pkFetchingAnchorId.value = null
  }
}

async function refreshSelectedRoom(isAuto = false) {
  if (!selectedTargetId.value || !selectedRoomId.value) return
  if (isAuto && (!pageVisible.value || refreshing.value)) return
  const gen = ++refreshGen
  const wasActive = isCurrentLive.value || isFinalizing.value
  const currentKey = `${selectedTargetId.value}::${selectedRoomId.value}`
  refreshing.value = true
  const fetchRoomFull = async (withList: boolean, forceScroll: boolean) => {
    const tasks: Promise<unknown>[] = [loadSummary()]
    if (!memberBoxCollapsed.value) tasks.push(loadMemberMessages(forceScroll))
    tasks.push(loadMessages(forceScroll))
    if (withList) tasks.push(loadRoomList())
    if (rankTab.value === 'pk') tasks.push(loadPk())
    else if (visitorVisible.value) tasks.push(loadVisitors())
    else if (rankTab.value !== 'gifters' && (!isAuto || selectedRankSeq.value === null)) tasks.push(loadRanks())
    const ok = !(await Promise.all(tasks)).includes(false)
    if (ok && summary.value) lastWatermarks = buildRoomWatermarks(summary.value)
    return ok
  }
  const fetchRoomByWatermark = async () => {
    const prevWm = lastWatermarks
    const sumOk = await loadSummary()
    if (gen !== refreshGen) return true
    if (!sumOk || !summary.value) return false
    const nextWm = buildRoomWatermarks(summary.value)
    if (!prevWm || prevWm.roomKey !== nextWm.roomKey) {
      lastWatermarks = nextWm
      return true
    }
    const stateChanged = nextWm.stateSig !== prevWm.stateSig
    const tasks: Promise<unknown>[] = []
    const mainFeedChanged = stateChanged
      || nextWm.mainFeedSig !== prevWm.mainFeedSig
      || (selectedTypes.value.includes('member') && nextWm.memberSig !== prevWm.memberSig)
    if (mainFeedChanged) tasks.push(loadMessages(false))
    if (!memberBoxCollapsed.value && (stateChanged || nextWm.memberSig !== prevWm.memberSig)) {
      tasks.push(loadMemberMessages(false))
    }
    if (drawerOpen.value || stateChanged) tasks.push(loadRoomList())
    if (rankTab.value === 'pk') {
      if (stateChanged || pkData.value === null || nextWm.pkSig !== prevWm.pkSig) tasks.push(loadPk())
    } else if (visitorVisible.value) {
      if (stateChanged || visitors.value === null || nextWm.visitorsSig !== prevWm.visitorsSig) tasks.push(loadVisitors())
    } else if (rankTab.value !== 'gifters' && selectedRankSeq.value === null) {
      const rankChanged = stateChanged
        || rankData.value === null
        || (rankTab.value === 'thousand' && nextWm.thousandSig !== prevWm.thousandSig)
        || (rankTab.value === 'audience34' && nextWm.audience34Sig !== prevWm.audience34Sig)
        || (rankTab.value === 'audience30' && nextWm.audience30Sig !== prevWm.audience30Sig)
      if (rankChanged) tasks.push(loadRanks())
    }
    const ok = tasks.length === 0 ? true : !(await Promise.all(tasks)).includes(false)
    if (ok) lastWatermarks = nextWm
    return ok
  }
  try {
    const useWatermark = isAuto && !refreshFailed.value && lastWatermarks !== null && lastWatermarks.roomKey === currentKey
    let ok = useWatermark
      ? await fetchRoomByWatermark()
      : await fetchRoomFull(isAuto || wasActive || refreshFailed.value, !isAuto)
    if (gen !== refreshGen) return
    // 并发发出的明细可能比终态摘要更早到，确认收尾后再取一轮全量补齐尾片与榜单。
    if (wasActive && !isCurrentLive.value && !isFinalizing.value && (!isAuto || autoRefresh.value)) {
      ok = await fetchRoomFull(true, !isAuto)
    }
    if (gen !== refreshGen) return
    refreshFailed.value = !ok
    retryDelay.value = !ok || (isFinalizing.value && summary.value?.room.last_error)
      ? Math.min(60000, retryDelay.value * 2) : 5000
  } finally {
    if (gen === refreshGen) refreshing.value = false
  }
}

function toggleEventType(type: CompanionEventType) {
  const next = new Set(selectedTypes.value)
  if (next.has(type)) next.delete(type)
  else next.add(type)
  selectedTypes.value = ALL_MESSAGE_TYPES.filter((t) => next.has(t))
  resetPageAndLoadMessages()
}

function handleSelectBucket(win: ClickedBucketWindow) {
  timeWindow.value = win
  const orderChanged = msgOrder.value !== 'asc'
  msgOrder.value = 'asc'
  if (mobile.value) mobileSectionTab.value = 'feed'
  if (!orderChanged) resetPageAndLoadMessages()
  else if (msgPage.value !== 1) msgPage.value = 1
}

function jumpToHighlight(h: RoomHighlight) {
  handleSelectBucket({
    fromTime: h.bucket_start,
    toTime: h.bucket_start + h.bucket_sec,
    label: `${fmtShortMinute(h.bucket_start)} ~ ${fmtShortMinute(h.bucket_start + h.bucket_sec)}`,
  })
}

function clearTimeWindow() {
  timeWindow.value = null
  resetPageAndLoadMessages()
}

function openVisitorCard(payload: { userKey: string; label: string; user?: Partial<RoomUserInfo> | null }) {
  visitorCard.userKey = payload.userKey
  visitorCard.label = payload.label
  visitorCard.user = payload.user ?? null
  visitorCard.pkContext = null
  visitorCard.open = true
}

function openPkContributorCard(payload: {
  user: PkContributorUser
  anchorId: string
  anchorNickname: string | null
  isHost: boolean
  battleId: string
  modeLabel: string
}) {
  const key = payload.user.user_key || stableHistoryKey(payload.user)
  if (!key) return
  visitorCard.userKey = key
  visitorCard.label = payload.user.nickname || payload.user.display_name || (payload.user.uid ? `UID:${payload.user.uid}` : '未知观众')
  visitorCard.user = {
    uid: payload.user.uid,
    sec_uid: payload.user.sec_uid,
    nickname: payload.user.nickname,
    display_name: payload.user.display_name ?? payload.user.nickname,
    pay_grade_level: payload.user.pay_grade_level ?? null,
    fans_club_level: payload.isHost ? (payload.user.fans_club_level ?? null) : null,
  }
  visitorCard.pkContext = {
    anchorNickname: payload.anchorNickname,
    isHost: payload.isHost,
    modeLabel: payload.modeLabel,
    scoreValue: payload.user.value,
    rankPosition: payload.user.position,
  }
  visitorCard.open = true
}

function handleSelectUser(payload: { userKey: string; label: string }) {
  if (!selectedUser.value) prevWholeRoomTypes.value = [...selectedTypes.value]
  selectedUser.value = payload
  selectedTypes.value = [...ALL_MESSAGE_TYPES]
  if (mobile.value) mobileSectionTab.value = 'feed'
  resetPageAndLoadMessages()
}

function clearUserFilter() {
  selectedUser.value = null
  userTypeCounts.value = null
  selectedTypes.value = [...prevWholeRoomTypes.value]
  resetPageAndLoadMessages()
}

async function ensureTargetOptions() {
  if (targetsLoaded) return
  targetsLoaded = true
  try {
    const res = await api.targets({ limit: 200 })
    targetOptions.value = res.items.map((t) => ({ id: t.id, nickname: t.nickname, raw: t.raw }))
  } catch {
    targetsLoaded = false
  }
}

function openCrossSessionSearch() {
  visitorDrawerUser.value = null
  visitorDrawerOpen.value = true
  void ensureTargetOptions()
}

function openVisitorHistory(payload: { userKey: string; label: string }) {
  visitorDrawerUser.value = payload
  visitorDrawerOpen.value = true
  void ensureTargetOptions()
}

function handleJumpFromVisitor(payload: { targetId: string; roomId: string; userKey: string; label: string }) {
  visitorDrawerOpen.value = false
  if (mobile.value) mobileSectionTab.value = 'feed'
  selectRoom(payload.targetId, payload.roomId, true, { userKey: payload.userKey, label: payload.label })
}

function handleJumpFromVisitorPk(payload: {
  targetId: string
  roomId: string
  battleId: string
  peerAnchorId: string | null
}) {
  visitorDrawerOpen.value = false
  selectRoom(payload.targetId, payload.roomId, true, null, {
    battleId: payload.battleId,
    peerAnchorId: payload.peerAnchorId,
  })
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

function formatMessageContent(row: RoomMessageItem): string {
  if (row.event_type === 'thousand_milestone') return `成为本场千钻贡献用户 · No.${row.detail.milestone_no}`
  if (row.gift_summary) {
    return fmtGiftSummary(row.content || String(row.detail?.gift_name || '礼物'), row.gift_summary)
  }
  return row.content || '—'
}

function feedRowClass(row: RoomMessageItem): string {
  if (row.event_type === 'gift') return 'feed-row-gift'
  if (row.event_type === 'light_gift') return 'feed-row-light-gift'
  if (row.event_type === 'fansclub') return 'feed-row-fansclub'
  if (row.event_type === 'social') return 'feed-row-social'
  if (row.event_type === 'pk') return 'feed-row-pk'
  if (row.event_type === 'member') return 'feed-row-member'
  return 'feed-row-chat'
}

function restartLivePolling() {
  if (pollTimer !== null) {
    clearInterval(pollTimer)
    pollTimer = null
  }
  if (!needsPolling.value || !autoRefresh.value || !pageVisible.value) return
  pollTimer = setInterval(() => void refreshSelectedRoom(true), retryDelay.value)
}

watch([listQuery, liveOnly, targetFilter], () => {
  roomPage.value = 1
  void loadRoomList(true)
})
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
watch([collapseGifts, msgOrder, msgPage, msgPageSize], () => void loadMessages(true))
watch(rankTab, (next) => {
  rankGen++
  rankLoading.value = false
  rankData.value = null
  if (selectedRankSeq.value !== null) selectedRankSeq.value = null
  else if (next === 'thousand' || next === 'audience34' || next === 'audience30') void loadRanks()
  if (next === 'pk') void loadPk()
})
watch(visitorVisible, (visible) => {
  if (visible) void loadVisitors()
  else resetVisitors()
})
watch(selectedRankSeq, () => void loadRanks())
watch(drawerOpen, (open) => {
  if (open) void loadRoomList()
})
watch([needsPolling, autoRefresh, retryDelay, pageVisible], () => restartLivePolling(), { immediate: true })

onMounted(() => {
  document.addEventListener('visibilitychange', visibilityChanged)
  void loadRoomList(true)
})
onBeforeUnmount(() => {
  document.removeEventListener('visibilitychange', visibilityChanged)
  resetVisitors()
  refreshGen++
  listGen++
  detailGen++
  msgGen++
  memberGen++
  rankGen++
  pkGen++
  if (pollTimer !== null) {
    clearInterval(pollTimer)
    pollTimer = null
  }
})
</script>

<template>
  <div class="wb-shell">
    <!-- 顶部工作台切换栏 -->
    <header class="wb-topbar">
      <div class="wb-topbar-left">
        <button type="button" class="room-switcher-pill" @click="drawerOpen = true">
          <i class="status-dot" :class="isCurrentLive ? 'online pulse' : 'offline'" />
          <span class="switcher-name">
            {{ summary?.room.nickname || currentRoomMeta?.nickname || '选择直播场次' }}
          </span>
          <span v-if="selectedRoomId" class="switcher-sub">
            {{ fmtTime(summary?.room.started_at ?? currentRoomMeta?.started_at) }} · 房号 {{ selectedRoomId }}
          </span>
          <span class="switcher-caret">切换场次 ({{ roomsTotal }}) ▾</span>
        </button>

        <el-tag
          v-if="selectedRoomId"
          :type="
            (summary?.room.state ?? currentRoomMeta?.state) === 'collecting_guest'
              ? 'warning'
              : isCurrentLive
                ? 'success'
                : companionStateType(summary?.room.state ?? currentRoomMeta?.state)
          "
          size="small"
          effect="light"
        >
          {{
            (summary?.room.state ?? currentRoomMeta?.state) === 'collecting_guest'
              ? companionStateLabel('collecting_guest')
              : isCurrentLive
                ? '在播'
                : isFinalizing
                  ? '收尾中'
                  : companionStateLabel(summary?.room.state ?? currentRoomMeta?.state)
          }}
        </el-tag>
        <el-tag
          v-if="selectedRoomId && summary?.room.channel_mode === 'guest_only'"
          type="info"
          size="small"
          effect="plain"
        >
          {{ companionChannelModeLabel('guest_only') }}
        </el-tag>
        <span v-if="summary?.room.pending_segments" class="warn-text">
          剩余 {{ summary.room.pending_segments }} 片 · {{ summary.room.pending_reason }}
        </span>
        <span v-else-if="summary?.room.pending_reason" class="warn-text">{{ summary.room.pending_reason }}</span>
        <span v-if="summary?.room.duration_sec !== null && summary?.room.duration_sec !== undefined" class="muted">
          时长 {{ fmtDuration(summary.room.duration_sec) }}
        </span>
        <el-button v-if="targetFilter" size="small" link type="primary" @click="clearTargetFilter">
          查看全部主播
        </el-button>
      </div>

      <div class="wb-topbar-actions">
        <el-button size="small" type="primary" plain @click="openCrossSessionSearch">
          跨场搜观众
        </el-button>
        <el-button
          v-if="needsPolling"
          size="small"
          :type="autoRefresh ? 'success' : 'info'"
          plain
          @click="autoRefresh = !autoRefresh"
        >
          {{ autoRefresh ? `暂停刷新 (${retryDelay / 1000}s)` : '恢复自动刷新' }}
        </el-button>
        <el-button v-if="selectedRoomId" size="small" :loading="refreshing" @click="refreshSelectedRoom(false)">
          刷新
        </el-button>
        <el-button
          v-if="isLocal && summary?.room.directory_ready"
          size="small"
          :loading="openingFolder"
          @click="openRoomFolder"
        >
          打开目录
        </el-button>
      </div>
    </header>

    <el-alert v-if="listError" type="error" :title="listError" :closable="false" show-icon />
    <el-alert v-if="summary?.room.index_incomplete" type="warning" title="正在补齐互动索引，当前统计未完成" :closable="false" />
    <el-alert v-if="summaryError" type="error" :title="summaryError" :closable="false" show-icon />
    <el-alert
      v-if="summary?.room.has_partial_line_skipped"
      type="info"
      title="检测到末尾有正在写入中的不完整记录，已自动忽略并在下次刷新补全"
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

    <div v-if="!selectedTargetId || !selectedRoomId" class="wb-empty-state">
      <el-empty description="暂无已选场次；请点击上方「切换场次」选择直播，或先在主播页开启伴随采集" />
    </div>

    <template v-else>
      <!-- 一行式紧凑 KPI 指标条 -->
      <section v-if="summary" class="kpi-strip">
        <div class="kpi-cell accent-blue">
          <div class="kpi-label">聊天互动</div>
          <div class="kpi-value">{{ fmtNumber(summary.metrics.total_chat_count) }}</div>
          <div class="kpi-sub">文字 {{ fmtNumber(summary.metrics.chat_count) }} · 表情 {{ fmtNumber(summary.metrics.emoji_chat_count) }}</div>
        </div>
        <div class="kpi-cell accent-gold">
          <div class="kpi-label">估算钻数（非平台结算）</div>
          <div class="kpi-value gold">{{ fmtNumber(summary.metrics.estimated_total_diamonds) }}</div>
          <div class="kpi-sub">{{ fmtNumber(summary.metrics.gift_sender_count) }} 送礼人 · 标 {{ fmtNumber(summary.metrics.standard_gift_diamonds) }} / 轻 {{ fmtNumber(summary.metrics.light_gift_diamonds) }}</div>
        </div>
        <div class="kpi-cell accent-green">
          <div class="kpi-label">进场人次 / 独立观众</div>
          <div class="kpi-value">{{ fmtNumber(summary.metrics.member_events) }}</div>
          <div class="kpi-sub">独立 {{ fmtNumber(summary.metrics.unique_member_users) }} 人 · 关注/团 {{ fmtNumber(summary.metrics.social_count + summary.metrics.fansclub_count) }}</div>
        </div>
        <div class="kpi-cell accent-indigo">
          <div class="kpi-label">千钻 / 34 / 30 榜单</div>
          <div class="kpi-value">{{ summary.metrics.thousand_count }} <span class="kpi-slash">/</span> {{ summary.metrics.audience34_count }} <span class="kpi-slash">/</span> {{ summary.metrics.audience30_count ?? 0 }}</div>
          <div class="kpi-sub">千钻在线 {{ summary.metrics.thousand_online_count }}<span v-if="summary.metrics.thousand_supplement_count"> · 补录 {{ summary.metrics.thousand_supplement_count }}</span> · 变动 {{ summary.room.thousand_changes }}/{{ summary.room.audience34_changes }}/{{ summary.room.audience30_changes ?? 0 }}</div>
        </div>
        <div class="kpi-cell accent-slate">
          <div class="kpi-label">录像与采集缺口</div>
          <div class="kpi-value">
            {{ summary.segments.length }}片<template v-if="summary.origin_volumes?.length">/{{ summary.origin_volumes.length }}原流</template>
            <span class="kpi-slash">·</span> {{ summary.metrics.gap_count }}缺口
          </div>
          <div class="kpi-sub message-counts">
            <span>已采集 {{ fmtNumber(summary.metrics.total_messages) }} 条</span>
            <span title="按消息编号去重，礼物连击折叠前的条数">有效互动 {{ summary.metrics.effective_messages === null ? '暂不可用' : fmtNumber(summary.metrics.effective_messages) + ' 条' }}</span>
            <span v-if="summary.metrics.gap_total_sec > 0">缺 {{ Math.round(summary.metrics.gap_total_sec) }}s</span>
          </div>
        </div>
      </section>

      <details v-if="summary?.segments.length" class="room-clips">
        <summary>已保存切片（{{ summary.segments.length }}）</summary>
        <div class="room-clip-list">
          <div v-for="(clip, i) in summary.segments" :key="i" class="room-clip">
            <span>{{ clip.file_name }}</span>
            <span>{{ clipLabel[clip.segment_kind] }}</span>
            <span>{{ clip.position_unavailable_reason || fmtDuration(clip.duration_sec) }}
              <small v-if="clip.notes?.length"> · {{ clip.notes.join('，') }}</small>
            </span>
          </div>
        </div>
      </details>

      <!-- T134 顶部紧凑 PK 实时条（位于 KPI 条与趋势图之间，仅进行中 / 惩罚期挂载渲染，平时零占位零定时器） -->
      <RoomPkBar v-if="activePkBattle" :battle="activePkBattle" @open-pk="openPkBattle($event)" />

      <!-- 紧凑互动趋势图 + 高能时段直达 -->
      <section v-if="summary" class="wb-trend-box">
        <div class="wb-trend-head">
          <div class="wb-trend-left">
            <span class="wb-block-title">互动趋势</span>
            <div v-if="highlights.length" class="highlight-chips">
              <span class="muted">高能直达：</span>
              <button
                v-for="h in highlights"
                :key="h.bucket_start"
                type="button"
                class="highlight-chip"
                :class="{ active: timeWindow?.fromTime === h.bucket_start }"
                @click="jumpToHighlight(h)"
              >
                <span v-if="h.kind === 'gift'">🔥 {{ fmtShortMinute(h.bucket_start) }} · 约 {{ fmtNumber(h.gift_diamonds) }} 钻</span>
                <span v-else>💬 {{ fmtShortMinute(h.bucket_start) }} · {{ fmtNumber(h.chat_count) }} 弹幕</span>
              </button>
            </div>
          </div>

          <div class="wb-trend-controls">
            <el-checkbox-group v-model="seriesSelection" size="small">
              <el-checkbox-button value="chat">聊天</el-checkbox-button>
              <el-checkbox-button value="diamonds">钻数</el-checkbox-button>
              <el-checkbox-button value="giftCount">礼次</el-checkbox-button>
              <el-checkbox-button value="member">进场</el-checkbox-button>
            </el-checkbox-group>
            <el-radio-group v-model="bucketSec" size="small">
              <el-radio-button :value="60">1分</el-radio-button>
              <el-radio-button :value="300">5分</el-radio-button>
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
      </section>

      <!-- 手机窄屏 Tab 切换条 -->
      <div v-if="mobile" class="mobile-section-tabs">
        <button
          type="button"
          class="mobile-sec-btn"
          :class="{ active: mobileSectionTab === 'feed' }"
          @click="mobileSectionTab = 'feed'"
        >
          互动公屏 ({{ fmtNumber(messagesTotal) }})
        </button>
        <button
          type="button"
          class="mobile-sec-btn"
          :class="{ active: mobileSectionTab === 'ranks' }"
          @click="mobileSectionTab = 'ranks'"
        >
          榜单与送礼
        </button>
      </div>

      <!-- 主分栏工作台：左侧 60% 直播公屏流 + 右侧 40% 常驻榜单 -->
      <section class="wb-split-grid">
        <!-- 左侧：直播公屏式互动流 -->
        <div v-show="!mobile || mobileSectionTab === 'feed'" class="wb-pane wb-feed-pane">
          <div class="wb-pane-head">
            <div class="feed-head-left">
              <span class="wb-block-title">互动公屏</span>
              <span class="muted">{{ fmtNumber(messagesTotal) }} 条</span>
              <div class="seg-pills">
                <button
                  type="button"
                  class="seg-pill"
                  :class="{ active: activePreset === 'highlights' }"
                  @click="applyPreset('highlights')"
                >
                  精华
                </button>
                <button
                  type="button"
                  class="seg-pill"
                  :class="{ active: activePreset === 'chat' }"
                  @click="applyPreset('chat')"
                >
                  仅聊天
                </button>
                <button
                  type="button"
                  class="seg-pill"
                  :class="{ active: activePreset === 'gifts' }"
                  @click="applyPreset('gifts')"
                >
                  仅礼物
                </button>
                <button
                  type="button"
                  class="seg-pill"
                  :class="{ active: activePreset === 'pk' }"
                  @click="applyPreset('pk')"
                >
                  仅 PK
                </button>
                <button
                  type="button"
                  class="seg-pill"
                  :class="{ active: activePreset === 'all' }"
                  @click="applyPreset('all')"
                >
                  +进场
                </button>
              </div>
              <button type="button" class="text-toggle-btn" @click="showCustomTypes = !showCustomTypes">
                {{ showCustomTypes ? '收起细项' : '细选' }}
              </button>
            </div>

            <div class="feed-head-right">
              <el-switch v-model="collapseGifts" active-text="合并连击" size="small" />
              <button
                type="button"
                class="icon-step-btn"
                @click="msgOrder = msgOrder === 'asc' ? 'desc' : 'asc'"
              >
                {{ msgOrder === 'asc' ? '最新在下 ↑' : '最新在前 ↓' }}
              </button>
            </div>
          </div>

          <div class="wb-pane-subbar">
            <div v-if="showCustomTypes" class="type-chips">
              <el-check-tag
                v-for="t in ALL_MESSAGE_TYPES"
                :key="t"
                :checked="selectedTypes.includes(t)"
                @change="toggleEventType(t)"
              >
                {{ eventTypeLabel(t) }}<span v-if="activeTypeCounts">({{ fmtNumber(activeTypeCounts[t]) }})</span>
              </el-check-tag>
            </div>

            <div class="feed-search-row">
              <el-input
                v-model="msgKeyword"
                placeholder="搜弹幕关键词、礼物名或观众昵称…"
                clearable
                size="small"
                class="feed-search-input"
                @keyup.enter="resetPageAndLoadMessages()"
                @clear="resetPageAndLoadMessages()"
              />
              <el-button size="small" @click="resetPageAndLoadMessages()">搜索</el-button>
            </div>

            <div v-if="timeWindow || selectedUser" class="active-filter-tags">
              <el-tag v-if="timeWindow" type="warning" closable size="small" @close="clearTimeWindow">
                时间定位：{{ timeWindow.label }}
              </el-tag>
              <el-tag v-if="selectedUser" type="primary" closable size="small" @close="clearUserFilter">
                仅看观众：{{ selectedUser.label }}（{{ selectedTypes.length === ALL_MESSAGE_TYPES.length ? '全类型' : '已按类型筛选' }}）
              </el-tag>
              <el-button
                v-if="selectedUser && stableHistoryKey(null, selectedUser.userKey)"
                size="small"
                link
                type="primary"
                @click="openVisitorHistory({ userKey: stableHistoryKey(null, selectedUser.userKey)!, label: selectedUser.label })"
              >
                查 TA 历史场次
              </el-button>
            </div>
          </div>

          <!-- 公屏消息流主体（独立滚动） -->
          <div ref="feedScrollRef" class="wb-pane-scroll" v-loading="messagesLoading" @scroll="onFeedScroll">
            <div v-if="!messages.length && !messagesLoading" class="wb-empty muted">当前筛选条件下暂无互动记录</div>
            <div v-else class="danmu-feed">
              <div v-for="row in messages" :key="row.seq" class="danmu-row" :class="feedRowClass(row)">
                <span class="danmu-time">{{ fmtClock(row.received_at) }}</span>
                <span class="danmu-kind-dot" :class="`kind-${row.event_type}`">{{ eventTypeLabel(row.event_type) }}</span>
                <div class="danmu-content-wrap">
                  <template v-if="row.event_type === 'pk'">
                    <span class="danmu-body pk-milestone-text">{{ formatMessageContent(row) }}</span>
                    <button
                      v-if="typeof row.detail?.battle_id === 'string' && row.detail.battle_id"
                      type="button"
                      class="danmu-pk-btn"
                      @click="openPkBattle(String(row.detail.battle_id))"
                    >
                      看战局 →
                    </button>
                  </template>
                  <template v-else>
                    <button
                      v-if="row.user_key"
                      type="button"
                      class="user-filter-link danmu-user"
                      @click="openVisitorCard({ userKey: row.user_key, label: fmtUserDisplay(row.sender), user: row.sender })"
                    >
                      {{ fmtUserDisplay(row.sender) }}
                    </button>
                    <span v-else class="danmu-user muted">
                      {{ row.event_type === 'light_gift' ? '轻量礼物' : fmtUserDisplay(row.sender) }}
                    </span>
                    <span v-if="rankPrivacyBadge(row.sender)" :class="privacyBadgeClass(rankPrivacyBadge(row.sender))">
                      {{ rankPrivacyBadge(row.sender) }}
                    </span>
                    <button
                      v-if="stableHistoryKey(row.sender, row.user_key)"
                      type="button"
                      class="danmu-history-btn"
                      title="查看该观众历史出场记录"
                      @click.stop="openVisitorHistory({ userKey: stableHistoryKey(row.sender, row.user_key)!, label: fmtUserDisplay(row.sender) })"
                    >
                      历史
                    </button>
                    <small v-if="fmtLevels(row.sender)" class="muted">{{ fmtLevels(row.sender) }}</small>
                    <span v-if="row.recipient" class="danmu-user"> → {{ fmtUserDisplay(row.recipient) }} {{ fmtLevels(row.recipient) }}</span>
                    <span class="danmu-sep">{{ row.gift_summary ? '送出' : '：' }}</span>
                    <span class="danmu-body" :class="{ 'gift-highlight-text': Boolean(row.gift_summary) }">
                      {{ formatMessageContent(row) }}
                    </span>
                  </template>
                </div>
                <span
                  v-if="row.segment_ref"
                  class="danmu-seg-pill"
                  :class="{ origin: row.segment_ref.media_source === 'origin_stream' }"
                  title="按消息接收时刻估算对应录像位置"
                >
                  {{ fmtSegmentOffset(row.segment_ref) }}
                </span>
                <small v-else-if="row.position_unavailable_reason" class="muted">{{ row.position_unavailable_reason }}</small>
              </div>
            </div>
          </div>

          <!-- T118 主公屏下方独立可折叠「实时进场」小窗 -->
          <div class="member-mini-box">
            <div class="member-mini-head">
              <span class="member-mini-title">
                实时进场
                <span class="muted">({{ fmtNumber(summary?.metrics.member_events ?? memberTotal) }})</span>
              </span>
              <button type="button" class="member-mini-toggle" @click="toggleMemberBox">
                {{ memberBoxCollapsed ? '展开' : '收起' }}
              </button>
            </div>
            <div v-if="!memberBoxCollapsed" ref="memberScrollRef" class="member-mini-scroll">
              <div v-if="!memberMessages.length" class="muted" style="padding: 4px 2px">暂无进场动态</div>
              <div v-for="row in memberMessages" :key="'mem-' + row.seq" class="member-mini-row">
                <span class="danmu-time">{{ fmtClock(row.received_at) }}</span>
                <button
                  v-if="row.user_key"
                  type="button"
                  class="user-filter-link member-mini-user"
                  @click="openVisitorCard({ userKey: row.user_key, label: fmtUserDisplay(row.sender), user: row.sender })"
                >
                  {{ fmtUserDisplay(row.sender) }}
                </button>
                <span v-else class="member-mini-user">{{ fmtUserDisplay(row.sender) }}</span>
                <span v-if="rankPrivacyBadge(row.sender)" :class="privacyBadgeClass(rankPrivacyBadge(row.sender))">
                  {{ rankPrivacyBadge(row.sender) }}
                </span>
                <span class="member-mini-content">{{ row.content || '来了' }}</span>
              </div>
            </div>
          </div>

          <div class="wb-pane-foot">
            <el-pagination
              v-if="messagesTotal > msgPageSize"
              v-model:current-page="msgPage"
              v-model:page-size="msgPageSize"
              :total="messagesTotal"
              :page-sizes="[50, 100, 200]"
              layout="total, sizes, prev, pager, next"
              size="small"
            />
            <span class="muted feed-foot-hint">
              默认「精华」已藏进场 · 钻数为互动流估算 · 点击观众名可看游客信息卡
            </span>
          </div>
        </div>

        <!-- 右侧：常驻榜单、本场送礼榜与 PK 战局 -->
        <RoomRankPanel
          v-show="!mobile || mobileSectionTab === 'ranks'"
          v-model:tab="rankTab"
          :data="rankData"
          :top-gifters="topGifters"
          :selected-seq="selectedRankSeq"
          :selected-user-key="selectedUser?.userKey ?? null"
          :loading="rankTab === 'visitors' ? visitorLoading : rankLoading"
          :visitors="visitors"
          :visitor-page="visitorPage"
          :visitor-sort="visitorSort"
          :visitor-active-only="visitorActiveOnly"
          :visitor-error="visitorError"
          :effective-items="summary?.room.effective_items ?? null"
          :pk-data="pkData"
          :pk-loading="pkLoading"
          :pk-battle-count="pkBattleCount"
          :selected-pk-battle-id="selectedPkBattleId"
          :selected-pk-anchor-id="selectedPkAnchorId"
          :is-local="isLocal"
          :pk-fetching-anchor-id="pkFetchingAnchorId"
          @visitor-page="loadVisitors"
          @update:visitor-sort="handleVisitorSortChange"
          @update:visitor-active-only="handleVisitorActiveOnlyChange"
          @select-seq="selectedRankSeq = $event"
          @select-user="openVisitorCard"
          @lookup-history="openVisitorHistory"
          @select-pk-battle="handleSelectPkBattle"
          @select-pk-anchor="selectedPkAnchorId = $event"
          @fetch-pk-ranklist="handleFetchPkRanklist"
          @select-pk-contributor="openPkContributorCard"
        />
      </section>
    </template>

    <!-- 切换场次抽屉 -->
    <el-drawer
      v-model="drawerOpen"
      title="选择直播场次"
      direction="ltr"
      :size="mobile ? '90%' : '360px'"
    >
      <div class="drawer-room-body">
        <div class="drawer-room-filters">
          <el-input v-model="listQuery" placeholder="搜主播昵称或房号" clearable size="small" />
          <div class="rooms-sidebar-filters">
            <el-checkbox v-model="liveOnly" size="small">仅看正在播</el-checkbox>
            <el-button v-if="targetFilter" size="small" link type="primary" @click="clearTargetFilter">查看全部主播</el-button>
          </div>
        </div>
        <div v-if="listLoading && !rooms.length" class="wb-empty muted">加载场次中…</div>
        <div v-else-if="!rooms.length" class="wb-empty muted">暂无符合条件的伴随采集场次</div>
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
              <span class="room-item-name">
                <i class="status-dot" :class="item.is_live ? 'online' : 'offline'" />
                {{ item.nickname || item.web_rid || item.target_id }}
              </span>
              <el-tag :type="item.is_live ? 'success' : companionStateType(item.state)" size="small" effect="light">
                {{ item.is_live ? '在播' : item.finalizing ? '收尾中' : companionStateLabel(item.state) }}
              </el-tag>
            </div>
            <div class="room-item-meta muted">
              <span>{{ fmtTime(item.started_at) }}</span>
              <span>房号 {{ item.room_id }}</span>
            </div>
            <div class="room-item-counts muted">
              <span>已采集 {{ fmtNumber(item.message_count) }} 条</span>
              <span>千钻 {{ item.thousand_changes }}变</span>
              <span>34榜 {{ item.audience34_changes }}变</span>
              <span v-if="item.segment_count">{{ item.segment_count }} 片</span>
            </div>
          </button>
        </div>
        <el-pagination v-if="roomsTotal > roomPageSize" size="small" layout="prev, pager, next"
          :pager-count="5" :total="roomsTotal" :current-page="roomPage" :page-size="roomPageSize"
          @current-change="switchPage" />
      </div>
    </el-drawer>

    <!-- 跨场搜观众与历史出场抽屉（T95 / T134 含外房 PK 联动） -->
    <VisitorSearchDrawer
      v-model="visitorDrawerOpen"
      :targets="targetOptions"
      :initial-user="visitorDrawerUser"
      :mobile="mobile"
      @jump="handleJumpFromVisitor"
      @jump-pk="handleJumpFromVisitorPk"
    />

    <!-- T121 / T134 轻量游客信息卡片 -->
    <VisitorCardDialog
      v-model="visitorCard.open"
      :target-id="selectedTargetId"
      :room-id="selectedRoomId"
      :user-key="visitorCard.userKey"
      :fallback-label="visitorCard.label"
      :fallback-user="visitorCard.user"
      :pk-context="visitorCard.pkContext"
      @filter-room="handleSelectUser"
      @lookup-history="openVisitorHistory"
    />
  </div>
</template>

<style scoped>
.danmu-history-btn {
  margin-left: 4px;
  padding: 0 5px;
  font-size: 11px;
  line-height: 1.4;
  border: 1px solid var(--el-border-color);
  border-radius: 4px;
  background: var(--el-fill-color-light);
  color: var(--el-color-primary);
  cursor: pointer;
}
.danmu-history-btn:hover {
  border-color: var(--el-color-primary);
}
.pk-milestone-text {
  color: #9f1239;
  font-weight: 600;
}
.danmu-pk-btn {
  margin-left: 8px;
  padding: 1px 7px;
  font-size: 11px;
  line-height: 1.5;
  border: 1px solid #fda4af;
  border-radius: 4px;
  background: #fff;
  color: #be123c;
  cursor: pointer;
}
.danmu-pk-btn:hover {
  border-color: #e11d48;
  background: #fff1f2;
}
</style>
