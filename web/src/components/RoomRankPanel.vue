<script setup lang="ts">
import { computed, ref } from 'vue'
import type { CompanionItems } from '../api/companion'
import type {
  PkContributorUser,
  RankEntry,
  RankSource,
  RoomPkResponse,
  RoomRanksResponse,
  RoomVisitorsResponse,
  TopGifter,
  Visitor,
  VisitorSortMode,
} from '../api/rooms'
import { fmtClock, fmtTime } from '../format'
import {
  fmtLevels,
  fmtNumber,
  fmtRankDiff,
  fmtUserDisplay,
  privacyBadgeClass,
  rankDiffRowClass,
  rankDiffTagType,
  rankPrivacyBadge,
  stableHistoryKey,
} from '../rooms/formatting'
import RoomPkPanel from './RoomPkPanel.vue'

export type RankPanelTab = RankSource | 'gifters' | 'visitors' | 'pk'

const props = withDefaults(
  defineProps<{
    tab: RankPanelTab
    data: RoomRanksResponse | null
    topGifters: TopGifter[]
    selectedSeq: number | null
    selectedUserKey?: string | null
    loading: boolean
    visitors?: RoomVisitorsResponse | null
    visitorPage?: number
    visitorError?: string
    visitorSort?: VisitorSortMode
    visitorActiveOnly?: boolean
    effectiveItems?: CompanionItems | null
    pkData?: RoomPkResponse | null
    pkLoading?: boolean
    pkBattleCount?: number
    selectedPkBattleId?: string | null
    selectedPkAnchorId?: string | null
    isLocal?: boolean
    pkFetchingAnchorId?: string | null
  }>(),
  {
    visitorSort: 'weight',
    visitorActiveOnly: false,
    pkBattleCount: 0,
    isLocal: false,
    pkFetchingAnchorId: null,
  },
)

const emit = defineEmits<{
  'update:tab': [tab: RankPanelTab]
  'update:visitorSort': [sort: VisitorSortMode]
  'update:visitorActiveOnly': [activeOnly: boolean]
  'visitor-page': [page: number]
  'select-seq': [seq: number | null]
  'select-user': [payload: { userKey: string; label: string; user?: Visitor }]
  'lookup-history': [payload: { userKey: string; label: string }]
  'select-pk-battle': [battleId: string]
  'select-pk-anchor': [anchorId: string]
  'fetch-pk-ranklist': [payload: { battleId: string; anchorId: string; secAnchorId?: string | null; channelId?: string | null }]
  'select-pk-contributor': [payload: {
    user: PkContributorUser
    anchorId: string
    anchorNickname: string | null
    isHost: boolean
    battleId: string
    modeLabel: string
  }]
}>()

const onlineFilter = ref<'all' | 'online' | 'offline'>('all')

const timeline = computed(() => props.data?.timeline ?? [])
const currentSeq = computed(() => props.data?.snapshot?.change_seq ?? null)
const isViewingHistory = computed(() => props.selectedSeq !== null)
const supplements = computed(() => props.tab === 'thousand' && !isViewingHistory.value
  ? props.data?.supplements ?? [] : [])

const currentIdx = computed(() => {
  if (currentSeq.value === null) return -1
  return timeline.value.findIndex((t) => t.change_seq === currentSeq.value)
})

function stepVersion(delta: number) {
  const nextIdx = currentIdx.value + delta
  if (nextIdx < 0 || nextIdx >= timeline.value.length) return
  const targetSeq = timeline.value[nextIdx].change_seq
  emit('select-seq', targetSeq)
}

function handleSeqChange(val: number | string) {
  const seq = Number(val)
  if (!Number.isFinite(seq)) return
  emit('select-seq', seq)
}

const allEntries = computed(() => props.data?.snapshot?.entries ?? [])
const onlineCount = computed(() => allEntries.value.filter((e) => e.online === true).length)
const offlineCount = computed(() => allEntries.value.filter((e) => e.online === false).length)

const displayedEntries = computed(() => {
  if (props.tab !== 'thousand') return allEntries.value
  if (onlineFilter.value === 'online') return allEntries.value.filter((e) => e.online === true)
  if (onlineFilter.value === 'offline') return allEntries.value.filter((e) => e.online === false)
  return allEntries.value
})

const isCurrentRankDisabled = computed(() => {
  const items = props.effectiveItems
  if (!items) return false
  if (props.tab === 'thousand') return items.rank_thousand === false
  if (props.tab === 'audience34') return items.rank_34 === false
  if (props.tab === 'audience30') return items.rank_30 === false
  return false
})

const currentRankTitle = computed(() => {
  if (props.tab === 'thousand') return '千钻排行'
  if (props.tab === 'audience30') return '30 榜单'
  return '34 榜单'
})

function scoreText(row: RankEntry): string {
  return row.exactly_score || row.score || row.score_description || '—'
}

function medalClass(rank: string | number | null): string {
  const n = Number(rank)
  if (n === 1) return 'rank-badge-gold'
  if (n === 2) return 'rank-badge-silver'
  if (n === 3) return 'rank-badge-bronze'
  return 'rank-badge-plain'
}

function selectUser(row: Visitor) {
  if (row.user_key) emit('select-user', { userKey: row.user_key, label: fmtUserDisplay(row), user: row })
}

function lookupHistory(row: Partial<Visitor>) {
  const key = stableHistoryKey(row)
  if (key) emit('lookup-history', { userKey: key, label: fmtUserDisplay(row) })
}
</script>

<template>
  <div class="wb-pane wb-rank-pane">
    <div class="wb-pane-head">
      <div class="seg-pills">
        <button
          type="button"
          class="seg-pill"
          :class="{ active: tab === 'thousand' }"
          @click="$emit('update:tab', 'thousand')"
        >
          千钻排行
        </button>
        <button
          type="button"
          class="seg-pill"
          :class="{ active: tab === 'audience34' }"
          @click="$emit('update:tab', 'audience34')"
        >
          34 榜单
        </button>
        <button
          type="button"
          class="seg-pill"
          :class="{ active: tab === 'audience30' }"
          @click="$emit('update:tab', 'audience30')"
        >
          30 榜单
        </button>
        <button
          type="button"
          class="seg-pill"
          :class="{ active: tab === 'gifters' }"
          @click="$emit('update:tab', 'gifters')"
        >
          本场送礼榜<span v-if="topGifters.length" class="pill-count">{{ topGifters.length }}</span>
        </button>
        <button type="button" class="seg-pill" :class="{ active: tab === 'visitors' }" @click="$emit('update:tab', 'visitors')">
          房间游客
        </button>
        <button type="button" class="seg-pill" :class="{ active: tab === 'pk' }" @click="$emit('update:tab', 'pk')">
          PK 战局<span v-if="pkBattleCount" class="pill-count">{{ pkBattleCount }}</span>
        </button>
      </div>
    </div>

    <RoomPkPanel
      v-if="tab === 'pk'"
      :data="pkData ?? null"
      :loading="Boolean(pkLoading)"
      :selected-battle-id="selectedPkBattleId ?? null"
      :selected-anchor-id="selectedPkAnchorId ?? null"
      :is-local="isLocal"
      :fetching-anchor-id="pkFetchingAnchorId ?? null"
      :disabled="effectiveItems?.pk === false"
      @select-battle="$emit('select-pk-battle', $event)"
      @select-anchor="$emit('select-pk-anchor', $event)"
      @fetch-ranklist="$emit('fetch-pk-ranklist', $event)"
      @select-contributor="$emit('select-pk-contributor', $event)"
      @lookup-history="$emit('lookup-history', $event)"
    />

    <template v-else-if="tab === 'visitors'">
      <div class="wb-pane-subbar">
        <div class="visitor-meta-line muted">
          <span v-if="visitors?.available">
            <template v-if="visitorActiveOnly">
              活跃 {{ fmtNumber(visitors.active_total ?? visitors.total) }} 人
              <template v-if="visitors.room_total != null"> / 本场共 {{ fmtNumber(visitors.room_total) }} 人</template>
            </template>
            <template v-else>
              本场 {{ fmtNumber(visitors.room_total ?? visitors.total) }} 人
              <template v-if="visitors.active_total != null"> · 活跃 {{ fmtNumber(visitors.active_total) }}</template>
            </template>
            · {{ visitors.sealed ? '已封口' : '采集中' }}
          </span>
          <span v-else>{{ loading ? '正在读取游客…' : '本场暂无游客档案' }}</span>
        </div>
        <div class="visitor-controls">
          <label class="visitor-active-toggle">
            <input
              type="checkbox"
              :checked="visitorActiveOnly"
              @change="$emit('update:visitorActiveOnly', ($event.target as HTMLInputElement).checked)"
            />
            <span>仅看活跃</span>
          </label>
          <div class="mini-filter-pills">
            <button
              type="button"
              class="mini-pill"
              :class="{ active: visitorSort === 'weight' }"
              @click="$emit('update:visitorSort', 'weight')"
            >
              按互动权重
            </button>
            <button
              type="button"
              class="mini-pill"
              :class="{ active: visitorSort === 'recent' }"
              @click="$emit('update:visitorSort', 'recent')"
            >
              按最近活动
            </button>
          </div>
        </div>
      </div>
      <div class="wb-pane-scroll">
        <div v-if="visitorError" role="alert" class="wb-empty warn-text">{{ visitorError }}</div>
        <div v-else-if="visitors?.available && !visitors.items.length" class="wb-empty muted">
          {{ visitorActiveOnly ? '本场暂无符合条件的活跃游客' : '本场暂无游客记录' }}
        </div>
        <div v-else class="visitor-compact-list">
          <div
            v-for="(person, i) in visitors?.items"
            :key="person.user_key ?? i"
            class="visitor-compact-row"
            :class="{ selected: Boolean(person.user_key && selectedUserKey === person.user_key) }"
          >
            <div class="visitor-compact-main">
              <button v-if="person.user_key" type="button" class="user-filter-link rank-user-name" @click="selectUser(person)">
                {{ fmtUserDisplay(person) }}
              </button>
              <span v-else class="rank-user-name">{{ fmtUserDisplay(person) }}</span>
              <span v-if="rankPrivacyBadge(person)" :class="privacyBadgeClass(rankPrivacyBadge(person))">
                {{ rankPrivacyBadge(person) }}
              </span>
              <span v-if="fmtLevels(person)" class="muted visitor-levels">{{ fmtLevels(person) }}</span>
            </div>
            <div class="rank-user-actions">
              <span v-if="person.activity?.gift_diamonds" class="contrib-pill contrib-gift">
                {{ fmtNumber(person.activity.gift_diamonds) }} 钻
              </span>
              <span v-if="person.activity?.thousand_rank" class="contrib-pill contrib-thousand">
                千钻 #{{ person.activity.thousand_rank }}
              </span>
              <span v-else-if="person.activity?.thousand_milestone" class="contrib-pill contrib-thousand">
                千钻达标
              </span>
              <span v-else-if="person.activity?.audience34_rank" class="contrib-pill contrib-rank34">
                34榜 #{{ person.activity.audience34_rank }}
              </span>
              <span v-if="person.activity?.chat_count" class="contrib-pill contrib-chat">
                言 {{ person.activity.chat_count }}
              </span>
              <button
                v-if="stableHistoryKey(person)"
                type="button"
                class="history-chip-btn"
                title="查看该观众跨场历史出场记录"
                @click.stop="lookupHistory(person)"
              >
                查历史
              </button>
            </div>
          </div>
        </div>
      </div>
      <div v-if="visitors && visitors.total > visitors.limit" class="wb-pane-foot">
        <el-pagination size="small" layout="prev, pager, next" :pager-count="5" :current-page="visitorPage"
          :total="visitors.total" :page-size="visitors.limit" @current-change="$emit('visitor-page', $event)" />
      </div>
    </template>

    <template v-else-if="tab === 'gifters'">
      <div class="wb-pane-subbar muted">
        <span>按标准礼物连击折叠估算排序（不含无发送者轻量礼物）</span>
      </div>
      <div class="wb-pane-scroll">
        <div v-if="!topGifters.length" class="wb-empty muted">本场暂无可识别发送者的标准礼物记录</div>
        <div v-else class="rank-feed">
          <div
            v-for="g in topGifters"
            :key="g.rank"
            class="rank-feed-row"
            :class="{ selected: Boolean(g.user_key && selectedUserKey === g.user_key) }"
          >
            <span class="rank-badge" :class="medalClass(g.rank)">{{ g.rank }}</span>
            <div class="rank-user-col">
              <div class="rank-user-line">
                <button v-if="g.user_key" type="button" class="user-filter-link rank-user-name" @click="selectUser(g)">
                  {{ fmtUserDisplay(g) }}
                </button>
                <span v-else class="rank-user-name">{{ fmtUserDisplay(g) }}</span>
                <span v-if="rankPrivacyBadge(g)" :class="privacyBadgeClass(rankPrivacyBadge(g))">
                  {{ rankPrivacyBadge(g) }}
                </span>
              </div>
              <span class="muted rank-sub-meta">{{ fmtLevels(g) }} 主力：{{ g.top_gift_name }} · {{ g.gift_count }} 笔</span>
            </div>
            <div class="rank-score-col">
              <span class="gifter-diamonds">约 {{ fmtNumber(g.estimated_diamonds) }} 钻</span>
              <button
                v-if="stableHistoryKey(g)"
                type="button"
                class="history-chip-btn"
                title="查看该观众跨场历史出场记录"
                @click.stop="lookupHistory(g)"
              >
                查历史
              </button>
            </div>
          </div>
        </div>
      </div>
    </template>

    <!-- 千钻排行 / 34 榜单 / 30 榜单 -->
    <template v-else>
      <div class="wb-pane-subbar">
        <div v-if="timeline.length" class="rank-stepper-compact">
          <button
            type="button"
            class="icon-step-btn"
            :disabled="currentIdx <= 0 || loading"
            title="上一版快照"
            @click="stepVersion(-1)"
          >
            上一版
          </button>
          <el-select
            :model-value="isViewingHistory ? currentSeq ?? undefined : undefined" :placeholder="currentSeq ? '最新 #' + currentSeq : '最新'"
            size="small"
            class="rank-seq-compact"
            @update:model-value="handleSeqChange"
          >
            <el-option
              v-for="item in timeline"
              :key="item.change_seq"
              :value="item.change_seq"
              :label="`#${item.change_seq} ${fmtClock(item.observed_at)}（${item.entry_count}人${item.added_count ? ` +${item.added_count}新` : ''}${item.moved_count ? ` ${item.moved_count}变` : ''}${item.capture_phase === 'after_end' ? '·终版' : ''}）`"
            />
          </el-select>
          <button
            type="button"
            class="icon-step-btn"
            :disabled="currentIdx < 0 || currentIdx >= timeline.length - 1 || loading"
            title="下一版快照"
            @click="stepVersion(1)"
          >
            下一版
          </button>
          <button v-if="isViewingHistory" type="button" class="icon-step-btn primary" @click="$emit('select-seq', null)">
            回最新
          </button>
        </div>

        <div class="rank-meta-row">
          <div v-if="tab === 'thousand' && (allEntries.length || supplements.length)" class="mini-filter-pills">
            <button type="button" class="mini-pill" :class="{ active: onlineFilter === 'all' }" @click="onlineFilter = 'all'">
              全部 {{ allEntries.length + supplements.length }}
            </button>
            <button type="button" class="mini-pill" :class="{ active: onlineFilter === 'online' }" @click="onlineFilter = 'online'">
              <i class="status-dot online" />在线 {{ onlineCount }}
            </button>
            <button type="button" class="mini-pill" :class="{ active: onlineFilter === 'offline' }" @click="onlineFilter = 'offline'">
              <i class="status-dot offline" />离线 {{ offlineCount }}
            </button>
          </div>
          <span v-else-if="data?.snapshot" class="muted">
            已记录 {{ allEntries.length }} 条<span v-if="data.snapshot.platform_total"> / 平台 {{ data.snapshot.platform_total }}</span>
          </span>
          <span v-if="data?.latest_checked_at" class="muted">
            拉取 {{ fmtClock(data.latest_checked_at) }}
          </span>
        </div>

        <div v-if="data?.supplement_pending && !isViewingHistory" class="muted">达标补录正在追赶，暂只展示已核实记录</div>
        <div v-if="isViewingHistory" class="rank-history-banner">
          正在回看第 #{{ currentSeq }} 版历史快照（{{ fmtTime(data?.snapshot?.observed_at) }}，括号内昵称与等级来自本场资料）
        </div>
      </div>

      <div class="wb-pane-scroll">
        <div v-if="loading && !data" class="wb-empty muted">榜单加载中…</div>
        <div v-else-if="!displayedEntries.length && !(onlineFilter === 'all' && supplements.length)" class="wb-empty muted">
          {{ isCurrentRankDisabled ? `本场未开启${currentRankTitle}采集` : `暂无${currentRankTitle}数据` }}
        </div>
        <div v-else class="rank-feed">
          <div
            v-for="(row, idx) in displayedEntries"
            :key="`${idx}-${row.user_key ?? ''}-${row.rank}`"
            class="rank-feed-row"
            :class="[rankDiffRowClass(row.diff_status), { selected: Boolean(row.user_key && selectedUserKey === row.user_key) }]"
          >
            <span class="rank-badge" :class="medalClass(row.rank)">{{ row.rank ?? '—' }}</span>

            <div class="rank-user-col">
              <div class="rank-user-line">
                <i
                  v-if="tab === 'thousand' && row.online != null"
                  class="status-dot"
                  :class="row.online ? 'online' : 'offline'"
                  :title="row.online ? '在线' : '离线'"
                />
                <button v-if="row.user_key" type="button" class="user-filter-link rank-user-name" @click="selectUser(row)">
                  {{ fmtUserDisplay(row) }}
                </button>
                <span v-else class="rank-user-name">{{ fmtUserDisplay(row) }}</span>
                <span v-if="row.online_changed" class="micro-badge" :class="row.online ? 'green' : 'gray'">
                  {{ row.online ? '上线' : '离线' }}
                </span>
                <span v-if="rankPrivacyBadge(row)" :class="privacyBadgeClass(rankPrivacyBadge(row))">
                  {{ rankPrivacyBadge(row) }}
                </span>
                <button
                  v-if="stableHistoryKey(row)"
                  type="button"
                  class="history-chip-btn"
                  title="查看该观众跨场历史出场记录"
                  @click.stop="lookupHistory(row)"
                >
                  查历史
                </button>
              </div>
              <span v-if="fmtLevels(row)" class="muted rank-sub-meta">{{ fmtLevels(row) }}</span>
              <span v-if="row.gap_description" class="muted rank-sub-meta">{{ row.gap_description }}</span>
            </div>

            <div class="rank-score-col">
              <span v-if="tab !== 'audience30'" class="rank-score-val">{{ scoreText(row) }}</span>
              <el-tag
                v-if="row.diff_status !== 'same' || (tab !== 'audience30' && row.score_changed)"
                :type="rankDiffTagType(row.diff_status)"
                size="small"
                effect="light"
                class="rank-diff-tag"
              >
                {{ fmtRankDiff(row) }}
              </el-tag>
            </div>
          </div>
          <template v-if="onlineFilter === 'all'">
            <div v-for="(item, i) in supplements" :key="'extra-' + i" class="rank-feed-row">
              <div class="rank-user-col">
                <div class="rank-user-line">
                  <button v-if="item.user_key" type="button" class="user-filter-link rank-user-name" @click="selectUser(item)">
                    {{ fmtUserDisplay(item) }}
                  </button>
                  <span v-else class="rank-user-name">{{ fmtUserDisplay(item) }}</span>
                  <span v-if="rankPrivacyBadge(item)" :class="privacyBadgeClass(rankPrivacyBadge(item))">
                    {{ rankPrivacyBadge(item) }}
                  </span>
                </div>
                <span class="muted rank-sub-meta">{{ fmtLevels(item) }}</span>
              </div>
              <div class="rank-user-actions">
                <button
                  v-if="stableHistoryKey(item)"
                  type="button"
                  class="history-chip-btn"
                  title="查看该观众跨场历史出场记录"
                  @click.stop="lookupHistory(item)"
                >
                  查历史
                </button>
                <span class="micro-badge">消息补录 · No.{{ item.milestone_no }}</span>
              </div>
            </div>
          </template>
        </div>
      </div>
    </template>
  </div>
</template>

<style scoped>
.wb-rank-pane .seg-pills { flex-wrap: wrap; }
.rank-user-actions { display: inline-flex; align-items: center; gap: 5px; flex-shrink: 0; }
.history-chip-btn {
  padding: 1px 6px;
  font-size: 11px;
  line-height: 1.5;
  border: 1px solid var(--el-border-color);
  border-radius: 4px;
  background: var(--el-fill-color-light);
  color: var(--el-color-primary);
  cursor: pointer;
}
.history-chip-btn:hover {
  border-color: var(--el-color-primary);
}
</style>
