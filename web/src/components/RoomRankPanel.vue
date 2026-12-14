<script setup lang="ts">
import { computed, ref } from 'vue'
import type { RankEntry, RankSource, RoomRanksResponse, TopGifter } from '../api/rooms'
import { fmtClock, fmtTime } from '../format'
import { fmtNumber, fmtRankDiff, rankDiffRowClass, rankDiffTagType } from '../rooms/formatting'

export type RankPanelTab = RankSource | 'gifters'

const props = defineProps<{
  tab: RankPanelTab
  data: RoomRanksResponse | null
  topGifters: TopGifter[]
  selectedSeq: number | null
  selectedUserKey?: string | null
  loading: boolean
}>()

const emit = defineEmits<{
  'update:tab': [tab: RankPanelTab]
  'select-seq': [seq: number | null]
  'select-user': [payload: { userKey: string; label: string }]
}>()

const onlineFilter = ref<'all' | 'online' | 'offline'>('all')

const timeline = computed(() => props.data?.timeline ?? [])
const currentSeq = computed(() => props.data?.snapshot?.change_seq ?? null)
const latestSeq = computed(() => (timeline.value.length ? timeline.value[timeline.value.length - 1].change_seq : null))
const isViewingHistory = computed(
  () => props.tab !== 'gifters' && props.selectedSeq !== null && latestSeq.value !== null && props.selectedSeq !== latestSeq.value,
)

const currentIdx = computed(() => {
  if (currentSeq.value === null) return -1
  return timeline.value.findIndex((t) => t.change_seq === currentSeq.value)
})

function stepVersion(delta: number) {
  const nextIdx = currentIdx.value + delta
  if (nextIdx < 0 || nextIdx >= timeline.value.length) return
  const targetSeq = timeline.value[nextIdx].change_seq
  emit('select-seq', targetSeq === latestSeq.value ? null : targetSeq)
}

function handleSeqChange(val: number | string) {
  const seq = Number(val)
  if (!Number.isFinite(seq)) return
  emit('select-seq', seq === latestSeq.value ? null : seq)
}

const allEntries = computed(() => props.data?.snapshot?.entries ?? [])
const onlineCount = computed(() => allEntries.value.filter((e) => e.online === true).length)
const offlineCount = computed(() => allEntries.value.length - onlineCount.value)

const displayedEntries = computed(() => {
  if (props.tab !== 'thousand') return allEntries.value
  if (onlineFilter.value === 'online') return allEntries.value.filter((e) => e.online === true)
  if (onlineFilter.value === 'offline') return allEntries.value.filter((e) => e.online !== true)
  return allEntries.value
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

function isHidden(row: RankEntry) {
  return row.hidden === true || row.mystery_man === 2
}

function rankUserLabel(row: RankEntry) {
  return isHidden(row) ? '神秘人' : row.nickname || row.uid || '未知观众'
}

function clickRankUser(row: RankEntry) {
  if (!row.user_key) return
  emit('select-user', {
    userKey: row.user_key,
    label: rankUserLabel(row),
  })
}

function clickGifter(g: TopGifter) {
  if (!g.user_key) return
  emit('select-user', { userKey: g.user_key, label: g.nickname })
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
          :class="{ active: tab === 'gifters' }"
          @click="$emit('update:tab', 'gifters')"
        >
          本场送礼榜<span v-if="topGifters.length" class="pill-count">{{ topGifters.length }}</span>
        </button>
      </div>
    </div>

    <!-- 本场送礼榜 Tab -->
    <template v-if="tab === 'gifters'">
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
              <button v-if="g.user_key" type="button" class="user-filter-link rank-user-name" @click="clickGifter(g)">
                {{ g.nickname }}
              </button>
              <span v-else class="rank-user-name">{{ g.nickname }}</span>
              <span class="muted rank-sub-meta">主力：{{ g.top_gift_name }} · {{ g.gift_count }} 笔</span>
            </div>
            <div class="rank-score-col">
              <span class="gifter-diamonds">约 {{ fmtNumber(g.estimated_diamonds) }} 钻</span>
            </div>
          </div>
        </div>
      </div>
    </template>

    <!-- 千钻排行 / 34 榜单 -->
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
            :model-value="currentSeq ?? undefined"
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
          <div v-if="tab === 'thousand' && allEntries.length" class="mini-filter-pills">
            <button type="button" class="mini-pill" :class="{ active: onlineFilter === 'all' }" @click="onlineFilter = 'all'">
              全部 {{ allEntries.length }}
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

        <div v-if="isViewingHistory" class="rank-history-banner">
          正在回看第 #{{ currentSeq }} 版历史快照（{{ fmtTime(data?.snapshot?.observed_at) }}，自动刷新不会强制跳走）
        </div>
      </div>

      <div class="wb-pane-scroll">
        <div v-if="loading && !data" class="wb-empty muted">榜单加载中…</div>
        <div v-else-if="!data?.snapshot || !displayedEntries.length" class="wb-empty muted">
          暂无{{ tab === 'thousand' ? '千钻排行' : '34 榜单' }}数据
        </div>
        <div v-else class="rank-feed">
          <div
            v-for="(row, idx) in displayedEntries"
            :key="`${idx}-${row.user_key ?? ''}-${row.rank}`"
            class="rank-feed-row"
            :class="[rankDiffRowClass(row.diff_status), { selected: Boolean(row.user_key && selectedUserKey === row.user_key) }]"
          >
            <span class="rank-badge" :class="medalClass(row.rank ?? idx + 1)">{{ row.rank ?? idx + 1 }}</span>

            <div class="rank-user-col">
              <div class="rank-user-line">
                <i
                  v-if="tab === 'thousand'"
                  class="status-dot"
                  :class="row.online ? 'online' : 'offline'"
                  :title="row.online ? '在线' : '离线'"
                />
                <button v-if="row.user_key" type="button" class="user-filter-link rank-user-name" @click="clickRankUser(row)">
                  {{ rankUserLabel(row) }}
                </button>
                <span v-else class="rank-user-name">{{ rankUserLabel(row) }}</span>
                <span v-if="row.online_changed" class="micro-badge" :class="row.online ? 'green' : 'gray'">
                  {{ row.online ? '上线' : '离线' }}
                </span>
                <span v-if="isHidden(row)" class="micro-badge gray">隐藏</span>
              </div>
              <span v-if="row.gap_description" class="muted rank-sub-meta">{{ row.gap_description }}</span>
            </div>

            <div class="rank-score-col">
              <span class="rank-score-val">{{ scoreText(row) }}</span>
              <el-tag
                v-if="row.diff_status !== 'same' || row.score_changed"
                :type="rankDiffTagType(row.diff_status)"
                size="small"
                effect="light"
                class="rank-diff-tag"
              >
                {{ fmtRankDiff(row) }}
              </el-tag>
            </div>
          </div>
        </div>
      </div>
    </template>
  </div>
</template>
