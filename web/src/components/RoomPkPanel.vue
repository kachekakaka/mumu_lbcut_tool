<script setup lang="ts">
import { computed, ref, watch } from 'vue'
import type {
  PkAnchorItem,
  PkContributorGroup,
  PkContributorUser,
  RoomPkResponse,
} from '../api/rooms'
import { fmtClock } from '../format'
import {
  fmtNumber,
  fmtSegmentOffset,
  pkPhaseLabel,
  pkScopeLabel,
  pkUnavailableReasonText,
  stableHistoryKey,
} from '../rooms/formatting'

const props = defineProps<{
  data: RoomPkResponse | null
  loading: boolean
  selectedBattleId: string | null
  selectedAnchorId: string | null
  isLocal: boolean
  fetchingAnchorId: string | null
  disabled?: boolean
}>()

const emit = defineEmits<{
  'select-battle': [battleId: string]
  'select-anchor': [anchorId: string]
  'fetch-ranklist': [payload: { battleId: string; anchorId: string; secAnchorId?: string | null; channelId?: string | null }]
  'select-contributor': [payload: {
    user: PkContributorUser
    anchorId: string
    anchorNickname: string | null
    isHost: boolean
    battleId: string
    modeLabel: string
  }]
  'lookup-history': [payload: { userKey: string; label: string }]
}>()

const subTab = ref<'contributors' | 'changes'>('contributors')

const battle = computed(() => props.data?.selected_battle ?? null)
const battles = computed(() => props.data?.battles ?? [])
const anchors = computed<PkAnchorItem[]>(() => battle.value?.anchors ?? [])

const activeAnchorId = computed<string | null>(() => {
  if (!battle.value) return null
  if (props.selectedAnchorId) {
    if (
      anchors.value.some((a) => a.anchor_id === props.selectedAnchorId)
      || Boolean(battle.value.contributors_by_anchor[props.selectedAnchorId])
    ) {
      return props.selectedAnchorId
    }
  }
  const host = anchors.value.find((a) => a.is_host)
  if (host) return host.anchor_id
  if (anchors.value.length) return anchors.value[0].anchor_id
  const keys = Object.keys(battle.value.contributors_by_anchor)
  return keys.length ? keys[0] : null
})

const activeAnchor = computed<PkAnchorItem | null>(() =>
  anchors.value.find((a) => a.anchor_id === activeAnchorId.value) ?? null,
)

const activeGroup = computed<PkContributorGroup | null>(() => {
  if (!battle.value || !activeAnchorId.value) return null
  return battle.value.contributors_by_anchor[activeAnchorId.value] ?? null
})

const isHostSelected = computed(() => {
  if (activeAnchor.value) return activeAnchor.value.is_host
  return Boolean(props.data?.host_anchor_id && activeAnchorId.value === props.data.host_anchor_id)
})

const canShowManualFetch = computed(() =>
  Boolean(props.isLocal && props.data?.can_manual_fetch && battle.value && activeAnchorId.value),
)

const showUnavailableHint = computed(() => {
  if (!battle.value || !activeAnchorId.value) return false
  if (activeGroup.value?.source_scope === 'full_top100') return false
  const anchorStatus = activeGroup.value?.full_ranklist_status
  if (anchorStatus === 'unavailable') return true
  return Boolean(isHostSelected.value && battle.value.full_ranklist_status === 'unavailable')
})

const activeUnavailableReason = computed(
  () => activeGroup.value?.full_ranklist_reason ?? (isHostSelected.value ? battle.value?.full_ranklist_reason : null),
)

interface TeamSection {
  side: 'red' | 'blue'
  title: string
  scoreText: string
  members: PkAnchorItem[]
}

const teamSections = computed<TeamSection[] | null>(() => {
  const b = battle.value
  if (!b || !b.is_team_mode) return null
  const teamIds = Array.from(
    new Set(anchors.value.map((a) => a.team_id).filter((t): t is number => typeof t === 'number' && t > 0)),
  )
  if (teamIds.length !== 2) return null
  const hostTeam = anchors.value.find((a) => a.is_host)?.team_id ?? teamIds[0]
  const peerTeam = teamIds.find((t) => t !== hostTeam) ?? teamIds[1]
  const redMembers = anchors.value.filter((a) => a.team_id === hostTeam)
  const blueMembers = anchors.value.filter((a) => a.team_id === peerTeam)
  const sumTeam = (list: PkAnchorItem[]) =>
    list[0]?.team_score || String(list.reduce((acc, a) => acc + (Number(a.value) || 0), 0))
  return [
    { side: 'red', title: `红方（我方阵营 · ${redMembers.length}人）`, scoreText: sumTeam(redMembers), members: redMembers },
    { side: 'blue', title: `蓝方（对方阵营 · ${blueMembers.length}人）`, scoreText: sumTeam(blueMembers), members: blueMembers },
  ]
})

const scoreChanges = computed(() => {
  const list = battle.value?.score_changes ?? []
  return [...list].reverse()
})

watch(
  () => battle.value?.battle_id,
  () => {
    subTab.value = 'contributors'
  },
)

function medalClass(rank: number | null): string {
  if (rank === 1) return 'rank-badge-gold'
  if (rank === 2) return 'rank-badge-silver'
  if (rank === 3) return 'rank-badge-bronze'
  return 'rank-badge-plain'
}

function isAnonymousUser(u: PkContributorUser): boolean {
  const noUid = !u.uid || u.uid === '111111' || u.uid === '0'
  return Boolean(u.is_anonymous || (noUid && !u.sec_uid))
}

function contributorLabel(u: PkContributorUser): string {
  if (isAnonymousUser(u)) return u.nickname || '神秘人'
  return u.nickname || u.display_name || (u.uid ? `UID:${u.uid}` : '未知观众')
}

function clickContributor(u: PkContributorUser) {
  if (isAnonymousUser(u) || !battle.value || !activeAnchorId.value) return
  emit('select-contributor', {
    user: u,
    anchorId: activeAnchorId.value,
    anchorNickname: activeAnchor.value?.nickname ?? null,
    isHost: isHostSelected.value,
    battleId: battle.value.battle_id,
    modeLabel: battle.value.mode_label,
  })
}

function clickHistory(u: PkContributorUser) {
  if (isAnonymousUser(u)) return
  const key = stableHistoryKey(u, u.user_key)
  if (key) emit('lookup-history', { userKey: key, label: contributorLabel(u) })
}

function triggerFetchRanklist() {
  if (!battle.value || !activeAnchorId.value) return
  emit('fetch-ranklist', {
    battleId: battle.value.battle_id,
    anchorId: activeAnchorId.value,
    secAnchorId: activeAnchor.value?.sec_anchor_id ?? null,
    channelId: battle.value.channel_id,
  })
}

function formatBattleOption(b: RoomPkResponse['battles'][number], idx: number): string {
  const label = b.anchor_count >= 3 ? `${b.anchor_count}人${b.mode_label}` : b.mode_label
  const clock = b.start_time_ms ? fmtClock(b.start_time_ms / 1000) : fmtClock(b.first_received_at)
  return `第${b.index ?? idx + 1}局 · ${label} · ${pkPhaseLabel(b.phase)} (${clock})`
}
</script>

<template>
  <div class="pk-panel-root">
    <div v-if="loading && !data" class="wb-empty muted">PK 战局加载中…</div>
    <div v-else-if="!battles.length || !battle" class="wb-empty muted">
      {{ disabled ? '本场未开启 PK 战局采集' : '本场暂无 PK 战局记录' }}
    </div>
    <template v-else>
      <!-- 1. 局次选择器 + 玩法/录像定位 -->
      <div class="wb-pane-subbar pk-subbar">
        <div class="pk-battle-row">
          <el-select
            :model-value="battle.battle_id"
            size="small"
            class="pk-battle-select"
            @update:model-value="$emit('select-battle', String($event))"
          >
            <el-option
              v-for="(b, idx) in battles"
              :key="b.battle_id"
              :value="b.battle_id"
              :label="formatBattleOption(b, idx)"
            />
          </el-select>
          <el-tag
            size="small"
            :type="battle.phase === 'running' ? 'danger' : battle.phase === 'punish' ? 'warning' : 'info'"
            effect="light"
          >
            {{ pkPhaseLabel(battle.phase) }}
          </el-tag>
        </div>

        <div class="pk-battle-meta muted">
          <span>
            <template v-if="battle.anchor_count >= 3">{{ battle.anchor_count }}人</template>{{ battle.mode_label }}
            <template v-if="battle.is_team_mode"> · 双阵营团战</template>
            <template v-if="battle.season_hint"> · {{ battle.season_hint }}</template>
          </span>
          <span v-if="battle.start_segment_ref" class="danmu-seg-pill">
            开打 {{ fmtSegmentOffset(battle.start_segment_ref) }}
          </span>
          <span v-if="battle.end_segment_ref" class="danmu-seg-pill">
            结算 {{ fmtSegmentOffset(battle.end_segment_ref) }}
          </span>
        </div>

        <!-- 2. 2~9+ 主播切换栏（双阵营团战按红蓝分组，混战按排位展示） -->
        <div v-if="teamSections" class="pk-team-groups">
          <div v-for="sec in teamSections" :key="sec.side" class="pk-team-box" :class="`team-${sec.side}`">
            <div class="pk-team-head">
              <span class="pk-team-title">{{ sec.title }}</span>
              <strong class="pk-team-total">{{ sec.scoreText }}</strong>
            </div>
            <div class="pk-anchor-strip">
              <button
                v-for="(a, idx) in sec.members"
                :key="a.anchor_id"
                type="button"
                class="pk-anchor-chip"
                :class="[{ active: a.anchor_id === activeAnchorId, host: a.is_host }, `side-${sec.side}`]"
                @click="$emit('select-anchor', a.anchor_id)"
              >
                <span class="pk-anchor-top">
                  <span class="pk-anchor-rank">#{{ a.battle_rank ?? idx + 1 }}</span>
                  <span class="pk-anchor-name">{{ a.nickname || `主播 ${a.anchor_id}` }}</span>
                  <span v-if="a.is_host" class="pk-host-tag">本房</span>
                </span>
                <span class="pk-anchor-score">{{ a.display || a.value || '0' }}</span>
              </button>
            </div>
          </div>
        </div>
        <div v-else class="pk-anchor-strip">
          <button
            v-for="(a, idx) in anchors"
            :key="a.anchor_id"
            type="button"
            class="pk-anchor-chip"
            :class="{ active: a.anchor_id === activeAnchorId, host: a.is_host }"
            @click="$emit('select-anchor', a.anchor_id)"
          >
            <span class="pk-anchor-top">
              <span class="pk-anchor-rank">#{{ a.battle_rank ?? idx + 1 }}</span>
              <span class="pk-anchor-name">{{ a.nickname || `主播 ${a.anchor_id}` }}</span>
              <span v-if="a.is_host" class="pk-host-tag">本房</span>
            </span>
            <span class="pk-anchor-score">{{ a.display || a.value || '0' }}</span>
          </button>
        </div>

        <!-- 3. 子视图切换：贡献榜 / 分值变化 -->
        <div class="pk-view-bar">
          <div class="mini-filter-pills">
            <button
              type="button"
              class="mini-pill"
              :class="{ active: subTab === 'contributors' }"
              @click="subTab = 'contributors'"
            >
              贡献榜
              <template v-if="activeGroup?.users.length"> ({{ activeGroup.users.length }})</template>
            </button>
            <button
              type="button"
              class="mini-pill"
              :class="{ active: subTab === 'changes' }"
              @click="subTab = 'changes'"
            >
              分值变化 ({{ scoreChanges.length }})
            </button>
          </div>
          <el-button
            v-if="subTab === 'contributors' && canShowManualFetch"
            size="small"
            type="primary"
            plain
            :loading="fetchingAnchorId === activeAnchorId"
            @click="triggerFetchRanklist"
          >
            查完整榜（前 100 人）
          </el-button>
        </div>
      </div>

      <!-- 4A. 贡献榜列表 -->
      <div v-if="subTab === 'contributors'" class="wb-pane-scroll">
        <div class="pk-scope-bar">
          <span class="pk-scope-pill" :class="`scope-${activeGroup?.source_scope ?? 'empty'}`">
            {{ activeGroup ? pkScopeLabel(activeGroup.source_scope) : '暂无榜单' }}
          </span>
          <span v-if="activeGroup?.total_uv" class="muted">总助力 {{ fmtNumber(activeGroup.total_uv) }} 人</span>
          <span v-if="activeGroup?.relative_score" class="muted">{{ activeGroup.relative_score }}</span>
          <span v-if="!isHostSelected && activeAnchor" class="pk-ext-note">外房主播榜</span>
        </div>

        <div v-if="showUnavailableHint" class="pk-mild-hint">
          {{ pkUnavailableReasonText(activeUnavailableReason) }}
        </div>

        <div v-if="!activeGroup || !activeGroup.users.length" class="wb-empty muted">
          该主播本局暂未收到贡献榜记录
        </div>
        <div v-else class="rank-feed">
          <div
            v-for="(u, idx) in activeGroup.users"
            :key="`${activeAnchorId}-${idx}-${u.uid ?? 'anon'}`"
            class="rank-feed-row"
            :class="{ 'pk-anon-row': isAnonymousUser(u) }"
          >
            <span class="rank-badge" :class="medalClass(u.position ?? idx + 1)">{{ u.position ?? idx + 1 }}</span>

            <div class="rank-user-col">
              <div class="rank-user-line">
                <span v-if="isAnonymousUser(u)" class="rank-user-name muted">
                  {{ contributorLabel(u) }}
                </span>
                <button
                  v-else
                  type="button"
                  class="user-filter-link rank-user-name"
                  @click="clickContributor(u)"
                >
                  {{ contributorLabel(u) }}
                </button>
                <span v-if="isAnonymousUser(u)" class="pk-anon-badge">平台匿名位</span>
                <button
                  v-else-if="stableHistoryKey(u, u.user_key)"
                  type="button"
                  class="history-chip-btn"
                  title="查看该观众跨场历史（含本房与外房 PK）"
                  @click.stop="clickHistory(u)"
                >
                  查历史
                </button>
              </div>
              <span v-if="!isAnonymousUser(u) && u.pay_grade_level" class="muted rank-sub-meta">
                荣耀 {{ u.pay_grade_level }} 级
                <template v-if="isHostSelected && u.fans_club_level"> · 团 {{ u.fans_club_level }}</template>
              </span>
            </div>

            <div class="rank-score-col">
              <span class="rank-score-val">{{ u.value ?? '—' }}</span>
            </div>
          </div>
        </div>
      </div>

      <!-- 4B. 分值变化时间线 -->
      <div v-else class="wb-pane-scroll">
        <div v-if="!scoreChanges.length" class="wb-empty muted">本局暂无比分变动记录</div>
        <div v-else class="pk-changes-list">
          <div v-for="(chg, idx) in scoreChanges" :key="`${chg.timestamp_ms}-${idx}`" class="pk-change-card">
            <div class="pk-change-head">
              <span class="danmu-time">{{ fmtClock(chg.received_at) }}</span>
              <span
                v-if="chg.segment_ref"
                class="danmu-seg-pill"
                :class="{ origin: chg.segment_ref.media_source === 'origin_stream' }"
              >
                {{ fmtSegmentOffset(chg.segment_ref) }}
              </span>
              <span v-else-if="chg.position_unavailable_reason" class="muted pk-pos-hint">
                {{ chg.position_unavailable_reason }}
              </span>
            </div>
            <div class="pk-change-scores">
              <span v-for="sc in chg.scores" :key="sc.anchor_id" class="pk-delta-chip">
                <span>{{ sc.nickname || sc.anchor_id }}</span>
                <strong>{{ sc.display || sc.value || '0' }}</strong>
                <span v-if="sc.delta && sc.delta > 0" class="pk-delta-pos">+{{ fmtNumber(sc.delta) }}</span>
              </span>
            </div>
            <div v-if="chg.recent_helpers.length" class="pk-change-helpers">
              <span class="muted">近期助力：</span>
              <span v-for="(h, hi) in chg.recent_helpers" :key="`${h.uid}-${hi}`" class="pk-helper-pill">
                {{ h.nickname || h.uid || '观众' }}
                <template v-if="h.delta && h.delta > 0"> +{{ fmtNumber(h.delta) }}</template>
              </span>
            </div>
          </div>
        </div>
      </div>
    </template>
  </div>
</template>

<style scoped>
.pk-panel-root {
  display: flex;
  flex-direction: column;
  flex: 1;
  min-height: 0;
}
.pk-subbar {
  display: flex;
  flex-direction: column;
  gap: 8px;
}
.pk-battle-row {
  display: flex;
  align-items: center;
  gap: 6px;
}
.pk-battle-select {
  flex: 1;
  min-width: 0;
}
.pk-battle-meta {
  display: flex;
  flex-wrap: wrap;
  align-items: center;
  gap: 6px;
  font-size: 12px;
}
.pk-anchor-strip {
  display: flex;
  flex-wrap: wrap;
  gap: 6px;
}
.pk-team-groups {
  display: flex;
  flex-direction: column;
  gap: 6px;
}
.pk-team-box {
  padding: 6px 8px;
  border-radius: 8px;
  border: 1px solid #e2e8f0;
  display: flex;
  flex-direction: column;
  gap: 6px;
}
.pk-team-box.team-red {
  background: #fff5f6;
  border-color: #fecdd3;
}
.pk-team-box.team-blue {
  background: #f0f7ff;
  border-color: #bfdbfe;
}
.pk-team-head {
  display: flex;
  align-items: center;
  justify-content: space-between;
  font-size: 12px;
}
.team-red .pk-team-title,
.team-red .pk-team-total {
  color: #be123c;
}
.team-blue .pk-team-title,
.team-blue .pk-team-total {
  color: #1d4ed8;
}
.pk-anchor-chip.side-blue.active {
  border-color: #2563eb;
  background: #eff6ff;
}
.pk-anchor-chip {
  display: inline-flex;
  flex-direction: column;
  align-items: flex-start;
  gap: 2px;
  padding: 5px 8px;
  border-radius: 7px;
  border: 1px solid var(--el-border-color);
  background: var(--el-bg-color);
  cursor: pointer;
  min-width: 92px;
  max-width: 150px;
  transition: border-color 0.15s, background-color 0.15s;
}
.pk-anchor-chip:hover {
  border-color: var(--el-color-primary);
}
.pk-anchor-chip.active {
  border-color: #e11d48;
  background: #fff1f2;
}
.pk-anchor-top {
  display: flex;
  align-items: center;
  gap: 4px;
  width: 100%;
  font-size: 12px;
}
.pk-anchor-rank {
  color: #e11d48;
  font-weight: 700;
  flex-shrink: 0;
}
.pk-anchor-name {
  overflow: hidden;
  text-overflow: ellipsis;
  white-space: nowrap;
  font-weight: 500;
  color: #1e293b;
}
.pk-host-tag {
  font-size: 10px;
  padding: 0 4px;
  border-radius: 3px;
  background: #fee2e2;
  color: #be123c;
  flex-shrink: 0;
}
.pk-team-tag {
  font-size: 10px;
  padding: 0 4px;
  border-radius: 3px;
  background: #dbeafe;
  color: #1d4ed8;
  flex-shrink: 0;
}
.pk-anchor-score {
  font-size: 13px;
  font-weight: 700;
  color: #0f172a;
  font-variant-numeric: tabular-nums;
}
.pk-view-bar {
  display: flex;
  align-items: center;
  justify-content: space-between;
  flex-wrap: wrap;
  gap: 6px;
}
.pk-scope-bar {
  display: flex;
  align-items: center;
  flex-wrap: wrap;
  gap: 8px;
  padding: 6px 10px;
  font-size: 12px;
  border-bottom: 1px solid var(--el-border-color-lighter);
}
.pk-scope-pill {
  font-size: 11px;
  font-weight: 600;
  padding: 1px 6px;
  border-radius: 4px;
  background: #f1f5f9;
  color: #475569;
}
.pk-scope-pill.scope-full_top100 {
  background: #dcfce7;
  color: #15803d;
}
.pk-scope-pill.scope-ws_top20 {
  background: #eff6ff;
  color: #1d4ed8;
}
.pk-ext-note {
  margin-left: auto;
  font-size: 11px;
  padding: 1px 6px;
  border-radius: 4px;
  background: #fef3c7;
  color: #92400e;
}
.pk-mild-hint {
  margin: 6px 10px 0;
  padding: 6px 8px;
  border-radius: 6px;
  background: #f8fafc;
  border: 1px solid #e2e8f0;
  font-size: 12px;
  color: #64748b;
}
.pk-anon-row {
  opacity: 0.78;
}
.pk-anon-badge {
  font-size: 10px;
  padding: 0 5px;
  border-radius: 4px;
  background: #e2e8f0;
  color: #475569;
}
.pk-changes-list {
  display: flex;
  flex-direction: column;
  gap: 8px;
  padding: 8px 10px;
}
.pk-change-card {
  display: flex;
  flex-direction: column;
  gap: 5px;
  padding: 8px 10px;
  border-radius: 8px;
  border: 1px solid var(--el-border-color-lighter);
  background: #f8fafc;
  font-size: 12px;
}
.pk-change-head {
  display: flex;
  align-items: center;
  justify-content: space-between;
  gap: 8px;
}
.pk-pos-hint {
  font-size: 11px;
}
.pk-change-scores {
  display: flex;
  flex-wrap: wrap;
  gap: 6px;
}
.pk-delta-chip {
  display: inline-flex;
  align-items: center;
  gap: 4px;
  padding: 2px 6px;
  border-radius: 5px;
  background: #fff;
  border: 1px solid #e2e8f0;
}
.pk-delta-pos {
  color: #16a34a;
  font-weight: 700;
}
.pk-change-helpers {
  display: flex;
  flex-wrap: wrap;
  align-items: center;
  gap: 4px;
  font-size: 11px;
}
.pk-helper-pill {
  padding: 1px 6px;
  border-radius: 4px;
  background: #eff6ff;
  color: #1d4ed8;
}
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
