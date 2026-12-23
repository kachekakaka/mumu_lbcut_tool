<script setup lang="ts">
import { computed, onBeforeUnmount, ref, watch } from 'vue'
import type { PkAnchorItem, PkBattleBrief } from '../api/rooms'
import { pkPhaseLabel } from '../rooms/formatting'

const props = defineProps<{
  battle: PkBattleBrief | null
}>()

const emit = defineEmits<{
  'open-pk': [battleId: string]
}>()

const nowMs = ref(Date.now())
let timer: ReturnType<typeof setInterval> | null = null

function stopTimer() {
  if (timer !== null) {
    clearInterval(timer)
    timer = null
  }
}

watch(
  () => Boolean(props.battle),
  (active) => {
    stopTimer()
    if (active) {
      nowMs.value = Date.now()
      timer = setInterval(() => {
        nowMs.value = Date.now()
      }, 1000)
    }
  },
  { immediate: true },
)

onBeforeUnmount(stopTimer)

function parseScore(val: string | null | undefined): number {
  if (!val) return 0
  const n = Number(val)
  return Number.isFinite(n) && n >= 0 ? n : 0
}

function anchorScoreText(a: PkAnchorItem): string {
  return a.display || a.value || '0'
}

const countdownText = computed(() => {
  const b = props.battle
  if (!b) return ''
  let endAt: number | null = null
  if (b.phase === 'running' && b.start_time_ms && b.duration_seconds) {
    endAt = b.start_time_ms + b.duration_seconds * 1000
  } else if (b.phase === 'punish' && b.punish_start_ms && b.punish_duration_seconds) {
    endAt = b.punish_start_ms + b.punish_duration_seconds * 1000
  }
  if (!endAt) return ''
  const remainSec = Math.max(0, Math.ceil((endAt - nowMs.value) / 1000))
  const mm = String(Math.floor(remainSec / 60)).padStart(2, '0')
  const ss = String(remainSec % 60).padStart(2, '0')
  return `${mm}:${ss}`
})

interface TwoSideView {
  leftName: string
  leftScoreText: string
  leftVal: number
  rightName: string
  rightScoreText: string
  rightVal: number
  leftPercent: number
}

const twoSide = computed<TwoSideView | null>(() => {
  const b = props.battle
  if (!b || !b.anchors.length) return null
  if (b.is_team_mode) {
    const teamIds = Array.from(new Set(b.anchors.map((a) => a.team_id).filter((t): t is number => typeof t === 'number' && t > 0)))
    if (teamIds.length === 2) {
      const hostTeam = b.anchors.find((a) => a.is_host)?.team_id ?? teamIds[0]
      const peerTeam = teamIds.find((t) => t !== hostTeam) ?? teamIds[1]
      const leftMembers = b.anchors.filter((a) => a.team_id === hostTeam)
      const rightMembers = b.anchors.filter((a) => a.team_id === peerTeam)
      const leftVal = leftMembers.reduce((acc, a) => acc + parseScore(a.value), 0)
      const rightVal = rightMembers.reduce((acc, a) => acc + parseScore(a.value), 0)
      const total = leftVal + rightVal
      return {
        leftName: `我方阵营(${leftMembers.length}人)`,
        leftScoreText: leftMembers[0]?.team_score || String(leftVal),
        leftVal,
        rightName: `对方阵营(${rightMembers.length}人)`,
        rightScoreText: rightMembers[0]?.team_score || String(rightVal),
        rightVal,
        leftPercent: total > 0 ? Math.min(92, Math.max(8, Math.round((leftVal / total) * 100))) : 50,
      }
    }
  }
  if (b.anchors.length === 2) {
    const host = b.anchors.find((a) => a.is_host) ?? b.anchors[0]
    const peer = b.anchors.find((a) => a !== host) ?? b.anchors[1]
    const leftVal = parseScore(host.value)
    const rightVal = parseScore(peer.value)
    const total = leftVal + rightVal
    return {
      leftName: host.nickname || `主播 ${host.anchor_id}`,
      leftScoreText: anchorScoreText(host),
      leftVal,
      rightName: peer.nickname || `主播 ${peer.anchor_id}`,
      rightScoreText: anchorScoreText(peer),
      rightVal,
      leftPercent: total > 0 ? Math.min(92, Math.max(8, Math.round((leftVal / total) * 100))) : 50,
    }
  }
  return null
})

const multiTop3 = computed(() => (props.battle?.anchors ?? []).slice(0, 3))
const multiExtraCount = computed(() => Math.max(0, (props.battle?.anchors.length ?? 0) - 3))
</script>

<template>
  <button
    v-if="battle"
    type="button"
    class="pk-live-bar"
    :class="battle.phase === 'punish' ? 'is-punish' : 'is-running'"
    @click="emit('open-pk', battle.battle_id)"
  >
    <div class="pk-bar-left">
      <span class="pk-phase-dot" />
      <span class="pk-mode-badge">
        <template v-if="battle.anchor_count >= 3">{{ battle.anchor_count }}人</template>{{ battle.mode_label }}
      </span>
      <span class="pk-phase-label">{{ pkPhaseLabel(battle.phase) }}</span>
      <span v-if="countdownText" class="pk-countdown">{{ countdownText }}</span>
    </div>

    <div v-if="twoSide" class="pk-bar-two-side">
      <span class="pk-side-name left">{{ twoSide.leftName }}</span>
      <strong class="pk-side-score left">{{ twoSide.leftScoreText }}</strong>
      <div class="pk-progress-track">
        <div class="pk-progress-left" :style="{ width: `${twoSide.leftPercent}%` }" />
      </div>
      <strong class="pk-side-score right">{{ twoSide.rightScoreText }}</strong>
      <span class="pk-side-name right">{{ twoSide.rightName }}</span>
    </div>

    <div v-else class="pk-bar-multi">
      <span v-for="(a, idx) in multiTop3" :key="a.anchor_id" class="pk-multi-chip" :class="{ host: a.is_host }">
        <span class="pk-multi-rank">#{{ a.battle_rank ?? idx + 1 }}</span>
        <span class="pk-multi-name">{{ a.nickname || a.anchor_id }}</span>
        <strong>{{ anchorScoreText(a) }}</strong>
      </span>
      <span v-if="multiExtraCount > 0" class="pk-multi-more">+{{ multiExtraCount }}人</span>
    </div>

    <span class="pk-bar-cta">查看战局 →</span>
  </button>
</template>

<style scoped>
.pk-live-bar {
  width: 100%;
  display: flex;
  align-items: center;
  justify-content: space-between;
  gap: 12px;
  padding: 8px 14px;
  border-radius: 10px;
  border: 1px solid #fecdd3;
  background: linear-gradient(90deg, #fff1f2 0%, #fff7ed 50%, #eff6ff 100%);
  cursor: pointer;
  text-align: left;
  transition: border-color 0.15s, box-shadow 0.15s;
}
.pk-live-bar.is-punish {
  border-color: #fed7aa;
  background: linear-gradient(90deg, #fffbeb 0%, #fef3c7 100%);
}
.pk-live-bar:hover {
  border-color: #e11d48;
  box-shadow: 0 2px 8px rgba(225, 29, 72, 0.12);
}
.pk-bar-left {
  display: inline-flex;
  align-items: center;
  gap: 6px;
  flex-shrink: 0;
}
.pk-phase-dot {
  width: 8px;
  height: 8px;
  border-radius: 999px;
  background: #e11d48;
  box-shadow: 0 0 0 3px rgba(225, 29, 72, 0.18);
}
.is-punish .pk-phase-dot {
  background: #d97706;
  box-shadow: 0 0 0 3px rgba(217, 119, 6, 0.18);
}
.pk-mode-badge {
  font-size: 12px;
  font-weight: 600;
  padding: 1px 7px;
  border-radius: 999px;
  background: #e11d48;
  color: #fff;
}
.is-punish .pk-mode-badge {
  background: #d97706;
}
.pk-phase-label {
  font-size: 12px;
  color: #475569;
  font-weight: 500;
}
.pk-countdown {
  font-family: ui-monospace, SFMono-Regular, Consolas, monospace;
  font-size: 12px;
  font-weight: 700;
  color: #9f1239;
  background: rgba(255, 255, 255, 0.78);
  padding: 1px 6px;
  border-radius: 4px;
}
.pk-bar-two-side {
  flex: 1;
  min-width: 0;
  display: flex;
  align-items: center;
  gap: 8px;
  font-size: 13px;
}
.pk-side-name {
  max-width: 110px;
  overflow: hidden;
  text-overflow: ellipsis;
  white-space: nowrap;
  color: #334155;
  font-weight: 500;
}
.pk-side-score {
  font-variant-numeric: tabular-nums;
  flex-shrink: 0;
}
.pk-side-score.left { color: #e11d48; }
.pk-side-score.right { color: #2563eb; }
.pk-progress-track {
  flex: 1;
  min-width: 60px;
  height: 8px;
  border-radius: 999px;
  background: #3b82f6;
  overflow: hidden;
}
.pk-progress-left {
  height: 100%;
  background: linear-gradient(90deg, #f43f5e 0%, #fb7185 100%);
  transition: width 0.25s ease;
}
.pk-bar-multi {
  flex: 1;
  min-width: 0;
  display: flex;
  align-items: center;
  flex-wrap: wrap;
  gap: 6px;
  font-size: 12px;
}
.pk-multi-chip {
  display: inline-flex;
  align-items: center;
  gap: 4px;
  padding: 2px 7px;
  border-radius: 6px;
  background: rgba(255, 255, 255, 0.85);
  border: 1px solid #e2e8f0;
  color: #1e293b;
}
.pk-multi-chip.host {
  border-color: #fda4af;
  background: #fff1f2;
}
.pk-multi-rank {
  color: #e11d48;
  font-weight: 700;
}
.pk-multi-name {
  max-width: 84px;
  overflow: hidden;
  text-overflow: ellipsis;
  white-space: nowrap;
}
.pk-multi-more {
  font-size: 12px;
  color: #64748b;
}
.pk-bar-cta {
  font-size: 12px;
  font-weight: 600;
  color: #be123c;
  flex-shrink: 0;
}
@media (max-width: 760px) {
  .pk-live-bar {
    flex-wrap: wrap;
    gap: 6px;
    padding: 8px 10px;
  }
  .pk-side-name {
    max-width: 72px;
  }
}
</style>
