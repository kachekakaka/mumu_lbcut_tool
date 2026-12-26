<script setup lang="ts">
import { computed } from 'vue'
import type { QualityFlag } from '../api/types'
import { fmtTime } from '../format'
import { qualityFlagLabel } from '../labels'

const props = defineProps<{ flags: QualityFlag[]; savedOfflineTail?: boolean; resolved?: boolean; seekable?: boolean }>()
const emit = defineEmits<{ seek: [offsetSec: number] }>()

interface GroupedFlag {
  flag: string | null
  count: number
  firstTime: number | null
  lastTime: number | null
  tooltip: string
  position: string
  seekOffset: number | null
}

function position(f: QualityFlag) {
  const identity = f.flag === 'identity_unconfirmed' || f.flag === 'identity_mismatch'
  if (f.position_kind === 'continued') return identity ? '从本片 00:00 起回看（上一片延续）' : '从上一片延续'
  if (!['media', 'start', 'trigger'].includes(f.position_kind ?? '') || typeof f.offset_sec !== 'number'
      || !Number.isFinite(f.offset_sec) || f.offset_sec < 0) return identity ? '起点未知' : '片内位置未知'
  const seconds = Math.floor(f.offset_sec)
  const mmss = [Math.floor(seconds / 60), seconds % 60].map(v => String(v).padStart(2, '0')).join(':')
  if (identity) {
    if (f.position_kind === 'trigger') return `本片约 ${mmss} 检测到，起点未知`
    return `${f.position_kind === 'start' ? '约从' : '从'}本片 ${mmss} 起回看`
  }
  if (f.position_kind === 'trigger') return `本片约 ${mmss} 触发`
  return f.offset_sec === 0 ? '本片 00:00 开始' : `本片约 ${mmss} 开始`
}

const groupedFlags = computed<GroupedFlag[]>(() => {
  if (!props.flags || !props.flags.length) return []
  const map = new Map<string | null, { flag: string | null; times: number[]; events: QualityFlag[]; count: number }>()

  for (const f of props.flags) {
    const key = f.flag
    let item = map.get(key)
    if (!item) {
      item = { flag: f.flag, times: [], events: [], count: 0 }
      map.set(key, item)
    }
    item.count++
    item.events.push(f)
    if (typeof f.suspected_start_time === 'number' && Number.isFinite(f.suspected_start_time) && f.suspected_start_time > 0) {
      item.times.push(f.suspected_start_time)
    }
  }

  return Array.from(map.values()).map((item) => {
    item.times.sort((a, b) => a - b)
    const firstTime = item.times.length ? item.times[0] : null
    const lastTime = item.times.length ? item.times[item.times.length - 1] : null
    const code = item.flag ? `（${item.flag}）` : ''

    let tooltip = `标记 ${item.count} 条；`
    if (firstTime == null) {
      tooltip += '疑似开始时间未知'
    } else if (firstTime !== lastTime) {
      tooltip += `最早疑似开始：${fmtTime(firstTime)}；最晚疑似开始：${fmtTime(lastTime)}`
    } else {
      tooltip += `疑似开始：${fmtTime(firstTime)}`
    }
    const unknown = item.count - item.times.length
    if (firstTime != null && unknown) tooltip += `；另有 ${unknown} 条疑似开始时间未知`
    tooltip += code
    for (const event of item.events) {
      if (event.triggered_at) tooltip += '；触发于 ' + fmtTime(event.triggered_at) + '，' + position(event)
    }
    const ordered = item.events.filter(e => e.offset_sec != null).sort((a,b) => a.offset_sec! - b.offset_sec!)
    const earliest = item.events.find(e => e.position_kind === 'continued') ??
      ordered.find(e => e.position_kind === 'media' || e.position_kind === 'start') ?? ordered[0] ?? item.events[0]
    let summary = position(earliest)
    if ((item.flag === 'identity_unconfirmed' || item.flag === 'identity_mismatch') &&
      ['start', 'media'].includes(earliest.position_kind ?? '') &&
      item.events.some(e => !e.position_kind || e.position_kind === 'trigger' || e.position_kind === 'unknown'))
      summary += '，另有起点未知的区间'

    const seekOffset = (typeof earliest.offset_sec === 'number' && Number.isFinite(earliest.offset_sec) && earliest.offset_sec >= 0)
      ? earliest.offset_sec
      : (earliest.position_kind === 'continued' ? 0 : null)

    return {
      flag: item.flag,
      count: item.count,
      firstTime,
      lastTime,
      tooltip,
      position: summary,
      seekOffset,
    }
  })
})
</script>

<template>
  <span v-if="!groupedFlags.length" class="muted">—</span>
  <span v-else class="tag-row">
    <el-tooltip
      v-for="(g, i) in groupedFlags"
      :key="i"
      :content="g.tooltip"
      placement="top"
    >
      <el-tag
        type="warning"
        size="small"
        :class="{ 'wrap-tag': g.flag === 'terminal_stall', 'seek-tag': seekable && g.seekOffset !== null }"
        @click.stop="seekable && g.seekOffset !== null && emit('seek', g.seekOffset)"
      >
        {{ resolved && g.flag === 'identity_unconfirmed' ? '身份短暂未确认，已核实' : qualityFlagLabel(g.flag, savedOfflineTail) }}{{ g.count > 1 ? ` · ${g.count} 条` : '' }} · {{ g.position }}
      </el-tag>
    </el-tooltip>
  </span>
</template>

<style scoped>
.seek-tag {
  cursor: pointer;
}
.seek-tag:hover {
  text-decoration: underline;
}
</style>
