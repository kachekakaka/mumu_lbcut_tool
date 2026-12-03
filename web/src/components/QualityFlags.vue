<script setup lang="ts">
import { computed } from 'vue'
import type { QualityFlag } from '../api/types'
import { fmtTime } from '../format'
import { qualityFlagLabel } from '../labels'

const props = defineProps<{ flags: QualityFlag[] }>()

interface GroupedFlag {
  flag: string | null
  count: number
  firstTime: number | null
  lastTime: number | null
  tooltip: string
  position: string
}

function position(f: QualityFlag) {
  if (f.position_kind === 'continued') return '从上一片延续'
  if ((f.position_kind !== 'start' && f.position_kind !== 'trigger') || typeof f.offset_sec !== 'number'
      || !Number.isFinite(f.offset_sec) || f.offset_sec < 0) return '片内位置未知'
  const seconds = Math.floor(f.offset_sec)
  const mmss = [Math.floor(seconds / 60), seconds % 60].map(v => String(v).padStart(2, '0')).join(':')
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
    const earliest = item.events.find(e => e.position_kind === 'continued') ??
      item.events.filter(e => e.offset_sec != null).sort((a,b) => a.offset_sec! - b.offset_sec!)[0]

    return {
      flag: item.flag,
      count: item.count,
      firstTime,
      lastTime,
      tooltip,
      position: earliest ? position(earliest) : '片内位置未知',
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
      <el-tag type="warning" size="small">
        {{ qualityFlagLabel(g.flag) }}{{ g.count > 1 ? ` · ${g.count} 条` : '' }} · {{ g.position }}
      </el-tag>
    </el-tooltip>
  </span>
</template>
