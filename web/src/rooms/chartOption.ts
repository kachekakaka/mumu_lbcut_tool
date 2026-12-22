import type { RoomBucket, RoomGapSpan, RoomSegmentSpan } from '../api/rooms'
import { fmtNumber, fmtShortMinute } from './formatting'

export type TrendSeriesKey = 'chat' | 'diamonds' | 'giftCount' | 'member'

export interface TrendChartInput {
  buckets: RoomBucket[]
  bucketSec: number
  segments: RoomSegmentSpan[]
  gaps: RoomGapSpan[]
  seriesSelection: TrendSeriesKey[]
  width?: number
  selectedFromTime?: number | null
}

export interface ClickedBucketWindow {
  fromTime: number
  toTime: number
  label: string
}

export interface MarkAreaPairItem {
  name?: string
  xAxis: number
  itemStyle?: { color: string }
  label?: { show: boolean; position?: string; color?: string; fontSize?: number }
}

export interface BuiltSeries {
  name: string
  type: 'bar' | 'line'
  yAxisIndex: number
  smooth?: boolean
  showSymbol?: boolean
  symbolSize?: number
  barMaxWidth?: number
  lineStyle?: { width: number; color?: string }
  itemStyle?: { color: string; borderRadius?: number[] }
  areaStyle?: { color: string }
  data: number[]
  markArea?: { silent: boolean; data: [MarkAreaPairItem, MarkAreaPairItem][] }
}

export interface TrendChartOption {
  [key: string]: unknown
  animation: boolean
  tooltip: {
    trigger: 'axis'
    backgroundColor: string
    borderColor: string
    borderWidth: number
    textStyle: { color: string; fontSize: number }
    axisPointer: { type: 'shadow'; shadowStyle: { color: string } }
    formatter: (params: unknown) => string
  }
  legend: { top: number; left: 'center'; icon: string; itemWidth: number; itemHeight: number; textStyle: { fontSize: number; color: string } }
  grid: { left: number; right: number; top: number; bottom: number }
  xAxis: {
    type: 'category'
    data: string[]
    axisLine: { lineStyle: { color: string } }
    axisTick: { show: boolean }
    axisLabel: { fontSize: number; color: string }
  }
  yAxis: {
    type: 'value'
    name: string
    minInterval?: number
    nameTextStyle?: { color: string; fontSize: number }
    axisLabel?: { color: string; fontSize: number }
    splitLine?: { show: boolean; lineStyle?: { color: string; type: 'dashed' } }
  }[]
  dataZoom: Record<string, unknown>[]
  series: BuiltSeries[]
}

function clampBucketIndex(ts: number, buckets: RoomBucket[], bucketSec: number): number {
  if (!buckets.length) return 0
  const first = buckets[0].bucket_start
  const raw = Math.floor((ts - first) / bucketSec)
  return Math.max(0, Math.min(buckets.length - 1, raw))
}

function buildMarkAreas(
  buckets: RoomBucket[],
  bucketSec: number,
  segments: RoomSegmentSpan[],
  gaps: RoomGapSpan[],
  selectedFromTime?: number | null,
  width = 1000,
): [MarkAreaPairItem, MarkAreaPairItem][] {
  if (!buckets.length) return []
  const areas: [MarkAreaPairItem, MarkAreaPairItem][] = []
  const firstStart = buckets[0].bucket_start
  const lastEnd = buckets[buckets.length - 1].bucket_start + bucketSec

  segments.forEach((seg, idx) => {
    if (seg.position_unavailable_reason || seg.started_at === null || seg.ended_at === null) return
    if (seg.ended_at <= firstStart || seg.started_at >= lastEnd || seg.started_at >= seg.ended_at) return
    const startIdx = clampBucketIndex(seg.started_at, buckets, bucketSec)
    const endIdx = clampBucketIndex(Math.max(seg.started_at, seg.ended_at - 0.1), buckets, bucketSec)
    areas.push([
      {
        name: seg.file_name,
        xAxis: startIdx,
        itemStyle: { color: idx % 2 === 0 ? 'rgba(59, 130, 246, 0.055)' : 'rgba(16, 185, 129, 0.055)' },
        label: { show: (endIdx - startIdx) * (width - 100) / buckets.length >= 92,
          position: 'insideTop', color: '#94a3b8', fontSize: 10 },
      },
      { xAxis: endIdx },
    ])
  })

  for (const gap of gaps) {
    if (gap.started_at === null) continue
    const endTs = gap.ended_at ?? gap.started_at + bucketSec
    if (endTs < firstStart || gap.started_at > lastEnd) continue
    const startIdx = clampBucketIndex(gap.started_at, buckets, bucketSec)
    const endIdx = clampBucketIndex(endTs, buckets, bucketSec)
    const spanPx = ((endIdx - startIdx + 1) * Math.max(200, width - 100)) / buckets.length
    areas.push([
      {
        name: `缺口(${Math.round(gap.duration_sec)}s)`,
        xAxis: startIdx,
        itemStyle: { color: 'rgba(239, 68, 68, 0.16)' },
        label: { show: spanPx >= 64, position: 'insideTop', color: '#dc2626', fontSize: 10 },
      },
      { xAxis: endIdx },
    ])
  }

  if (typeof selectedFromTime === 'number' && Number.isFinite(selectedFromTime)) {
    const idx = buckets.findIndex((b) => b.bucket_start === selectedFromTime)
    if (idx >= 0) {
      areas.push([
        {
          name: '定位',
          xAxis: idx,
          itemStyle: { color: 'rgba(245, 158, 11, 0.25)' },
          label: { show: true, position: 'top', color: '#b45309', fontSize: 10 },
        },
        { xAxis: idx },
      ])
    }
  }
  return areas
}

export function buildTrendChartOption(input: TrendChartInput): TrendChartOption {
  const { buckets, bucketSec, segments, gaps, seriesSelection, selectedFromTime } = input
  const labels = buckets.map((b) => fmtShortMinute(b.bucket_start))
  const active = new Set<TrendSeriesKey>(seriesSelection.length ? seriesSelection : ['chat', 'diamonds'])

  const series: BuiltSeries[] = []
  if (active.has('chat')) {
    series.push({
      name: '聊天/表情',
      type: 'bar',
      yAxisIndex: 0,
      barMaxWidth: 16,
      itemStyle: { color: '#60a5fa', borderRadius: [4, 4, 0, 0] },
      data: buckets.map((b) => b.chat_count),
    })
  }
  if (active.has('giftCount')) {
    series.push({
      name: '礼物次数',
      type: 'bar',
      yAxisIndex: 0,
      barMaxWidth: 14,
      itemStyle: { color: '#f87171', borderRadius: [4, 4, 0, 0] },
      data: buckets.map((b) => b.gift_count),
    })
  }
  if (active.has('member')) {
    series.push({
      name: '进场人次',
      type: 'line',
      yAxisIndex: 0,
      smooth: true,
      showSymbol: false,
      symbolSize: 5,
      lineStyle: { width: 2, color: '#10b981' },
      itemStyle: { color: '#10b981' },
      data: buckets.map((b) => b.member_count),
    })
  }
  if (active.has('diamonds')) {
    series.push({
      name: '估算钻数',
      type: 'line',
      yAxisIndex: 1,
      smooth: true,
      showSymbol: buckets.length <= 24,
      symbolSize: 5,
      lineStyle: { width: 2.2, color: '#f59e0b' },
      itemStyle: { color: '#f59e0b' },
      areaStyle: { color: 'rgba(245, 158, 11, 0.14)' },
      data: buckets.map((b) => b.gift_diamonds),
    })
  }

  const areas = buildMarkAreas(buckets, bucketSec, segments, gaps, selectedFromTime, input.width)
  if (series.length > 0 && areas.length > 0) {
    series[0].markArea = { silent: true, data: areas }
  }

  return {
    animation: false,
    tooltip: {
      trigger: 'axis',
      backgroundColor: 'rgba(255, 255, 255, 0.96)',
      borderColor: '#e2e8f0',
      borderWidth: 1,
      textStyle: { color: '#1e293b', fontSize: 12 },
      axisPointer: { type: 'shadow', shadowStyle: { color: 'rgba(59, 130, 246, 0.08)' } },
      formatter: (params: unknown) => {
        const list = Array.isArray(params) ? params : []
        const idx = typeof list[0]?.dataIndex === 'number' ? list[0].dataIndex : -1
        const b = buckets[idx]
        if (!b) return ''
        const title = `${fmtShortMinute(b.bucket_start)} ~ ${fmtShortMinute(b.bucket_start + bucketSec)}`
        const lines = [
          `<div style="font-weight:600;margin-bottom:4px;color:#0f172a">${title}</div>`,
          `<div>聊天/表情：<b>${fmtNumber(b.chat_count)}</b> 条</div>`,
          `<div>估算钻数：<b style="color:#d97706">约 ${fmtNumber(b.gift_diamonds)} 钻</b>（${fmtNumber(b.gift_count)} 次）</div>`,
          `<div>进场人次：<b>${fmtNumber(b.member_count)}</b> · 关注/粉丝团：<b>${fmtNumber(b.other_count)}</b></div>`,
        ]
        if (b.peak_room_members !== null) {
          lines.push(`<div style="color:#64748b">进场附带场观峰值：${fmtNumber(b.peak_room_members)}</div>`)
        }
        const bucketEnd = b.bucket_start + bucketSec
        const hitGapSec = gaps.reduce((sum, gap) => {
          if (gap.started_at === null) return sum
          const gEnd = gap.ended_at ?? gap.started_at + bucketSec
          if (gEnd <= b.bucket_start || gap.started_at >= bucketEnd) return sum
          return sum + Math.max(0, Math.round(gap.duration_sec))
        }, 0)
        if (hitGapSec > 0) {
          lines.push(`<div style="color:#dc2626">采集缺口：约 ${fmtNumber(hitGapSec)} 秒（该时段可能有漏收）</div>`)
        }
        lines.push('<div style="color:#3b82f6;font-size:11px;margin-top:4px">点击即可把左侧公屏定位到该时段</div>')
        return lines.join('')
      },
    },
    legend: {
      top: 0,
      left: 'center',
      icon: 'roundRect',
      itemWidth: 10,
      itemHeight: 8,
      textStyle: { fontSize: 11, color: '#64748b' },
    },
    grid: { left: 42, right: 48, top: 34, bottom: 42 },
    xAxis: {
      type: 'category',
      data: labels,
      axisLine: { lineStyle: { color: '#e2e8f0' } },
      axisTick: { show: false },
      axisLabel: { fontSize: 11, color: '#64748b' },
    },
    yAxis: [
      {
        type: 'value',
        name: '互动',
        minInterval: 1,
        nameTextStyle: { color: '#94a3b8', fontSize: 11 },
        axisLabel: { color: '#94a3b8', fontSize: 10 },
        splitLine: { show: true, lineStyle: { color: '#f1f5f9', type: 'dashed' } },
      },
      {
        type: 'value',
        name: '钻数',
        minInterval: 1,
        nameTextStyle: { color: '#d97706', fontSize: 11 },
        axisLabel: { color: '#d97706', fontSize: 10 },
        splitLine: { show: false },
      },
    ],
    dataZoom: [
      { type: 'inside', throttle: 50 },
      {
        type: 'slider',
        height: 16,
        bottom: 6,
        borderColor: 'transparent',
        backgroundColor: '#f1f5f9',
        fillerColor: 'rgba(59, 130, 246, 0.16)',
        handleSize: '80%',
      },
    ],
    series,
  }
}

export function resolveBucketWindowFromClick(
  buckets: RoomBucket[],
  bucketSec: number,
  dataIndex: number,
): ClickedBucketWindow | null {
  if (!Number.isInteger(dataIndex) || dataIndex < 0 || dataIndex >= buckets.length) return null
  const bucket = buckets[dataIndex]
  const fromTime = bucket.bucket_start
  const toTime = fromTime + bucketSec
  return {
    fromTime,
    toTime,
    label: `${fmtShortMinute(fromTime)} ~ ${fmtShortMinute(toTime)}`,
  }
}
