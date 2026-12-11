import type { RoomBucket, RoomGapSpan, RoomSegmentSpan } from '../api/rooms'
import { fmtNumber, fmtShortMinute } from './formatting'

export type TrendSeriesKey = 'chat' | 'diamonds' | 'giftCount' | 'member'

export interface TrendChartInput {
  buckets: RoomBucket[]
  bucketSec: number
  segments: RoomSegmentSpan[]
  gaps: RoomGapSpan[]
  seriesSelection: TrendSeriesKey[]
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
  barMaxWidth?: number
  itemStyle?: { color: string }
  areaStyle?: { color: string }
  data: number[]
  markArea?: { silent: boolean; data: [MarkAreaPairItem, MarkAreaPairItem][] }
}

export interface TrendChartOption {
  [key: string]: unknown
  animation: boolean
  tooltip: {
    trigger: 'axis'
    axisPointer: { type: 'shadow' }
    formatter: (params: unknown) => string
  }
  legend: { top: 2; left: 'center'; textStyle: { fontSize: 12 } }
  grid: { left: 48; right: 54; top: 48; bottom: 52 }
  xAxis: { type: 'category'; data: string[]; axisLabel: { fontSize: 11 } }
  yAxis: { type: 'value'; name: string; minInterval?: number; splitLine?: { show: boolean } }[]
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
): [MarkAreaPairItem, MarkAreaPairItem][] {
  if (!buckets.length) return []
  const areas: [MarkAreaPairItem, MarkAreaPairItem][] = []
  const firstStart = buckets[0].bucket_start
  const lastEnd = buckets[buckets.length - 1].bucket_start + bucketSec

  segments.forEach((seg, idx) => {
    if (seg.started_at === null || seg.ended_at === null) return
    if (seg.ended_at < firstStart || seg.started_at > lastEnd) return
    const startIdx = clampBucketIndex(seg.started_at, buckets, bucketSec)
    const endIdx = clampBucketIndex(Math.max(seg.started_at, seg.ended_at - 0.1), buckets, bucketSec)
    areas.push([
      {
        name: seg.file_name,
        xAxis: startIdx,
        itemStyle: { color: idx % 2 === 0 ? 'rgba(64, 158, 255, 0.08)' : 'rgba(103, 194, 58, 0.08)' },
        label: { show: true, position: 'insideTop', color: '#606266', fontSize: 10 },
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
    areas.push([
      {
        name: `缺口(${Math.round(gap.duration_sec)}s)`,
        xAxis: startIdx,
        itemStyle: { color: 'rgba(245, 108, 108, 0.22)' },
        label: { show: true, position: 'insideBottom', color: '#c45656', fontSize: 10 },
      },
      { xAxis: endIdx },
    ])
  }

  if (typeof selectedFromTime === 'number' && Number.isFinite(selectedFromTime)) {
    const idx = buckets.findIndex((b) => b.bucket_start === selectedFromTime)
    if (idx >= 0) {
      areas.push([
        {
          name: '当前定位',
          xAxis: idx,
          itemStyle: { color: 'rgba(230, 162, 60, 0.26)' },
          label: { show: true, position: 'top', color: '#b88230', fontSize: 10 },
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
      barMaxWidth: 20,
      itemStyle: { color: '#409eff' },
      data: buckets.map((b) => b.chat_count),
    })
  }
  if (active.has('giftCount')) {
    series.push({
      name: '礼物次数',
      type: 'bar',
      yAxisIndex: 0,
      barMaxWidth: 16,
      itemStyle: { color: '#f56c6c' },
      data: buckets.map((b) => b.gift_count),
    })
  }
  if (active.has('member')) {
    series.push({
      name: '进场人次',
      type: 'line',
      yAxisIndex: 0,
      smooth: true,
      itemStyle: { color: '#67c23a' },
      data: buckets.map((b) => b.member_count),
    })
  }
  if (active.has('diamonds')) {
    series.push({
      name: '估算钻数',
      type: 'line',
      yAxisIndex: 1,
      smooth: true,
      itemStyle: { color: '#e6a23c' },
      areaStyle: { color: 'rgba(230, 162, 60, 0.14)' },
      data: buckets.map((b) => b.gift_diamonds),
    })
  }

  const areas = buildMarkAreas(buckets, bucketSec, segments, gaps, selectedFromTime)
  if (series.length > 0 && areas.length > 0) {
    series[0].markArea = { silent: true, data: areas }
  }

  return {
    animation: false,
    tooltip: {
      trigger: 'axis',
      axisPointer: { type: 'shadow' },
      formatter: (params: unknown) => {
        const list = Array.isArray(params) ? params : []
        const idx = typeof list[0]?.dataIndex === 'number' ? list[0].dataIndex : -1
        const b = buckets[idx]
        if (!b) return ''
        const title = `${fmtShortMinute(b.bucket_start)} ~ ${fmtShortMinute(b.bucket_start + bucketSec)}`
        const lines = [
          `<strong>${title}</strong>`,
          `聊天/表情：${fmtNumber(b.chat_count)} 条`,
          `礼物次数：${fmtNumber(b.gift_count)} 次`,
          `估算钻数：约 ${fmtNumber(b.gift_diamonds)} 钻`,
          `进场人次：${fmtNumber(b.member_count)} 次`,
          `关注/粉丝团：${fmtNumber(b.other_count)} 条`,
        ]
        if (b.peak_room_members !== null) {
          lines.push(`进场附带场观峰值：${fmtNumber(b.peak_room_members)}`)
        }
        lines.push('<span style="color:#909399;font-size:11px">点击该时段可定位下方明细</span>')
        return lines.join('<br/>')
      },
    },
    legend: { top: 2, left: 'center', textStyle: { fontSize: 12 } },
    grid: { left: 48, right: 54, top: 48, bottom: 52 },
    xAxis: { type: 'category', data: labels, axisLabel: { fontSize: 11 } },
    yAxis: [
      { type: 'value', name: '互动条数', minInterval: 1 },
      { type: 'value', name: '估算钻数', minInterval: 1, splitLine: { show: false } },
    ],
    dataZoom: [
      { type: 'inside', throttle: 50 },
      { type: 'slider', height: 20, bottom: 8 },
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
