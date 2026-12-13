<script setup lang="ts">
import { onBeforeUnmount, onMounted, ref, watch } from 'vue'
import * as echarts from 'echarts/core'
import { BarChart, LineChart } from 'echarts/charts'
import {
  DataZoomComponent,
  GridComponent,
  LegendComponent,
  MarkAreaComponent,
  TooltipComponent,
} from 'echarts/components'
import { CanvasRenderer } from 'echarts/renderers'
import type { RoomBucket, RoomGapSpan, RoomSegmentSpan } from '../api/rooms'
import {
  buildTrendChartOption,
  resolveBucketWindowFromClick,
  type ClickedBucketWindow,
  type TrendSeriesKey,
} from '../rooms/chartOption'

echarts.use([
  BarChart,
  LineChart,
  GridComponent,
  TooltipComponent,
  LegendComponent,
  DataZoomComponent,
  MarkAreaComponent,
  CanvasRenderer,
])

const props = defineProps<{
  buckets: RoomBucket[]
  bucketSec: number
  segments: RoomSegmentSpan[]
  gaps: RoomGapSpan[]
  seriesSelection: TrendSeriesKey[]
  selectedFromTime?: number | null
}>()

const emit = defineEmits<{
  'select-bucket': [window: ClickedBucketWindow]
}>()

const container = ref<HTMLDivElement | null>(null)
let chart: echarts.ECharts | null = null
let resizeObserver: ResizeObserver | null = null

function renderChart() {
  if (!chart) return
  if (!props.buckets.length) {
    chart.clear()
    return
  }
  const option = buildTrendChartOption({
    width: chart.getWidth(),
    buckets: props.buckets,
    bucketSec: props.bucketSec,
    segments: props.segments,
    gaps: props.gaps,
    seriesSelection: props.seriesSelection,
    selectedFromTime: props.selectedFromTime,
  })
  chart.setOption(option, { notMerge: true })
}

function handleBucketIndex(dataIndex: number) {
  const win = resolveBucketWindowFromClick(props.buckets, props.bucketSec, dataIndex)
  if (win) emit('select-bucket', win)
}

onMounted(() => {
  if (!container.value) return
  chart = echarts.init(container.value)
  chart.on('click', (params: { dataIndex?: number }) => {
    if (typeof params.dataIndex === 'number') {
      handleBucketIndex(params.dataIndex)
    }
  })
  chart.getZr().on('click', (event: { target?: unknown; offsetX: number; offsetY: number }) => {
    if (event.target || !chart || !props.buckets.length) return
    const point: [number, number] = [event.offsetX, event.offsetY]
    if (!chart.containPixel('grid', point)) return
    const coord = chart.convertFromPixel({ seriesIndex: 0 }, point)
    if (Array.isArray(coord) && typeof coord[0] === 'number') {
      handleBucketIndex(Math.round(coord[0]))
    }
  })
  renderChart()
  if (typeof ResizeObserver !== 'undefined') {
    resizeObserver = new ResizeObserver(() => {
      chart?.resize()
      renderChart()
    })
    resizeObserver.observe(container.value)
  }
})

watch(
  () => [props.buckets, props.bucketSec, props.segments, props.gaps, props.seriesSelection, props.selectedFromTime],
  () => renderChart(),
  { deep: true },
)

onBeforeUnmount(() => {
  resizeObserver?.disconnect()
  resizeObserver = null
  chart?.dispose()
  chart = null
})
</script>

<template>
  <div class="trend-chart-wrap">
    <div v-if="!buckets.length" class="empty-chart muted">暂无互动时间轴数据</div>
    <div v-show="buckets.length" ref="container" class="trend-chart-canvas" />
  </div>
</template>
