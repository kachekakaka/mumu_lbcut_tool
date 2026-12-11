<script setup lang="ts">
import { computed } from 'vue'
import type { RankEntry, RankSource, RoomRanksResponse } from '../api/rooms'
import { fmtClock, fmtTime } from '../format'
import { fmtRankDiff, rankDiffRowClass, rankDiffTagType } from '../rooms/formatting'
import { useMobile } from '../mobile'

const props = defineProps<{
  source: RankSource
  data: RoomRanksResponse | null
  selectedSeq: number | null
  loading: boolean
}>()

const emit = defineEmits<{
  'update:source': [source: RankSource]
  'select-seq': [seq: number | null]
  'select-user': [payload: { userKey: string; label: string }]
}>()

const mobile = useMobile()
const timeline = computed(() => props.data?.timeline ?? [])
const currentSeq = computed(() => props.data?.snapshot?.change_seq ?? null)
const latestSeq = computed(() => (timeline.value.length ? timeline.value[timeline.value.length - 1].change_seq : null))
const isViewingHistory = computed(
  () => props.selectedSeq !== null && latestSeq.value !== null && props.selectedSeq !== latestSeq.value,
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

const entries = computed(() => props.data?.snapshot?.entries ?? [])
const thousandOnline = computed(() => entries.value.filter((e) => e.online === true))
const thousandOffline = computed(() => entries.value.filter((e) => e.online !== true))

function scoreText(row: RankEntry): string {
  return row.exactly_score || row.score || row.score_description || '—'
}

function clickUser(row: RankEntry) {
  if (!row.user_key) return
  emit('select-user', {
    userKey: row.user_key,
    label: row.nickname || (row.hidden ? '神秘人' : row.uid || '观众'),
  })
}

function rowHighlightClass({ row }: { row: RankEntry }): string {
  return rankDiffRowClass(row.diff_status)
}
</script>

<template>
  <el-card shadow="never" class="room-section-card">
    <div class="section-head rank-head">
      <div class="rank-tabs">
        <el-radio-group
          :model-value="source"
          size="small"
          @update:model-value="$emit('update:source', $event as RankSource)"
        >
          <el-radio-button value="thousand">千钻排行</el-radio-button>
          <el-radio-button value="audience34">34 榜单</el-radio-button>
        </el-radio-group>
        <span v-if="data?.latest_checked_at" class="muted">
          最近拉取 {{ fmtTime(data.latest_checked_at) }}
        </span>
      </div>

      <div v-if="timeline.length" class="rank-stepper">
        <el-button size="small" :disabled="currentIdx <= 0 || loading" @click="stepVersion(-1)">上一版</el-button>
        <el-select
          :model-value="currentSeq ?? undefined"
          size="small"
          class="rank-seq-select"
          @update:model-value="handleSeqChange"
        >
          <el-option
            v-for="item in timeline"
            :key="item.change_seq"
            :value="item.change_seq"
            :label="`#${item.change_seq} ${fmtClock(item.observed_at)}（${item.entry_count}人${item.added_count ? ` +${item.added_count}新` : ''}${item.moved_count ? ` ${item.moved_count}变动` : ''}${item.capture_phase === 'after_end' ? ' · 终版' : ''}）`"
          />
        </el-select>
        <el-button size="small" :disabled="currentIdx < 0 || currentIdx >= timeline.length - 1 || loading" @click="stepVersion(1)">下一版</el-button>
        <el-button v-if="isViewingHistory" size="small" type="primary" plain @click="$emit('select-seq', null)">回最新</el-button>
      </div>
    </div>

    <div v-if="isViewingHistory" class="rank-history-banner">
      正在回看第 #{{ currentSeq }} 版历史快照（共 {{ timeline.length }} 次变动，自动刷新不会强制跳走）
    </div>

    <div v-if="loading && !data" class="muted" style="padding: 16px 0">榜单加载中…</div>
    <div v-else-if="!data?.snapshot || !entries.length" class="muted" style="padding: 16px 0">
      暂无{{ source === 'thousand' ? '千钻排行' : '34 榜单' }}数据
    </div>

    <template v-else-if="source === 'thousand'">
      <div class="rank-group-summary muted">
        共 {{ entries.length }} 人：在线 {{ thousandOnline.length }} 人 / 离线 {{ thousandOffline.length }} 人
        <span v-if="data.snapshot.observed_at"> · 快照时间 {{ fmtTime(data.snapshot.observed_at) }}</span>
      </div>
      <div class="rank-split">
        <div>
          <h5 class="rank-sub-title">在线（{{ thousandOnline.length }}）</h5>
          <el-table :data="thousandOnline" :row-class-name="rowHighlightClass" size="small" max-height="360" empty-text="当前无在线千钻用户">
            <el-table-column prop="rank" label="#" :width="mobile ? 38 : 48" />
            <el-table-column label="观众" :min-width="mobile ? 92 : 120" show-overflow-tooltip>
              <template #default="{ row }">
                <button v-if="row.user_key" type="button" class="user-filter-link" @click="clickUser(row)">
                  {{ row.nickname || (row.hidden ? '神秘人' : row.uid || '未知') }}
                </button>
                <span v-else>{{ row.nickname || (row.hidden ? '神秘人' : '未知') }}</span>
                <el-tag v-if="row.online_changed" size="small" type="success" class="gap-left">上线</el-tag>
              </template>
            </el-table-column>
            <el-table-column label="分值" :width="mobile ? 72 : 90">
              <template #default="{ row }">{{ scoreText(row) }}</template>
            </el-table-column>
            <el-table-column label="变化" :min-width="mobile ? 88 : 105">
              <template #default="{ row }">
                <el-tag v-if="row.diff_status !== 'same' || row.score_changed" :type="rankDiffTagType(row.diff_status)" size="small">
                  {{ fmtRankDiff(row) }}
                </el-tag>
                <span v-else class="muted">—</span>
              </template>
            </el-table-column>
          </el-table>
        </div>

        <div>
          <h5 class="rank-sub-title">离线（{{ thousandOffline.length }}）</h5>
          <el-table :data="thousandOffline" :row-class-name="rowHighlightClass" size="small" max-height="360" empty-text="当前无离线千钻用户">
            <el-table-column prop="rank" label="#" :width="mobile ? 38 : 48" />
            <el-table-column label="观众" :min-width="mobile ? 92 : 120" show-overflow-tooltip>
              <template #default="{ row }">
                <button v-if="row.user_key" type="button" class="user-filter-link" @click="clickUser(row)">
                  {{ row.nickname || (row.hidden ? '神秘人' : row.uid || '未知') }}
                </button>
                <span v-else>{{ row.nickname || (row.hidden ? '神秘人' : '未知') }}</span>
                <el-tag v-if="row.online_changed" size="small" type="info" class="gap-left">转离线</el-tag>
              </template>
            </el-table-column>
            <el-table-column label="分值" :width="mobile ? 72 : 90">
              <template #default="{ row }">{{ scoreText(row) }}</template>
            </el-table-column>
            <el-table-column label="变化" :min-width="mobile ? 88 : 105">
              <template #default="{ row }">
                <el-tag v-if="row.diff_status !== 'same' || row.score_changed" :type="rankDiffTagType(row.diff_status)" size="small">
                  {{ fmtRankDiff(row) }}
                </el-tag>
                <span v-else class="muted">—</span>
              </template>
            </el-table-column>
          </el-table>
        </div>
      </div>
    </template>

    <template v-else>
      <div class="rank-group-summary muted">
        已记录 {{ entries.length }} 条
        <span v-if="data.snapshot.platform_total">（平台总计 {{ data.snapshot.platform_total }}）</span>
        <span v-if="data.snapshot.has_more"> · 仍有更多未返回</span>
        <span v-if="data.snapshot.observed_at"> · 快照时间 {{ fmtTime(data.snapshot.observed_at) }}</span>
      </div>
      <el-table :data="entries" :row-class-name="rowHighlightClass" size="small" max-height="420" empty-text="暂无 34 榜单数据">
        <el-table-column prop="rank" label="#" :width="mobile ? 38 : 54" />
        <el-table-column label="观众" :min-width="mobile ? 94 : 130" show-overflow-tooltip>
          <template #default="{ row }">
            <button v-if="row.user_key" type="button" class="user-filter-link" @click="clickUser(row)">
              {{ row.nickname || (row.hidden ? '神秘人' : row.uid || '未知') }}
            </button>
            <span v-else>{{ row.nickname || (row.hidden ? '神秘人' : '未知') }}</span>
            <el-tag v-if="row.hidden" size="small" type="info" class="gap-left">隐藏</el-tag>
          </template>
        </el-table-column>
        <el-table-column label="分值" :width="mobile ? 72 : 100">
          <template #default="{ row }">{{ scoreText(row) }}</template>
        </el-table-column>
        <el-table-column label="变化" :min-width="mobile ? 88 : 115">
          <template #default="{ row }">
            <el-tag v-if="row.diff_status !== 'same' || row.score_changed" :type="rankDiffTagType(row.diff_status)" size="small">
              {{ fmtRankDiff(row) }}
            </el-tag>
            <span v-else class="muted">—</span>
          </template>
        </el-table-column>
        <el-table-column v-if="!mobile" prop="gap_description" label="差距说明" min-width="120" show-overflow-tooltip>
          <template #default="{ row }">{{ row.gap_description || '—' }}</template>
        </el-table-column>
      </el-table>
    </template>
  </el-card>
</template>
