<script setup lang="ts">
import { computed, ref, watch } from 'vue'
import {
  roomsApi,
  type CrossSessionVisitor,
  type VisitorAppearance,
  type VisitorScope,
} from '../api/rooms'
import { fmtTime } from '../format'
import { errorText } from '../poller'
import { fmtNumber } from '../rooms/formatting'

export interface TargetOption {
  id: string
  nickname: string | null
  raw: string
}

const model = defineModel<boolean>({ required: true })

const props = defineProps<{
  targets?: TargetOption[]
  initialUser?: { userKey: string; label: string } | null
  mobile?: boolean
}>()

const emit = defineEmits<{
  jump: [payload: { targetId: string; roomId: string; userKey: string; label: string }]
  'jump-pk': [payload: { targetId: string; roomId: string; battleId: string; peerAnchorId: string | null }]
}>()

const queryText = ref('')
const filterTargetId = ref<string | undefined>(undefined)
const filterYear = ref<number | undefined>(undefined)
const searchScope = ref<VisitorScope>('room')
const appearanceScope = ref<VisitorScope>('all')
const availableYears = ref<number[]>([])

const searchLoading = ref(false)
const searchError = ref('')
const hasSearched = ref(false)
const results = ref<CrossSessionVisitor[]>([])
const totalResults = ref(0)

const activeUserKey = ref<string | null>(null)
const activeUserLabel = ref('')
const appearancesLoading = ref(false)
const appearancesError = ref('')
const activeProfile = ref<CrossSessionVisitor | null>(null)
const appearances = ref<VisitorAppearance[]>([])
const appearancesTotal = ref(0)

let searchGen = 0
let appearanceGen = 0

const inAppearanceView = computed(() => activeUserKey.value !== null)

function visitorTitle(v: CrossSessionVisitor | null, fallback = '未知观众'): string {
  if (!v) return fallback
  return v.latest_nickname || v.latest_display_name || v.uid || v.sec_uid || fallback
}

function appearanceLevels(a: VisitorAppearance): string {
  const parts: string[] = []
  if (a.fans_club_level) parts.push(`粉丝团 ${a.fans_club_level}级`)
  if (a.pay_grade_level) parts.push(`荣耀 ${a.pay_grade_level}级`)
  return parts.join(' · ')
}

async function runSearch() {
  const q = queryText.value.trim()
  if (!q) {
    results.value = []
    totalResults.value = 0
    hasSearched.value = false
    searchError.value = ''
    return
  }
  const gen = ++searchGen
  searchLoading.value = true
  searchError.value = ''
  try {
    const res = await roomsApi.searchVisitors({
      q,
      target_id: filterTargetId.value || undefined,
      year: typeof filterYear.value === 'number' ? filterYear.value : undefined,
      scope: searchScope.value,
      limit: 50,
      offset: 0,
    })
    if (gen !== searchGen) return
    results.value = res.items
    totalResults.value = res.total
    if (res.available_years.join(',') !== availableYears.value.join(',')) {
      availableYears.value = res.available_years
    }
    hasSearched.value = true
  } catch (err) {
    if (gen === searchGen) searchError.value = errorText(err)
  } finally {
    if (gen === searchGen) searchLoading.value = false
  }
}

async function loadAppearances(userKey: string, label = '') {
  activeUserKey.value = userKey
  activeUserLabel.value = label
  const gen = ++appearanceGen
  appearancesLoading.value = true
  appearancesError.value = ''
  try {
    const res = await roomsApi.visitorAppearances({
      user_key: userKey,
      target_id: filterTargetId.value || undefined,
      year: typeof filterYear.value === 'number' ? filterYear.value : undefined,
      scope: appearanceScope.value,
      limit: 100,
      offset: 0,
    })
    if (gen !== appearanceGen) return
    activeProfile.value = res.profile
    appearances.value = res.items
    appearancesTotal.value = res.total
    if (res.available_years.length && res.available_years.join(',') !== availableYears.value.join(',')) {
      availableYears.value = res.available_years
    }
  } catch (err) {
    if (gen === appearanceGen) appearancesError.value = errorText(err)
  } finally {
    if (gen === appearanceGen) appearancesLoading.value = false
  }
}

function selectPerson(person: CrossSessionVisitor) {
  if (!person.user_key) return
  void loadAppearances(person.user_key, visitorTitle(person))
}

function backToSearch() {
  activeUserKey.value = null
  activeUserLabel.value = ''
  activeProfile.value = null
  appearances.value = []
  appearancesTotal.value = 0
  appearancesError.value = ''
}

function jumpToAppearance(item: VisitorAppearance) {
  if (item.appearance_kind === 'pk_external' && item.battle_id) {
    model.value = false
    emit('jump-pk', {
      targetId: item.target_id,
      roomId: item.room_id,
      battleId: item.battle_id,
      peerAnchorId: item.peer_anchor_id ?? null,
    })
    return
  }
  const key = item.user_key || activeUserKey.value
  if (!key) return
  const label = item.nickname || item.display_name || visitorTitle(activeProfile.value, activeUserLabel.value)
  model.value = false
  emit('jump', {
    targetId: item.target_id,
    roomId: item.room_id,
    userKey: key,
    label,
  })
}

watch(
  () => [model.value, props.initialUser?.userKey] as const,
  ([open]) => {
    if (!open) return
    if (props.initialUser?.userKey) {
      filterTargetId.value = undefined
      filterYear.value = undefined
      appearanceScope.value = 'all'
      void loadAppearances(props.initialUser.userKey, props.initialUser.label)
    } else {
      backToSearch()
    }
  },
  { immediate: true },
)

watch([filterTargetId, filterYear, searchScope, appearanceScope], () => {
  if (!model.value) return
  if (activeUserKey.value) {
    void loadAppearances(activeUserKey.value, activeUserLabel.value)
  } else if (queryText.value.trim()) {
    void runSearch()
  }
})
</script>

<template>
  <el-drawer
    v-model="model"
    :title="inAppearanceView ? '观众历史出场记录' : '跨场搜观众'"
    direction="rtl"
    :size="mobile ? '95%' : '460px'"
  >
    <div class="vs-body">
      <div class="vs-filters">
        <div v-if="!inAppearanceView" class="vs-search-row">
          <el-input
            v-model="queryText"
            placeholder="输入昵称、曾用名、UID 或 sec_uid…"
            clearable
            size="small"
            @keyup.enter="runSearch"
            @clear="runSearch"
          />
          <el-button type="primary" size="small" :loading="searchLoading" @click="runSearch">搜索</el-button>
        </div>

        <div class="vs-filter-selects">
          <el-select v-model="filterTargetId" size="small" clearable placeholder="全部主播" class="vs-select">
            <el-option
              v-for="t in targets ?? []"
              :key="t.id"
              :value="t.id"
              :label="t.nickname || t.raw || t.id"
            />
          </el-select>
          <el-select v-model="filterYear" size="small" clearable placeholder="全部年份" class="vs-select-year">
            <el-option v-for="y in availableYears" :key="y" :value="y" :label="`${y} 年`" />
          </el-select>
        </div>

        <div v-if="!inAppearanceView" class="vs-scope-pills">
          <button
            type="button"
            class="mini-pill"
            :class="{ active: searchScope === 'room' }"
            @click="searchScope = 'room'"
          >
            仅本房观众（默认）
          </button>
          <button
            type="button"
            class="mini-pill"
            :class="{ active: searchScope === 'all' }"
            @click="searchScope = 'all'"
          >
            全部（含纯外房）
          </button>
          <button
            type="button"
            class="mini-pill"
            :class="{ active: searchScope === 'pk_external' }"
            @click="searchScope = 'pk_external'"
          >
            仅外房 PK
          </button>
        </div>
        <div v-else class="vs-scope-pills">
          <button
            type="button"
            class="mini-pill"
            :class="{ active: appearanceScope === 'all' }"
            @click="appearanceScope = 'all'"
          >
            全部记录
          </button>
          <button
            type="button"
            class="mini-pill"
            :class="{ active: appearanceScope === 'room' }"
            @click="appearanceScope = 'room'"
          >
            仅本房
          </button>
          <button
            type="button"
            class="mini-pill"
            :class="{ active: appearanceScope === 'pk_external' }"
            @click="appearanceScope = 'pk_external'"
          >
            仅外房 PK
          </button>
        </div>
      </div>

      <!-- 模式 A：单个观众历史出场详情 -->
      <template v-if="inAppearanceView">
        <div class="vs-nav-row">
          <el-button size="small" link type="primary" @click="backToSearch">← 返回跨场搜索</el-button>
          <span class="muted">共 {{ appearancesTotal }} 条记录</span>
        </div>

        <el-alert v-if="appearancesError" type="error" :title="appearancesError" :closable="false" show-icon />

        <div v-if="activeProfile" class="vs-profile-card">
          <div class="vs-card-head">
            <strong>{{ visitorTitle(activeProfile, activeUserLabel) }}</strong>
            <el-tag size="small" type="primary" effect="light">本房 {{ activeProfile.session_count }} 场</el-tag>
            <el-tag v-if="activeProfile.external_pk_count" size="small" type="danger" effect="light">
              外房 PK {{ activeProfile.external_pk_count }} 次
            </el-tag>
            <el-tag v-if="activeProfile.pay_grade_level" size="small" type="warning" effect="light">
              荣耀 {{ activeProfile.pay_grade_level }} 级
            </el-tag>
          </div>
          <div v-if="activeProfile.aliases.length" class="vs-aliases muted">
            曾用名：{{ activeProfile.aliases.join(' / ') }}
          </div>
          <div class="vs-id-line muted">
            <span v-if="activeProfile.uid">UID {{ activeProfile.uid }}</span>
            <span v-if="activeProfile.sec_uid">sec_uid {{ activeProfile.sec_uid }}</span>
          </div>
          <div class="vs-id-line muted">
            <span>首次 {{ fmtTime(activeProfile.first_seen_at) }}</span>
            <span>最近 {{ fmtTime(activeProfile.last_seen_at) }}</span>
          </div>
        </div>
        <div v-else-if="!appearancesLoading && activeUserLabel" class="vs-profile-card">
          <div class="vs-card-head">
            <strong>{{ activeUserLabel }}</strong>
          </div>
          <div class="muted">自然年观众索引库中暂未收录该观众的已封口历史场次。</div>
        </div>

        <div class="vs-list" v-loading="appearancesLoading">
          <div v-if="!appearancesLoading && !appearances.length" class="vs-empty muted">
            当前筛选条件下暂无已封口历史出场记录
          </div>
          <button
            v-for="(item, idx) in appearances"
            :key="`${item.appearance_kind ?? 'room'}:${item.target_id}:${item.room_id}:${item.battle_id ?? ''}:${item.peer_anchor_id ?? idx}`"
            type="button"
            class="vs-appearance-row"
            :class="{ 'is-pk-external': item.appearance_kind === 'pk_external' }"
            @click="jumpToAppearance(item)"
          >
            <template v-if="item.appearance_kind === 'pk_external'">
              <div class="vs-app-top">
                <span class="vs-anchor-wrap">
                  <el-tag size="small" type="danger" effect="light">外房 PK</el-tag>
                  <span class="vs-anchor">{{ item.peer_anchor_nickname || item.peer_anchor_id || '对方主播' }}</span>
                  <span v-if="item.mode_label" class="muted">· {{ item.mode_label }}</span>
                </span>
                <span class="muted">{{ fmtTime(item.observed_at ?? item.started_at) }}</span>
              </div>
              <div class="vs-app-mid">
                <span>当场名：{{ item.display_name || item.nickname || '—' }}</span>
                <span v-if="item.rank_position" class="muted"> · 榜 #{{ item.rank_position }}</span>
                <span v-if="item.score_value != null" class="muted"> · {{ fmtNumber(item.score_value) }} 分</span>
                <span v-if="item.pay_grade_level" class="muted"> · 荣耀 {{ item.pay_grade_level }}级</span>
              </div>
              <div class="vs-app-foot muted">
                <span>捕获自 {{ item.anchor_nickname || item.target_id }}（房号 {{ item.room_id }}）</span>
                <span class="vs-jump-hint">进入看 PK 战局 →</span>
              </div>
            </template>
            <template v-else>
              <div class="vs-app-top">
                <span class="vs-anchor">{{ item.anchor_nickname || item.target_id }}</span>
                <span class="muted">{{ fmtTime(item.started_at) }}</span>
              </div>
              <div class="vs-app-mid">
                <span>当场名：{{ item.display_name || item.nickname || '—' }}</span>
                <span v-if="item.nickname && item.display_name && item.nickname !== item.display_name" class="muted">
                  （{{ item.nickname }}）
                </span>
                <span v-if="appearanceLevels(item)" class="muted"> · {{ appearanceLevels(item) }}</span>
              </div>
              <div class="vs-app-foot muted">
                <span>房号 {{ item.room_id }}</span>
                <span class="vs-jump-hint">进入该场并筛选 TA →</span>
              </div>
            </template>
          </button>
        </div>
      </template>

      <!-- 模式 B：跨场搜索结果列表 -->
      <template v-else>
        <el-alert v-if="searchError" type="error" :title="searchError" :closable="false" show-icon />
        <p class="muted vs-tip">
          仅检索已封口场次中带稳定账号标识（UID / sec_uid）的观众，默认仅搜本房观众；可切换范围查看外房 PK 贡献者。
        </p>

        <div class="vs-list" v-loading="searchLoading">
          <div v-if="!hasSearched" class="vs-empty muted">
            输入昵称、曾用名或账号标识后按回车搜索
          </div>
          <div v-else-if="!results.length && !searchLoading" class="vs-empty muted">
            未找到匹配的跨场观众记录
          </div>
          <button
            v-for="person in results"
            :key="person.user_key || `${person.uid}-${person.sec_uid}`"
            type="button"
            class="vs-person-card"
            @click="selectPerson(person)"
          >
            <div class="vs-card-head">
              <strong>{{ visitorTitle(person) }}</strong>
              <el-tag v-if="person.session_count > 0 || !person.external_pk_count" size="small" type="primary" effect="light">
                本房 {{ person.session_count }} 场
              </el-tag>
              <el-tag v-if="person.external_pk_count" size="small" type="danger" effect="light">
                外房 PK {{ person.external_pk_count }} 次
              </el-tag>
              <el-tag v-if="person.pay_grade_level" size="small" type="warning" effect="light">
                荣耀 {{ person.pay_grade_level }} 级
              </el-tag>
            </div>
            <div v-if="person.aliases.length" class="vs-aliases muted">
              曾用名：{{ person.aliases.join(' / ') }}
            </div>
            <div class="vs-id-line muted">
              <span v-if="person.uid">UID {{ person.uid }}</span>
              <span>最近 {{ fmtTime(person.last_seen_at) }}</span>
            </div>
          </button>
        </div>
      </template>
    </div>
  </el-drawer>
</template>

<style scoped>
.vs-body {
  display: flex;
  flex-direction: column;
  gap: 12px;
}
.vs-filters {
  display: flex;
  flex-direction: column;
  gap: 8px;
}
.vs-search-row,
.vs-filter-selects,
.vs-nav-row {
  display: flex;
  align-items: center;
  gap: 8px;
}
.vs-nav-row {
  justify-content: space-between;
}
.vs-select {
  flex: 1;
}
.vs-select-year {
  width: 112px;
}
.vs-scope-pills {
  display: flex;
  flex-wrap: wrap;
  gap: 6px;
}
.vs-anchor-wrap {
  display: inline-flex;
  align-items: center;
  gap: 6px;
  min-width: 0;
}
.vs-appearance-row.is-pk-external {
  border-left: 3px solid #e11d48;
}
.vs-tip {
  margin: 0;
  font-size: 12px;
}
.vs-profile-card {
  padding: 10px 12px;
  border: 1px solid var(--el-border-color-light);
  border-radius: 8px;
  background: var(--el-fill-color-lighter);
  display: flex;
  flex-direction: column;
  gap: 4px;
}
.vs-list {
  display: flex;
  flex-direction: column;
  gap: 8px;
  min-height: 80px;
}
.vs-person-card,
.vs-appearance-row {
  width: 100%;
  text-align: left;
  padding: 10px 12px;
  border: 1px solid var(--el-border-color-light);
  border-radius: 8px;
  background: var(--el-bg-color);
  cursor: pointer;
  display: flex;
  flex-direction: column;
  gap: 4px;
  transition: border-color 0.15s;
}
.vs-person-card:hover,
.vs-appearance-row:hover {
  border-color: var(--el-color-primary);
}
.vs-card-head,
.vs-app-top,
.vs-app-foot,
.vs-id-line {
  display: flex;
  align-items: center;
  flex-wrap: wrap;
  gap: 8px;
  font-size: 13px;
}
.vs-app-top,
.vs-app-foot {
  justify-content: space-between;
}
.vs-anchor {
  font-weight: 600;
}
.vs-aliases,
.vs-app-mid {
  font-size: 12px;
  overflow-wrap: anywhere;
}
.vs-jump-hint {
  color: var(--el-color-primary);
}
.vs-empty {
  padding: 24px 12px;
  text-align: center;
  font-size: 13px;
}
</style>
