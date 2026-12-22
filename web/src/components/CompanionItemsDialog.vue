<script setup lang="ts">
import { computed, ref, watch } from 'vue'
import {
  COMPANION_ITEM_META,
  cloneCompanionItems,
  companionItemsAnyEnabled,
  type CompanionItems,
} from '../api/companion'
import type { Target } from '../api/types'
import HelpTip from './HelpTip.vue'

const model = defineModel<boolean>({ required: true })
const props = defineProps<{
  target: Target | null
  writable: boolean
  busy: boolean
}>()
const emit = defineEmits<{
  save: [payload: { target: Target; override: CompanionItems | null }]
}>()

const mode = ref<'global' | 'custom'>('global')
const draft = ref<CompanionItems>(cloneCompanionItems())

const chatMeta = COMPANION_ITEM_META.filter((i) => i.group === 'chat')
const rankMeta = COMPANION_ITEM_META.filter((i) => i.group === 'rank')
const visitorMeta = COMPANION_ITEM_META.filter((i) => i.group === 'visitor')

const displayName = computed(() => props.target?.nickname || props.target?.raw || '')
const effectivePreview = computed<CompanionItems>(() =>
  mode.value === 'custom'
    ? draft.value
    : cloneCompanionItems(props.target?.effective_companion_items),
)
const anyEnabled = computed(() => mode.value === 'global' || companionItemsAnyEnabled(draft.value))

function selectAll() {
  if (!props.writable) return
  mode.value = 'custom'
  draft.value = cloneCompanionItems()
}

function selectGuestOnly() {
  if (!props.writable) return
  mode.value = 'custom'
  draft.value = {
    ...cloneCompanionItems(),
    gift: false,
    rank_thousand: false,
  }
}

function syncFromTarget() {
  const t = props.target
  if (!t) return
  if (t.companion_items_override) {
    mode.value = 'custom'
    draft.value = cloneCompanionItems(t.companion_items_override)
  } else {
    mode.value = 'global'
    draft.value = cloneCompanionItems(t.effective_companion_items)
  }
}

watch(
  () => [model.value, props.target?.id, props.target?.companion_items_override],
  ([open]) => {
    if (open) syncFromTarget()
  },
  { immediate: true },
)

function submit() {
  if (!props.target || !props.writable || !anyEnabled.value) return
  emit('save', {
    target: props.target,
    override: mode.value === 'global' ? null : cloneCompanionItems(draft.value),
  })
  model.value = false
}
</script>

<template>
  <el-dialog v-model="model" :title="`伴随采集项设置 · ${displayName}`" width="min(620px, 95vw)">
    <div v-if="target">
      <div class="mode-row">
        <div class="mode-left">
          <el-radio-group v-model="mode" size="small" :disabled="!writable">
            <el-radio-button value="global">跟随全局默认</el-radio-button>
            <el-radio-button value="custom">为此主播自定义</el-radio-button>
          </el-radio-group>
          <HelpTip content="保存后对当前正在播的场次立即生效；若切换礼物或完全开关 WS，伴随连接会平滑重连一次并记录短暂缺口，不影响录像。仅标「需登录」两项需要凭据，缺凭据自动降级纯游客。" />
        </div>
        <div class="quick-actions">
          <el-button size="small" :disabled="!writable" @click="selectAll">全选</el-button>
          <el-button size="small" :disabled="!writable" @click="selectGuestOnly">仅纯游客</el-button>
        </div>
      </div>

      <div class="item-group" :class="{ readonly: mode === 'global' }">
        <div class="item-group-title">公屏互动（写入 messages.jsonl）</div>
        <div class="item-checks">
          <el-tooltip v-for="item in chatMeta" :key="item.key" :content="item.hint" placement="top">
            <el-checkbox
              :model-value="mode === 'custom' ? draft[item.key] : effectivePreview[item.key]"
              :disabled="!writable || mode === 'global'"
              @update:model-value="(v: unknown) => (draft[item.key] = Boolean(v))"
            >
              {{ item.label }}
              <el-tag v-if="item.needsLogin" size="small" type="warning" effect="plain" class="login-pill">需登录</el-tag>
            </el-checkbox>
          </el-tooltip>
        </div>
      </div>

      <div class="item-group" :class="{ readonly: mode === 'global' }">
        <div class="item-group-title">HTTP 榜单（按人员名单变化留快照）</div>
        <div class="item-checks">
          <el-tooltip v-for="item in rankMeta" :key="item.key" :content="item.hint" placement="top">
            <el-checkbox
              :model-value="mode === 'custom' ? draft[item.key] : effectivePreview[item.key]"
              :disabled="!writable || mode === 'global'"
              @update:model-value="(v: unknown) => (draft[item.key] = Boolean(v))"
            >
              {{ item.label }}
              <el-tag v-if="item.needsLogin" size="small" type="warning" effect="plain" class="login-pill">需登录</el-tag>
            </el-checkbox>
          </el-tooltip>
        </div>
      </div>

      <div class="item-group" :class="{ readonly: mode === 'global' }">
        <div class="item-group-title">观众档案补充</div>
        <div class="item-checks">
          <el-tooltip v-for="item in visitorMeta" :key="item.key" :content="item.hint" placement="top">
            <el-checkbox
              :model-value="mode === 'custom' ? draft[item.key] : effectivePreview[item.key]"
              :disabled="!writable || mode === 'global'"
              @update:model-value="(v: unknown) => (draft[item.key] = Boolean(v))"
            >
              {{ item.label }}
            </el-checkbox>
          </el-tooltip>
        </div>
      </div>

      <el-alert
        v-if="!anyEnabled"
        type="warning"
        :closable="false"
        show-icon
        title="至少保留一项采集内容；如无需伴随采集，请直接关闭该主播的伴随总开关。"
      />
    </div>

    <template #footer>
      <el-button size="small" @click="model = false">取消</el-button>
      <el-button
        type="primary"
        size="small"
        :loading="busy"
        :disabled="!writable || !anyEnabled"
        @click="submit"
      >
        保存设置
      </el-button>
    </template>
  </el-dialog>
</template>

<style scoped>
.mode-row {
  display: flex;
  flex-wrap: wrap;
  align-items: center;
  justify-content: space-between;
  gap: 8px;
  margin-bottom: 10px;
}
.mode-left {
  display: inline-flex;
  align-items: center;
  gap: 4px;
}
.quick-actions {
  display: inline-flex;
  align-items: center;
  gap: 6px;
}
.item-group {
  margin-bottom: 10px;
  padding: 8px 10px;
  border: 1px solid var(--el-border-color-lighter);
  border-radius: 6px;
}
.item-group.readonly {
  opacity: 0.78;
}
.item-group-title {
  font-size: 12px;
  color: var(--el-text-color-secondary);
  margin-bottom: 6px;
}
.item-checks {
  display: flex;
  flex-wrap: wrap;
  gap: 8px 14px;
}
.login-pill {
  margin-left: 4px;
}
</style>
