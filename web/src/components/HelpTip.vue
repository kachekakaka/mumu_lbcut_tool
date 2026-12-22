<script setup lang="ts">
withDefaults(
  defineProps<{
    content: string
    placement?: 'top' | 'bottom' | 'left' | 'right'
  }>(),
  { placement: 'top' },
)
</script>

<template>
  <el-tooltip :content="content" :placement="placement" :show-after="150">
    <button type="button" class="help-tip-icon" :aria-label="content" @click.stop.prevent>?</button>
  </el-tooltip>
</template>

<style scoped>
.help-tip-icon {
  display: inline-flex;
  align-items: center;
  justify-content: center;
  width: 16px;
  height: 16px;
  padding: 0;
  margin-left: 4px;
  border: 1px solid var(--el-border-color-darker);
  border-radius: 50%;
  background: transparent;
  color: var(--el-text-color-secondary);
  font-size: 11px;
  font-weight: 600;
  line-height: 1;
  cursor: help;
  vertical-align: middle;
  flex-shrink: 0;
}
.help-tip-icon:hover {
  color: var(--el-color-primary);
  border-color: var(--el-color-primary);
}
</style>
