<script setup lang="ts">
import { computed, ref } from 'vue'
import {
  BILI_CATEGORY_BY_ID,
  filterBiliCategoryGroups,
  formatBiliCategory,
  parseBiliCategoryId,
} from '../bilibiliCategories'

const props = withDefaults(defineProps<{
  modelValue?: number
  disabled?: boolean
  placeholder?: string
}>(), {
  placeholder: '搜索中文分区名、大类或直接输入数字编号（1～65535）',
})
const emit = defineEmits<{ 'update:modelValue': [value: number | undefined] }>()

const query = ref('')
const filteredGroups = computed(() => filterBiliCategoryGroups(query.value))

const customOptions = computed(() => {
  const ids: number[] = []
  const current = parseBiliCategoryId(props.modelValue)
  if (current !== undefined && !BILI_CATEGORY_BY_ID.has(current)) {
    ids.push(current)
  }
  const typed = parseBiliCategoryId(query.value)
  if (typed !== undefined && !BILI_CATEGORY_BY_ID.has(typed) && !ids.includes(typed)) {
    ids.push(typed)
  }
  return ids
})

function onFilter(input: string) {
  query.value = input
}

function onVisibleChange(visible: boolean) {
  if (!visible) query.value = ''
}

function onUpdate(val: unknown) {
  const parsed = parseBiliCategoryId(val)
  emit('update:modelValue', parsed)
}
</script>

<template>
  <el-select
    :model-value="modelValue"
    :disabled="disabled"
    :placeholder="placeholder"
    filterable
    :filter-method="onFilter"
    class="bili-category-select"
    @update:model-value="onUpdate"
    @visible-change="onVisibleChange"
  >
    <el-option-group v-if="customOptions.length" label="自定义分区编号">
      <el-option
        v-for="id in customOptions"
        :key="'custom-' + id"
        :value="id"
        :label="`自定义分区（${id}）`"
      />
    </el-option-group>
    <el-option-group v-for="group in filteredGroups" :key="group.parent" :label="group.parent">
      <el-option
        v-for="item in group.items"
        :key="item.id"
        :value="item.id"
        :label="formatBiliCategory(item.id)"
      />
    </el-option-group>
  </el-select>
</template>

<style scoped>
.bili-category-select { width: 100%; }
</style>
