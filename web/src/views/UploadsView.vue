<script setup lang="ts">
import { computed } from 'vue'
import type { RouteLocationNormalizedLoaded } from 'vue-router'
import { request } from '../api/segmentUploads'
import UploadPanel from '../components/UploadPanel.vue'

const props = defineProps<{ uploadRoute: RouteLocationNormalizedLoaded; active: boolean }>()
const page = computed(() => props.uploadRoute.meta.uploadPage as 'overview' | 'accounts' | 'works' | 'tasks')
const taskId = computed(() => typeof props.uploadRoute.params.taskId === 'string' ? props.uploadRoute.params.taskId : undefined)
const workId = computed(() => typeof props.uploadRoute.params.workId === 'string' ? props.uploadRoute.params.workId : undefined)

function refreshTask(id: string) {
  void request('/tasks/' + id).catch(() => undefined)
}
</script>

<template>
  <UploadPanel :page="page" :task-id="taskId" :work-id="workId" :active="active" @task-updated="refreshTask" />
</template>
