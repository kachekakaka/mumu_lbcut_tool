import { afterEach, expect, it, vi } from 'vitest'
import { enableAutoUnmount, flushPromises, mount } from '@vue/test-utils'
import { nextTick } from 'vue'
import ElementPlus from 'element-plus'
import { createMemoryHistory, createRouter } from 'vue-router'
import JobDetail from '../src/components/JobDetail.vue'
import { api } from '../src/api'
import { connection, tick } from '../src/poller'
import { fmtTime } from '../src/format'
import type { JobDetail as Job, Segment } from '../src/api/types'

enableAutoUnmount(afterEach)
vi.mock('../src/api', () => ({ api: { job: vi.fn(), segments: vi.fn(), diagnostics: vi.fn(), setDiagnostics: vi.fn(), retryArchive: vi.fn() } }))

it('归档失败显示片号和原因，从任务详情只重试当前任务', async () => {
  const job = { id: 'original', status: 'archive_failed', archive_problem: '第 7 片归档失败：目录占用',
    recent_events: [] } as unknown as Job
  vi.mocked(api.job).mockResolvedValue(job)
  vi.mocked(api.segments).mockResolvedValue({items: [], limit: 20, offset: 0, total: 0, generated_at: 10})
  vi.mocked(api.retryArchive).mockRejectedValueOnce(new Error('测试接口暂时不可用'))
  const router = createRouter({history: createMemoryHistory(), routes: [{path: '/', component: {template: '<div/>'}}]})
  const previous = {ok: connection.ok, system: connection.system}
  try {
    connection.ok = true
    connection.system = {scheduler_running: true, service_state: 'running'} as typeof connection.system
    const wrapper = mount(JobDetail, {props: {jobId: job.id}, global: {plugins: [ElementPlus, router]}})
    await flushPromises()
    expect(wrapper.text()).toContain('第 7 片归档失败：目录占用')
    await wrapper.get('.el-alert button').trigger('click')
    expect(api.retryArchive).toHaveBeenCalledWith('original', expect.any(String))
    vi.mocked(api.job).mockResolvedValue({...job, status: 'finished_with_warnings', archive_problem: null})
    tick.value++
    await flushPromises()
    expect(wrapper.text()).not.toContain('重试归档')
  } finally {
    Object.assign(connection, previous)
  }
})

it('录制中的窗口提示在下一次有效报告后消失', async () => {
  const job = { id: 'window-check', status: 'running', window_check_pending: true,
    room_identity_status: 'verified', recent_events: [] } as unknown as Job
  vi.mocked(api.job).mockResolvedValue(job)
  vi.mocked(api.segments).mockResolvedValue({ items: [], total: 0, limit: 20, offset: 0, generated_at: 10 })
  const router = createRouter({ history: createMemoryHistory(), routes: [{ path: '/', component: { template: '<div/>' } }] })
  const wrapper = mount(JobDetail, { props: { jobId: job.id }, global: { plugins: [ElementPlus, router] } })
  await flushPromises()
  expect(wrapper.text()).toContain('窗口状态待核对')
  vi.mocked(api.job).mockResolvedValue({ ...job, window_check_pending: false })
  tick.value++
  await nextTick()
  await flushPromises()
  expect(wrapper.text()).not.toContain('窗口状态待核对')
})

it('详细开关等 Worker 确认，丢失回执后重新读取；核对和确认时间分别展示', async () => {
  const job = { id: 'diag', status: 'running', room_identity_checked_at: 1200,
    room_identity_confirmed_at: 1100, recent_events: [] } as unknown as Job
  const state = { run_id: 'run1', enabled: false, revision: 0, problem: '', dropped: {} }
  vi.mocked(api.job).mockResolvedValue(job)
  vi.mocked(api.segments).mockResolvedValue({items: [], limit: 20, offset: 0, total: 0, generated_at: 1200})
  vi.mocked(api.diagnostics).mockResolvedValue(state)
  vi.mocked(api.setDiagnostics).mockRejectedValueOnce(new Error('回执超时'))
  const router = createRouter({ history: createMemoryHistory(), routes: [{ path: '/', component: { template: '<div/>' } }] })
  const wrapper = mount(JobDetail, { props: {jobId: 'diag'}, global: {plugins: [ElementPlus, router]} })
  await flushPromises()
  expect(wrapper.text()).toContain(fmtTime(1200))
  expect(wrapper.text()).toContain(fmtTime(1100))
  await wrapper.findComponent({name: 'ElSwitch'}).vm.$emit('change', true)
  await flushPromises()
  expect(api.setDiagnostics).toHaveBeenCalledWith('diag', state, true)
  expect(wrapper.text()).toContain('状态待确认')
  vi.mocked(api.diagnostics).mockResolvedValue({...state, revision: 1, enabled: true})
  tick.value++
  await flushPromises()
  expect(wrapper.findComponent({name: 'ElSwitch'}).props('modelValue')).toBe(true)
})

it('身份仅表示最近报告；已完成切片刷新后仍显示迟到的错房风险', async () => {
  const job = {
    id: 'job-k17', status: 'running', nickname: '测试主播', created_at: 1000,
    room_identity_status: 'unconfirmed', room_identity_confirmed_at: 1000,
    room_identity_age_sec: 31, room_identity_stale: true,
    room_identity_reason: 'runtime_identity_unavailable', recent_events: [],
  } as unknown as Job
  const segment = {
    job_id: job.id, segment_index: 1, status: 'finished', nickname: '测试主播',
    file_path: null, quality_flags: [],
  } as unknown as Segment
  vi.mocked(api.job).mockResolvedValue(job)
  vi.mocked(api.segments).mockResolvedValue({ items: [segment], total: 1, limit: 20, offset: 0, generated_at: 1031 })
  const router = createRouter({ history: createMemoryHistory(), routes: [{ path: '/:p(.*)', component: { template: '<div/>' } }] })
  const wrapper = mount(JobDetail, { props: { jobId: job.id }, global: { plugins: [ElementPlus, router] } })
  await flushPromises()
  expect(wrapper.text()).toContain('最近报告')
  expect(wrapper.text()).toContain('确认依据已过期或尚未取得')
  expect(wrapper.text()).toContain('报告时证据年龄')
  expect(wrapper.text()).toContain('运行中身份核验过期，重新定位')

  vi.mocked(api.job).mockResolvedValue({ ...job, status: 'finished_with_warnings', room_identity_status: 'verified',
    room_identity_stale: false, room_identity_reason: null, room_identity_age_sec: 2 })
  vi.mocked(api.segments).mockResolvedValue({ items: [{ ...segment,
    quality_flags: [{ flag: 'identity_mismatch', suspected_start_time: 1000 }] }], total: 1, limit: 20, offset: 0, generated_at: 1040 })
  tick.value++
  await nextTick()
  await flushPromises()
  expect(wrapper.text()).toContain('最近报告')
  expect(wrapper.text()).toContain('完成但有警告')
  expect(wrapper.text()).toContain('身份不符 · 起点未知')
})

it('任务详情分别显示中止原因、已核过的可播放时长和回看位置', async () => {
  const job = { id: 'clips', status: 'finished_with_warnings', recent_events: [] } as unknown as Job
  const clip = { job_id: job.id, segment_index: 12, status: 'aborted', file_hint: '待核对',
    interruption_reason: { code: 'runtime_left_live_page' }, playback_state: 'verified',
    playable_duration_sec: 817.301833, reason: { code: 'unspecified', detail: '片段身份待核对' },
    quality_flags: [{ flag: 'identity_unconfirmed', position_kind: 'start', offset_sec: 788.718,
      suspected_start_time: null }] } as unknown as Segment
  vi.mocked(api.job).mockResolvedValue(job)
  vi.mocked(api.segments).mockResolvedValue({ items: [clip], total: 1, limit: 20, offset: 0, generated_at: 1040 })
  const router = createRouter({ history: createMemoryHistory(), routes: [{ path: '/', component: { template: '<div/>' } }] })
  const wrapper = mount(JobDetail, { props: { jobId: job.id }, global: { plugins: [ElementPlus, router] } })
  await flushPromises()
  for (const visible of ['中止', '已离开直播间', '13:37', '约从本片 13:08 起回看', '打开目录'])
    expect(wrapper.text()).toContain(visible)
  vi.mocked(api.segments).mockResolvedValue({ items: [{ ...clip, playback_state: 'changed', playable_duration_sec: null }],
    total: 1, limit: 20, offset: 0, generated_at: 1042 })
  // T89：已完结且无后台收尾的历史任务详情不再跟随 2 秒 tick 空刷，手动点刷新后显示最新核盘状态。
  const callsBeforeTick = vi.mocked(api.job).mock.calls.length
  tick.value++
  await flushPromises()
  expect(vi.mocked(api.job).mock.calls.length).toBe(callsBeforeTick)
  await wrapper.get('.manual-refresh-btn').trigger('click')
  await flushPromises()
  expect(wrapper.text()).toContain('文件已变化')
  expect(wrapper.text()).not.toContain('13:37')
})

it('成功任务手动刷新后显示迟到风险条数，再显示收集不完整失败原因', async () => {
  const job = { id: 'job-t20', status: 'finished', nickname: '质量测试', created_at: 1000,
    recent_events: [] } as unknown as Job
  const segment = { job_id: job.id, segment_index: 1, status: 'finished', nickname: '质量测试',
    file_path: null, quality_flags: [] } as unknown as Segment
  vi.mocked(api.job).mockResolvedValue(job)
  vi.mocked(api.segments).mockResolvedValue({ items: [segment], total: 1, limit: 20, offset: 0, generated_at: 1001 })
  const router = createRouter({ history: createMemoryHistory(), routes: [{ path: '/:p(.*)', component: { template: '<div/>' } }] })
  const wrapper = mount(JobDetail, { props: { jobId: job.id }, global: { plugins: [ElementPlus, router] } })
  await flushPromises()
  const risk = { flag: 'low_frame_rate', suspected_start_time: null }
  vi.mocked(api.job).mockResolvedValue({ ...job, status: 'finished_with_warnings' })
  vi.mocked(api.segments).mockResolvedValue({ items: [{ ...segment, quality_flags: [risk, risk] }],
    total: 1, limit: 20, offset: 0, generated_at: 1002 })
  await wrapper.get('.manual-refresh-btn').trigger('click')
  await nextTick()
  await flushPromises()
  expect(wrapper.text()).toContain('完成但有警告')
  expect(wrapper.text()).toContain('低帧率 · 2 条')
  vi.mocked(api.job).mockResolvedValue({ ...job, status: 'failed', exit_code: 30,
    error_reason: { code: 'event_collection_incomplete', detail: '迟到质量事件，切片 2：未知切片' } })
  await wrapper.get('.manual-refresh-btn').trigger('click')
  await nextTick()
  await flushPromises()
  expect(wrapper.text()).toContain('失败')
  expect(wrapper.text()).toContain('迟到质量事件，切片 2：未知切片')
  expect(wrapper.text()).toContain('低帧率 · 2 条')
})
