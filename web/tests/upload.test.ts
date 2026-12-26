import { afterEach, describe, expect, it, vi } from 'vitest'
import { enableAutoUnmount, flushPromises, mount } from '@vue/test-utils'
import ElementPlus from 'element-plus'
import { createMemoryHistory, createRouter } from 'vue-router'
import SegmentsView from '../src/views/SegmentsView.vue'
import SegmentUploadDialog from '../src/components/SegmentUploadDialog.vue'
import type { Segment, SimulatorVolume, SimulatorVolumeGroup } from '../src/api/types'
import type { Arrangement, SimulatorVolumeTarget, UploadAccount } from '../src/api/segmentUploads'

const stubs = vi.hoisted(() => ({
  simulatorVolumes: vi.fn(),
  targets: vi.fn(),
  recheckSimulatorVolume: vi.fn(),
  list: vi.fn(),
  show: vi.fn(),
  context: vi.fn(),
  preview: vi.fn(),
  confirm: vi.fn(),
  loader: null as null | (() => Promise<void>),
}))

vi.mock('../src/api', () => ({
  api: {
    simulatorVolumes: stubs.simulatorVolumes,
    targets: stubs.targets,
    recheckSimulatorVolume: stubs.recheckSimulatorVolume,
  },
}))
vi.mock('../src/api/segmentUploads', async (original) => ({
  ...await original<typeof import('../src/api/segmentUploads')>(),
  onLocalConsole: () => window.location.origin === 'http://127.0.0.1:8000',
  segmentUploads: { list: stubs.list, context: stubs.context, preview: stubs.preview, confirm: stubs.confirm },
  simulatorVolumeUploads: { list: stubs.list, context: stubs.context, preview: stubs.preview, confirm: stubs.confirm },
}))
vi.mock('../src/poller', async (original) => ({
  ...await original<typeof import('../src/poller')>(),
  usePageLoader: (loader: () => Promise<void>) => { stubs.loader = loader },
}))

enableAutoUnmount(afterEach)
afterEach(() => {
  vi.unstubAllGlobals()
  vi.restoreAllMocks()
  stubs.list.mockReset()
  stubs.show.mockClear()
  stubs.context.mockReset()
  stubs.preview.mockReset()
  stubs.confirm.mockReset()
  stubs.recheckSimulatorVolume.mockReset()
})

const TARGET_ID = '0123456789abcdef0123456789abcdef'
const SESSION_KEY = 'room:1001'

const simTarget: SimulatorVolumeTarget = {
  asset_kind: 'simulator',
  target_id: TARGET_ID,
  session_key: SESSION_KEY,
  volume_index: 1,
  file_name: '001.mp4',
  file_path: 'D:/001.mp4',
}

const vol1: SimulatorVolume = {
  volume_index: 1,
  batch_seq: 1,
  kind: 'normal',
  state: 'published',
  file_name: '001.mp4',
  file_path: 'D:/001.mp4',
  size_bytes: 104857600,
  duration_sec: 120,
  has_audio: true,
  contains_interrupted: false,
  degraded_from_merge: false,
  source_count: 2,
  sources_cleaned: true,
  io_attempts: 0,
  retry_at: null,
  error_code: null,
  error_detail: null,
  error: null,
  published_at: 200,
  cleanup_warning: false,
  quality_flags: [{ flag: 'brand_new_flag', suspected_start_time: null, position_kind: 'media', offset_sec: 15 }],
  source_segments: [
    { job_id: 'job-1', segment_index: 1, status: 'finished', started_at: 0, ended_at: 60, duration_sec: 60, media_offset: 0 },
    { job_id: 'job-1', segment_index: 2, status: 'finished', started_at: 60, ended_at: 120, duration_sec: 60, media_offset: 60 },
  ],
  can_upload: true,
  can_play: true,
  can_recheck: false,
}

const vol2Review: SimulatorVolume = {
  ...vol1,
  volume_index: 2,
  kind: 'review',
  state: 'review_saved',
  file_name: '002-待核对.mp4',
  file_path: 'D:/待核对/002-待核对.mp4',
  quality_flags: [],
  can_upload: false,
  can_play: true,
  can_recheck: true,
  recheck_job_id: 'job-1',
  recheck_segment_index: 3,
  recheck_version: 2,
}

const stagedSegment: Segment = {
  job_id: 'job-2', target_id: TARGET_ID, nickname: '主播甲', target_raw: 'raw', segment_index: 1, status: 'finished',
  file_path: 'D:/_录制中/part_000001.mp4', file_hint: '已暂存待合卷', duration_sec: 60, file_size_mb: 10, is_final: false, reason: null,
  created_at: 300, started_at: 300, ended_at: 360, updated_at: 360, saved_offline_tail: false,
  quality_flags: [],
  verification: {
    state: 'staged', label: '已暂存待合卷', origin: 'automatic', source: 'D:/_录制中/part_000001.mp4',
    version: 1, actions: [], attempt: 1, trace: [], session_eligible: true, single_eligible: false,
  },
}

const group: SimulatorVolumeGroup = {
  target_id: TARGET_ID,
  session_key: SESSION_KEY,
  room_id: '1001',
  nickname: '主播甲',
  target_raw: 'raw',
  started_at: 0,
  updated_at: 200,
  merge_state: 'completed',
  merge_due_at: null,
  job_ids: ['job-1'],
  latest_job_id: 'job-1',
  latest_job_status: 'finished',
  volume_count: 2,
  published_count: 1,
  review_count: 1,
  degraded_count: 0,
  pending_volume_count: 0,
  staged_count: 0,
  staged_review_count: 0,
  active_segment_count: 0,
  has_quality_flags: true,
  volumes: [vol1, vol2Review],
  staged_segments: [],
}

it('只有单卷预览延长等待时间', async () => {
  const { simulatorVolumeUploads, CONSOLE_ORIGIN } = await vi.importActual<typeof import('../src/api/segmentUploads')>('../src/api/segmentUploads')
  vi.stubGlobal('location', { origin: CONSOLE_ORIGIN })
  vi.stubGlobal('fetch', vi.fn(async () => ({ ok: true, json: async () => ({}) })))
  const wait = vi.spyOn(AbortSignal, 'timeout').mockImplementation(() => new AbortController().signal)
  await simulatorVolumeUploads.list([simTarget])
  await simulatorVolumeUploads.context(simTarget)
  await simulatorVolumeUploads.preview(simTarget, 'deployment', { id: '1', display_name: '甲', remote_user_id: '42' },
    { title: '预览', description: '', tags: [], copyright: 1, source: '', publish_mode: 'self_only' })
  await simulatorVolumeUploads.confirm('ticket', true)
  await simulatorVolumeUploads.detail('id')
  await simulatorVolumeUploads.resume('id')
  expect(wait.mock.calls.map(([ms]) => ms)).toEqual([45000, 45000, 180000, 45000, 45000, 45000])
})

const saved: Arrangement = {
  id: 'old', asset_kind: 'simulator', target_id: TARGET_ID, session_key: SESSION_KEY, volume_index: 1,
  work_id: 'work-old', task_id: 'platform-old', observed: 'SUCCEEDED', automatic: true,
  problem: null, rejected: false, can_revise: false, can_continue: false,
}

async function render(hostname: string, items = [group]) {
  vi.stubGlobal('location', { hostname, pathname: '/', origin: 'http://' + hostname + ':8000' })
  stubs.targets.mockResolvedValue({ items: [] })
  stubs.simulatorVolumes.mockResolvedValue({ items, total: items.length, offset: 0, limit: 50, generated_at: 100 })
  const router = createRouter({ history: createMemoryHistory(), routes: [{ path: '/:p(.*)', component: { template: '<div/>' } }] })
  await router.push('/')
  const wrapper = mount(SegmentsView, {
    global: {
      plugins: [ElementPlus, router],
      stubs: { SegmentUploadDialog: { template: '<div/>', setup(_, { expose }) { expose({ show: stubs.show }) } } },
    },
  })
  await stubs.loader?.()
  await flushPromises()
  return wrapper
}

describe('模拟器成片与上传显示', () => {
  it('按场次展示正式成片、待核对占位及录中暂存分段（录中禁单传、预览带提示条）', async () => {
    const liveGroup: SimulatorVolumeGroup = {
      ...group,
      session_key: 'room:2002',
      merge_state: 'recording',
      volume_count: 0,
      published_count: 0,
      review_count: 0,
      staged_count: 1,
      volumes: [],
      staged_segments: [stagedSegment],
    }
    stubs.list.mockResolvedValue({ items: [] })
    const wrapper = await render('127.0.0.1', [liveGroup, group])
    expect(wrapper.text()).toContain('共 2 场')
    expect(wrapper.text()).toContain('录中暂存分段')
    expect(wrapper.text()).toContain('001.mp4')
    expect(wrapper.text()).toContain('002-待核对.mp4')
    expect(wrapper.text()).toContain('来源 2 段')

    // 录中暂存分段点击回看时展示录中预览提示条，且不出现「安排上传」按钮
    const liveSection = wrapper.findAll('.segment-group')[0]!
    expect(liveSection.text()).not.toContain('安排上传')
    await liveSection.findAll('button').find(b => b.text().trim() === '回看')!.trigger('click')
    await flushPromises()
    expect(wrapper.text()).toContain('录中分段预览（停录合卷后生成标准 MP4）')
  })

  it('远端切片页隐藏本机投递详情，质量标记仍可读', async () => {
    const wrapper = await render('192.168.0.7')
    expect(wrapper.text()).toContain('质量标记')
    expect(wrapper.text()).toContain('brand_new_flag')
    expect(wrapper.text()).not.toContain('查看任务')
    expect(wrapper.findAll('button').map(b => b.text().trim())).not.toContain('安排上传')
    expect(stubs.list).not.toHaveBeenCalled()
  })

  it('已发布正常卷可安排上传，待核对卷不可单传但开放重新校验，查询失败保留状态', async () => {
    const now = vi.spyOn(Date, 'now').mockReturnValue(10000)
    stubs.list.mockResolvedValueOnce({ items: [] }).mockRejectedValueOnce(new Error('断线'))
    const wrapper = await render('127.0.0.1')
    const rows = wrapper.findAll('.el-table__body tr')
    expect(rows).toHaveLength(2)
    const button = (row: number, label: string) => rows[row]!.findAll('button').find(btn => btn.text().trim() === label)
    await button(0, '安排上传')!.trigger('click')
    expect(stubs.show).toHaveBeenLastCalledWith(simTarget)
    expect(rows[1]!.text()).toContain('待核对原片')
    expect(button(1, '安排上传')).toBeUndefined()
    expect(button(1, '重新校验')).toBeDefined()
    now.mockReturnValue(16000)
    await stubs.loader?.()
    await flushPromises()
    expect(stubs.list).toHaveBeenCalledTimes(2)
  })

  it.each([null, 'task-b'])('手动安排已登记时只展示原安排或任务 %s', async task => {
    const record = { ...saved, automatic: false, task_id: task }
    stubs.list.mockResolvedValue({ items: [record] })
    const wrapper = await render('127.0.0.1')
    const row = wrapper.findAll('.el-table__body tr')[0]!
    const buttons = row.findAll('button').map(b => b.text().trim())
    expect(buttons).toContain(task ? '查看任务' : '查看原安排')
    expect(buttons).not.toContain('安排上传')
  })

  it.each(['返回修改', '取消'])('从预览点%s后能重选账号并只确认最新预览', async action => {
    const accounts: UploadAccount[] = [
      { id: 'a', display_name: '甲', remote_user_id: '42' },
      { id: 'b', display_name: '乙', remote_user_id: '43' },
    ]
    const form = { title: '录像', description: '', tags: ['回放'], category_id: 171,
      copyright: 2, source: '转载', publish_mode: 'self_only' }
    stubs.context.mockResolvedValue({ deployment: '本机', accounts, account_id: 'a', filename: '001.mp4',
      defaults: form, quality_flags: [] })
    stubs.preview.mockImplementation(async (_, __, account: UploadAccount) => ({ ticket: account.id,
      work: form, options: form, video: '001.mp4', account, quality_flags: [], warnings: [], media_url: '/preview' }))
    stubs.confirm.mockResolvedValue({ ...saved, task_id: null })
    const router = createRouter({ history: createMemoryHistory(), routes: [{ path: '/', component: { template: '<div/>' } }] })
    const wrapper = mount(SegmentUploadDialog, {
      attachTo: document.body,
      global: { plugins: [ElementPlus, router], stubs: {
        ElDialog: { props: ['modelValue'], template: '<div v-if="modelValue"><slot /></div>' },
      } },
    })
    wrapper.vm.show(simTarget)
    await flushPromises()
    await wrapper.get('form').trigger('submit')
    await flushPromises()
    const button = (label: string) => wrapper.findAll('button').find(b => b.text() === label)!
    await button(action).trigger('click')
    await flushPromises()
    if (action === '取消') {
      wrapper.vm.show(simTarget)
      await flushPromises()
    }
    wrapper.getComponent({ name: 'ElSelect' }).vm.$emit('update:modelValue', 'b')
    await wrapper.get('form').trigger('submit')
    await flushPromises()
    expect(wrapper.text()).toContain('乙（MID 43）')
    expect(wrapper.text()).toContain('游戏 → 电子竞技（171）')
    expect(stubs.confirm).not.toHaveBeenCalled()
    await button('确认安排').trigger('click')
    expect(stubs.confirm.mock.calls).toEqual([['b', false]])
  })
})
