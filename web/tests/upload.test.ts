import { afterEach, describe, expect, it, vi } from 'vitest'
import { enableAutoUnmount, flushPromises, mount } from '@vue/test-utils'
import ElementPlus from 'element-plus'
import { createMemoryHistory, createRouter } from 'vue-router'
import SegmentsView from '../src/views/SegmentsView.vue'
import SegmentUploadDialog from '../src/components/SegmentUploadDialog.vue'
import type { Segment } from '../src/api/types'
import type { Arrangement, UploadAccount } from '../src/api/segmentUploads'

const stubs = vi.hoisted(() => ({
  segments: vi.fn(), targets: vi.fn(), list: vi.fn(), show: vi.fn(),
  context: vi.fn(), preview: vi.fn(), confirm: vi.fn(),
  loader: null as null | (() => Promise<void>),
}))

vi.mock('../src/api', () => ({ api: { segmentGroups: stubs.segments, targets: stubs.targets } }))
vi.mock('../src/api/segmentUploads', async (original) => ({
  ...await original<typeof import('../src/api/segmentUploads')>(),
  onLocalConsole: () => window.location.origin === 'http://127.0.0.1:8000',
  segmentUploads: { list: stubs.list, context: stubs.context, preview: stubs.preview, confirm: stubs.confirm },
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
})

const segment: Segment = {
  job_id: 'job-1', target_id: 't1', nickname: '主播甲', target_raw: 'raw', segment_index: 1, status: 'finished',
  file_path: 'D:/x.mp4', duration_sec: 60, file_size_mb: 10, is_final: false, reason: null, created_at: 0, started_at: 0,
  ended_at: 60, updated_at: 60, saved_offline_tail: false, quality_flags: [{ flag: 'brand_new_flag', suspected_start_time: null }],
}

const conflicted: Segment = { ...segment, segment_index: 2, status: 'conflicted', file_path: null }

it('只有单片预览延长等待时间', async () => {
  const { segmentUploads, CONSOLE_ORIGIN } = await vi.importActual<typeof import('../src/api/segmentUploads')>('../src/api/segmentUploads')
  vi.stubGlobal('location', { origin: CONSOLE_ORIGIN })
  vi.stubGlobal('fetch', vi.fn(async () => ({ ok: true, json: async () => ({}) })))
  const wait = vi.spyOn(AbortSignal, 'timeout').mockImplementation(() => new AbortController().signal)
  await segmentUploads.list([segment])
  await segmentUploads.context(segment)
  await segmentUploads.preview(segment, 'deployment', { id: '1', display_name: '甲', remote_user_id: '42' },
    { title: '预览', description: '', tags: [], copyright: 1, source: '', publish_mode: 'self_only' })
  await segmentUploads.confirm('ticket', true)
  await segmentUploads.detail('id')
  await segmentUploads.resume('id')
  expect(wait.mock.calls.map(([ms]) => ms)).toEqual([45000, 45000, 180000, 45000, 45000, 45000])
})

const saved: Arrangement = {
  id: 'old', job_id: conflicted.job_id, segment_index: conflicted.segment_index,
  work_id: 'work-old', task_id: 'platform-old', observed: 'SUCCEEDED', automatic: true,
  problem: null, rejected: false, can_revise: false, can_continue: false,
}

const group = { job_id: segment.job_id, status: 'running', started_at: 0, target_id: 't1',
  nickname: segment.nickname, target_raw: segment.target_raw, segments: [segment, conflicted] }
async function render(hostname: string, items = [group]) {
  vi.stubGlobal('location', { hostname, pathname: '/', origin: 'http://' + hostname + ':8000' })
  stubs.targets.mockResolvedValue({ items: [] })
  stubs.segments.mockResolvedValue({ items, total: items.length, offset: 0, limit: 50 })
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

describe('上传显示', () => {
  it('按任务展开，手动选择在轮询时保留，新片进入所属任务', async () => {
    const history = { ...group, status: 'finished', job_id: 'old', segments: [{ ...segment, job_id: 'old' }] }
    const wrapper = await render('192.168.0.7', [group, history])
    const buttons = wrapper.findAll('.group-toggle')
    expect(buttons.map(b => b.attributes('aria-expanded'))).toEqual(['true', 'false'])
    expect(wrapper.text()).toContain('共 2 个任务')
    expect(wrapper.text()).toContain('切片 001')
    expect(wrapper.text()).toContain('复制路径')
    expect(wrapper.text()).not.toContain(segment.file_path)
    await buttons[0].trigger('click')
    await buttons[1].trigger('click')
    stubs.segments.mockResolvedValue({ items: [history, { ...group, segments: [...group.segments, { ...segment, segment_index: 3 }] }], total: 2 })
    await stubs.loader?.()
    await flushPromises()
    const refreshed = wrapper.findAll('.group-toggle')
    expect(refreshed.map(b => b.attributes('aria-expanded'))).toEqual(['true', 'false'])
    expect(refreshed[1].text()).toContain('3 个切片')
    await refreshed[1].trigger('click')
    expect(wrapper.findAll('.segment-group')[1].text()).toContain('切片 003')
  })
  it('远端切片页隐藏本机投递详情，质量标记仍可读', async () => {
    const wrapper = await render('192.168.0.7')
    expect(wrapper.text()).toContain('质量标记')
    expect(wrapper.text()).toContain('brand_new_flag')
    expect(wrapper.text()).not.toContain('查看任务')
    expect(wrapper.text()).not.toContain('上传失败')
    expect(stubs.list).not.toHaveBeenCalled()
  })

  it('已封片可安排，冲突片只能查看原单，查询失败保留状态', async () => {
    const now = vi.spyOn(Date, 'now').mockReturnValue(10000)
    stubs.list.mockResolvedValueOnce({ items: [saved] }).mockRejectedValueOnce(new Error('断线'))
    const wrapper = await render('127.0.0.1')
    const rows = wrapper.findAll('.el-table__body tr')
    expect(rows).toHaveLength(2)
    const button = (row: number, label: string) => rows[row].findAll('button').find(btn => btn.text() === label)
    await button(0, '安排上传')!.trigger('click')
    expect(stubs.show).toHaveBeenLastCalledWith(segment)
    expect(rows[1].text()).toContain('终态冲突')
    expect(button(1, '安排上传')).toBeUndefined()
    await button(1, '查看任务')!.trigger('click')
    expect(stubs.show).toHaveBeenLastCalledWith(conflicted, saved)
    now.mockReturnValue(16000)
    await stubs.loader?.()
    await flushPromises()
    expect(stubs.list).toHaveBeenCalledTimes(2)
    expect(rows[1].text()).toContain('平台已受理')
  })

  it.each([null, 'task-b'])('手动安排已登记时只展示原安排或任务 %s', async task => {
    const record = { ...saved, segment_index: 1, automatic: false, task_id: task }
    stubs.list.mockResolvedValue({ items: [record] })
    const wrapper = await render('127.0.0.1')
    const row = wrapper.findAll('.el-table__body tr')[0]!
    const buttons = row.findAll('button').map(b => b.text())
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
    wrapper.vm.show(segment)
    await flushPromises()
    await wrapper.get('form').trigger('submit')
    await flushPromises()
    const button = (label: string) => wrapper.findAll('button').find(b => b.text() === label)!
    await button(action).trigger('click')
    await flushPromises()
    if (action === '取消') {
      wrapper.vm.show(segment)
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
