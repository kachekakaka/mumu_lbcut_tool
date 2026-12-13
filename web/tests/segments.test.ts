import { describe, expect, it, vi, beforeEach, afterEach } from 'vitest'
import { mount, enableAutoUnmount, flushPromises } from '@vue/test-utils'
import { nextTick } from 'vue'
import ElementPlus, { ElMessage } from 'element-plus'
import { createMemoryHistory, createRouter } from 'vue-router'
import SegmentTable from '../src/components/SegmentTable.vue'
import { api } from '../src/api'
import type { Segment } from '../src/api/types'
import { connection } from '../src/poller'
import { ApiError } from '../src/api/client'

enableAutoUnmount(afterEach)

vi.mock('../src/api', () => ({
  api: {
    openSegmentFolder: vi.fn(),
    segmentOperation: vi.fn(),
  },
}))

vi.spyOn(ElMessage, 'success').mockImplementation(() => ({} as any))
vi.spyOn(ElMessage, 'error').mockImplementation(() => ({} as any))

function sampleSegment(extra: Partial<Segment> = {}): Segment {
  return {
    job_id: 'job-1',
    target_id: 'target-1',
    nickname: '主播A',
    target_raw: 'live.douyin.com/1',
    segment_index: 0,
    status: 'finished',
    file_path: 'D:/recordings/job-1/seg_000.mp4',
    duration_sec: 1800,
    file_size_mb: 250.5,
    is_final: false,
    saved_offline_tail: false,
    reason: null,
    created_at: 1000,
    started_at: 1000,
    ended_at: 2800,
    updated_at: 2800,
    quality_flags: [],
    ...extra,
  }
}

async function renderTable(items: Segment[]) {
  const router = createRouter({ history: createMemoryHistory(), routes: [{ path: '/:p(.*)', component: { template: '<div/>' } }] })
  const wrapper = mount(SegmentTable, {
    props: { items },
    global: { plugins: [ElementPlus, router] },
  })
  await nextTick()
  await nextTick()
  return wrapper
}

describe('SegmentTable 桌面定位交互', () => {
  beforeEach(() => {
    vi.mocked(api.openSegmentFolder).mockReset()
    vi.mocked(ElMessage.success).mockClear()
    vi.mocked(ElMessage.error).mockClear()
    connection.ok = true
    connection.system = null
    vi.useFakeTimers({ toFake: ['setTimeout', 'clearTimeout'] })
  })

  afterEach(() => {
    vi.clearAllTimers()
    vi.useRealTimers()
    vi.unstubAllGlobals()
    connection.ok = null
    connection.system = null
  })

  it('超时、回收和清理分别可查，错误详情仅展开一份', async () => {
    const failure = { stage: '媒体信息探测', kind: 'timeout', at: 1000, detail: '探测时限 15 秒',
      reap: { exited: false, errors: ['回收超时'] } }
    const row = sampleSegment({ verification: {
      state: 'retry', label: '等待复验', origin: 'automatic', source: '原片', version: 3,
      actions: ['mark-review'], attempt: 1, first: failure, latest: failure, trace: [],
      cleanup: { stage: '清理副本', code: 32, detail: '系统错误 32' }, detail: '媒体信息探测超时',
    } })
    const wrapper = await renderTable([row])
    for (const label of ['等待复验', '首次失败为媒体信息探测超时', '退出待确认', '回收超时', '文件仍被占用', '转为待核对'])
      expect(wrapper.text()).toContain(label)
    expect(wrapper.text().match(/探测时限 15 秒/g)).toHaveLength(1)
    expect(wrapper.text().match(/媒体信息探测超时/g)).toHaveLength(1)
  })

  it('历史片双击只提交一次原片号和版本，原件缺失后不再提供文件操作', async () => {
    connection.system = { service_state: 'running', scheduler_running: true } as any
    vi.mocked(api.segmentOperation).mockReturnValue(new Promise(() => {}))
    const row = sampleSegment({ segment_index: 2, status: 'aborted', verification: {
      state: 'historical', label: '待核对', origin: 'manual', source: '待核对/002.mp4', version: 0,
      actions: ['recheck'], attempt: 0, trace: [],
    } })
    const wrapper = await renderTable([row])
    const button = wrapper.get('.media-actions button')
    await Promise.all([button.trigger('click'), button.trigger('click')])
    expect(api.segmentOperation).toHaveBeenCalledTimes(1)
    expect(api.segmentOperation).toHaveBeenCalledWith('job-1', 2, 'recheck', 0, expect.any(String))
    expect(wrapper.text()).not.toContain('校验通过')
    await wrapper.setProps({ items: [{ ...row, file_hint: '原文件不存在或已移动', file_path: null,
      verification: { ...row.verification!, actions: [], unavailable: '原文件不存在或已移动' } }] })
    expect(wrapper.text()).toContain('原文件不存在或已移动')
    expect(wrapper.find('.media-actions').exists()).toBe(false)
    expect(wrapper.find('.action-buttons').exists()).toBe(false)
  })

  it('尾片归档并确认下播后只替换末段卡顿文案，保留定位和其他质量提示', async () => {
    const tail = sampleSegment({ is_final: true, quality_flags: [
      { flag: 'terminal_stall', suspected_start_time: null, position_kind: 'media', offset_sec: 1143 },
      { flag: 'low_frame_rate', suspected_start_time: null },
    ] })
    const wrapper = await renderTable([tail])
    expect(wrapper.text()).toContain('末段画面卡顿 · 本片约 19:03 开始')
    await wrapper.setProps({ items: [{ ...tail, saved_offline_tail: true }] })
    expect(wrapper.text()).toContain('尾片已保存，末段无新画面 · 本片约 19:03 开始')
    expect(wrapper.text()).not.toContain('末段画面卡顿')
    expect(wrapper.text()).toContain('低帧率')
    await wrapper.setProps({ items: [{ ...tail, saved_offline_tail: true, quality_flags: [] }] })
    expect(wrapper.text()).not.toContain('末段无新画面')
  })

  it('本机发送成功后提示去桌面确认，不宣称已完成定位', async () => {
    vi.stubGlobal('location', { hostname: 'localhost' })
    vi.mocked(api.openSegmentFolder).mockResolvedValueOnce({
      status: 'succeeded',
      file_path: 'D:/recordings/job-1/seg_000.mp4',
      folder_path: 'D:/recordings/job-1',
      revealed: true,
    })

    const wrapper = await renderTable([sampleSegment()])
    const buttons = wrapper.findAll('button')
    const copyBtn = buttons.find((b) => b.text().includes('复制'))
    const openBtn = buttons.find((b) => b.text().includes('打开目录'))
    expect(copyBtn).toBeDefined()
    expect(openBtn).toBeDefined()

    await openBtn!.trigger('click')
    expect(api.openSegmentFolder).toHaveBeenCalledWith('job-1', 0)
    expect(ElMessage.success).toHaveBeenCalledTimes(1)
    expect(String(vi.mocked(ElMessage.success).mock.calls[0]![0])).toContain('本机桌面')
  })

  it('远程发送成功后明确提示去录制机桌面确认', async () => {
    vi.stubGlobal('location', { hostname: '192.168.3.250' })
    vi.mocked(api.openSegmentFolder).mockResolvedValueOnce({
      status: 'succeeded',
      file_path: 'D:/recordings/job-1/seg_000.mp4',
      folder_path: 'D:/recordings/job-1',
      revealed: true,
    })

    const wrapper = await renderTable([sampleSegment()])
    const buttons = wrapper.findAll('button')
    const openBtn = buttons.find((b) => b.text().includes('打开目录'))
    expect(openBtn).toBeDefined()

    await openBtn!.trigger('click')
    expect(api.openSegmentFolder).toHaveBeenCalledWith('job-1', 0)
    expect(ElMessage.success).toHaveBeenCalledTimes(1)
    expect(String(vi.mocked(ElMessage.success).mock.calls[0]![0])).toContain('录制机桌面')
  })

  it('打开失败时弹出错误提示', async () => {
    vi.stubGlobal('location', { hostname: 'localhost' })
    vi.mocked(api.openSegmentFolder).mockRejectedValueOnce(new ApiError(500, 'desktop_open_failed', '无法启动录制机文件管理器，请查看服务日志'))

    const wrapper = await renderTable([sampleSegment()])
    const buttons = wrapper.findAll('button')
    const openBtn = buttons.find((b) => b.text().includes('打开目录'))
    expect(openBtn).toBeDefined()

    await openBtn!.trigger('click')
    expect(ElMessage.error).toHaveBeenCalledWith('无法启动录制机文件管理器，请查看服务日志')
    expect(ElMessage.success).not.toHaveBeenCalled()
    await vi.advanceTimersByTimeAsync(1500)
    expect(openBtn!.attributes('disabled')).toBeUndefined()
  })

  it('file_path 为空时不展示打开目录按钮', async () => {
    const wrapper = await renderTable([sampleSegment({ file_path: null })])
    const buttons = wrapper.findAll('button')
    const openBtn = buttons.find((b) => b.text().includes('打开目录'))
    expect(openBtn).toBeUndefined()
  })

  it.each([null, false])('连接状态为 %s 时禁止打开，恢复后可操作且不依赖调度器', async (state) => {
    connection.ok = state
    const wrapper = await renderTable([sampleSegment()])
    const buttons = wrapper.findAllComponents({ name: 'ElButton' })
    const openBtn = buttons.find((b) => b.text().includes('打开目录'))!
    const copyBtn = buttons.find((b) => b.text().includes('复制'))!
    expect(openBtn.props('disabled')).toBe(true)
    expect(copyBtn.find('button').attributes('disabled')).toBeUndefined()
    // 绕过按钮原生 disabled，核验函数入口同样拒绝断线请求。
    openBtn.vm.$emit('click', new MouseEvent('click'))
    await flushPromises()
    expect(api.openSegmentFolder).not.toHaveBeenCalled()

    connection.ok = true
    await nextTick()
    expect(openBtn.props('disabled')).toBe(false)
    vi.mocked(api.openSegmentFolder).mockResolvedValueOnce({ status: 'succeeded', file_path: 'f', folder_path: 'd', revealed: true })
    await openBtn.trigger('click')
    await flushPromises()
    expect(api.openSegmentFolder).toHaveBeenCalledTimes(1)
  })

  it('请求未完成及完成后 1.5 秒内，连点同一行或其他行不会重复请求', async () => {
    let finish!: () => void
    vi.mocked(api.openSegmentFolder).mockImplementationOnce(() => new Promise((resolve) => {
      finish = () => resolve({ status: 'succeeded', file_path: 'f', folder_path: 'd', revealed: true })
    }))
    const wrapper = await renderTable([sampleSegment(), sampleSegment({ segment_index: 1 })])
    const buttons = wrapper.findAllComponents({ name: 'ElButton' }).filter((b) => b.text().includes('打开目录'))
    await buttons[0]!.trigger('click')
    await nextTick()
    expect(buttons.every((b) => b.props('disabled'))).toBe(true)
    buttons[0]!.vm.$emit('click', new MouseEvent('click'))
    buttons[1]!.vm.$emit('click', new MouseEvent('click'))
    await vi.advanceTimersByTimeAsync(2000)
    expect(api.openSegmentFolder).toHaveBeenCalledTimes(1)
    expect(buttons[0]!.props('loading')).toBe(true)
    finish()
    await flushPromises()
    await vi.advanceTimersByTimeAsync(1499)
    expect(buttons[1]!.props('disabled')).toBe(true)
    buttons[1]!.vm.$emit('click', new MouseEvent('click'))
    expect(api.openSegmentFolder).toHaveBeenCalledTimes(1)
    await vi.advanceTimersByTimeAsync(1)
    expect(buttons.every((b) => !b.props('disabled'))).toBe(true)
    vi.mocked(api.openSegmentFolder).mockResolvedValueOnce({ status: 'succeeded', file_path: 'f', folder_path: 'd', revealed: false })
    await buttons[1]!.trigger('click')
    await flushPromises()
    expect(api.openSegmentFolder).toHaveBeenCalledTimes(2)
  })
})
