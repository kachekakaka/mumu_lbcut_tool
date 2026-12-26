import { afterEach, describe, expect, it, vi } from 'vitest'
import { enableAutoUnmount, flushPromises, mount } from '@vue/test-utils'
import ElementPlus, { ElMessage } from 'element-plus'
import { createMemoryHistory, createRouter } from 'vue-router'
import OverviewView from '../src/views/OverviewView.vue'
import AddTargetsDialog from '../src/components/AddTargetsDialog.vue'
import TargetsView from '../src/views/TargetsView.vue'
import SessionPostingDialog from '../src/components/SessionPostingDialog.vue'
import SessionChoicePanel from '../src/components/SessionChoicePanel.vue'
import SegmentsView from '../src/views/SegmentsView.vue'
import SegmentUploadDialog from '../src/components/SegmentUploadDialog.vue'
import { connection } from '../src/poller'
import type { OriginVolumeGroup, Target } from '../src/api/types'
import type { UploadAccount } from '../src/api/segmentUploads'

const mocks = vi.hoisted(() => ({
  overview: vi.fn(),
  instances: vi.fn(),
  targets: vi.fn(),
  captureQuality: vi.fn(),
  record: vi.fn(),
  segmentGroups: vi.fn(),
  simulatorVolumes: vi.fn(),
  originVolumes: vi.fn(),
  openOriginVolumeFolder: vi.fn(),
  uploadRequest: vi.fn(),
  originList: vi.fn(),
  originContext: vi.fn(),
  originPreview: vi.fn(),
  confirm: vi.fn(),
  segmentList: vi.fn(),
  loader: null as null | (() => Promise<void>),
}))

vi.mock('../src/api', () => ({
  api: {
    overview: mocks.overview,
    instances: mocks.instances,
    targets: mocks.targets,
    captureQuality: mocks.captureQuality,
    record: mocks.record,
    segmentGroups: mocks.segmentGroups,
    simulatorVolumes: mocks.simulatorVolumes,
    originVolumes: mocks.originVolumes,
    openOriginVolumeFolder: mocks.openOriginVolumeFolder,
  },
}))

vi.mock('../src/api/segmentUploads', async (original) => ({
  ...await original<typeof import('../src/api/segmentUploads')>(),
  onLocalConsole: () => window.location.origin === 'http://127.0.0.1:8000',
  request: mocks.uploadRequest,
  segmentUploads: {
    list: mocks.segmentList,
    context: vi.fn(),
    preview: vi.fn(),
    confirm: mocks.confirm,
    detail: vi.fn(),
    resume: vi.fn(),
  },
  originVolumeUploads: {
    list: mocks.originList,
    context: mocks.originContext,
    preview: mocks.originPreview,
    confirm: mocks.confirm,
    detail: vi.fn(),
    resume: vi.fn(),
  },
}))

vi.mock('../src/poller', async (original) => ({
  ...await original<typeof import('../src/poller')>(),
  usePageLoader: (loader: () => Promise<void>) => { mocks.loader = loader },
  refreshNow: vi.fn(),
}))

enableAutoUnmount(afterEach)
afterEach(() => {
  vi.unstubAllGlobals()
  vi.restoreAllMocks()
  connection.ok = null
  connection.system = null
  mocks.loader = null
  for (const fn of Object.values(mocks)) {
    if (typeof fn === 'function' && 'mockReset' in fn) (fn as ReturnType<typeof vi.fn>).mockReset()
  }
})

function makeRouter() {
  return createRouter({
    history: createMemoryHistory(),
    routes: [{ path: '/:p(.*)', component: { template: '<div/>' } }],
  })
}

const sampleTarget: Target = {
  id: '0123456789abcdef0123456789abcdef',
  raw: 'live.douyin.com/12345',
  nickname: '测试主播',
  created_at: 1000,
  updated_at: 1000,
  trusted_status: 'ended',
  observed_status: 'ended',
  observed_at: 1000,
  confirmed_at: 1000,
  auto_record: true,
  simulator_enabled: true,
  origin_stream_enabled: false,
  origin_stream_min_tier: 5,
  origin_stream_max_tier: 5,
  origin_stream: null,
  companion_enabled: false,
  room_id: null,
  anchor_uid: null,
  session_key: null,
  recording_intent: false,
  suppressed: false,
  needs_fix_reason: null,
  note: null,
  attempts: 0,
  retry_at: 0,
  is_retrying: false,
  last_failure_reason: null,
  active_job_id: null,
  active_job_status: null,
}

describe('T113 无模拟器运行态前端提示与保护', () => {
  it('总览在 bypass_only 态展示中性提示条且不产生错误告警', async () => {
    mocks.overview.mockResolvedValue({
      instance_counts: {},
      job_counts: {},
      recording_count: 0,
      pending_count: 0,
      today_finished_segments: 0,
      statistics_timezone: 'Asia/Shanghai',
      generated_at: 1000,
      mumu_mode: 'bypass_only',
      mumu_status_detail: '未检测到 MuMu 模拟器，当前为无模拟器运行态（仅支持原始流、伴随采集与上传平台）',
      alerts: { items: [], total: 0, limit: 20, offset: 0, generated_at: 1000 },
    })
    mocks.instances.mockResolvedValue({ items: [], total: 0, limit: 200, offset: 0, generated_at: 1000 })
    const router = makeRouter()
    await router.push('/')
    const wrapper = mount(OverviewView, { global: { plugins: [ElementPlus, router] } })
    await mocks.loader?.()
    await flushPromises()
    expect(wrapper.text()).toContain('无模拟器运行态')
    expect(wrapper.text()).toContain('无模拟器运行态（不依赖 MuMu 实例）')
    expect(wrapper.find('.el-alert--info').exists()).toBe(true)
    expect(wrapper.find('.el-alert--error').exists()).toBe(false)
  })

  it('新增主播弹窗与主播列表在 bypass_only 态展示默认通道说明、跳过提示并拦截纯模拟器开录', async () => {
    connection.ok = true
    connection.system = {
      scheduler_running: true,
      discovered_instance_count: 0,
      mumu_mode: 'bypass_only',
      mumu_status_detail: '未检测到 MuMu 模拟器',
      service_state: 'running',
      last_tick_at: 1000,
      server_time: 1000,
      service_version: 'test',
      api_version: 1,
      statistics_timezone: 'Asia/Shanghai',
      frontend_available: true,
    }

    const addDialog = mount(AddTargetsDialog, {
      props: { modelValue: true },
      global: { plugins: [ElementPlus], stubs: { teleport: true } },
    })
    await flushPromises()
    expect(addDialog.text()).toContain('默认开启原始流录制并关闭模拟器录制')

    const warn = vi.spyOn(ElMessage, 'warning').mockImplementation(() => ({} as any))
    mocks.targets.mockResolvedValue({ items: [sampleTarget], total: 1, limit: 50, offset: 0, generated_at: 1000 })
    mocks.instances.mockResolvedValue({ items: [], total: 0, limit: 200, offset: 0, generated_at: 1000 })
    mocks.captureQuality.mockResolvedValue({
      default_resolution: '720p',
      default_bitrate: '2M',
      default_max_fps: 30,
      resolution_presets: { '720p': 1280, '1080p': 1920 },
      bitrate_presets: ['2M', '3M', '4M', '6M', '8M'],
      fps_presets: [30, 60],
    })
    const router = makeRouter()
    await router.push('/targets')
    await router.isReady()
    const targetsView = mount(TargetsView, {
      global: { plugins: [ElementPlus, router] },
    })
    await mocks.loader?.()
    await flushPromises()
    expect(targetsView.text()).toContain('未装 MuMu，已跳过')
    const recordBtn = targetsView.findAll('button').find(b => b.text() === '立即开录')!
    await recordBtn.trigger('click')
    expect(warn).toHaveBeenCalledWith(expect.stringContaining('未安装 MuMu'))
    expect(mocks.record).not.toHaveBeenCalled()
  })
})

describe('T112 多源 B 站投稿与原始流分卷双页签', () => {
  it('自动投稿弹窗预选 default_media_source，保存 media_source，并开放纯原始流最近场次手动选择', async () => {
    const account: UploadAccount = { id: 'acc-1', display_name: '甲', remote_user_id: '42' }
    const preview = { session_key: 'room:1200', frozen: false, cancelled: false, clip_count: 1, origin_volume_count: 2 }
    mocks.uploadRequest.mockImplementation(async (path: string, body?: unknown) => {
      if (body) return { enabled: true }
      if (path.endsWith('/settings')) {
        return {
          enabled: true,
          media_source: 'origin_stream',
          default_media_source: 'origin_stream',
          saved: { deployment: 'dep-1', category_id: 171, media_source: 'origin_stream', account },
          deployment: 'dep-1',
          accounts: [account],
          preview,
        }
      }
      if (path.endsWith('/baidu-settings')) {
        return { enabled: false, revision: 0, accounts: [], deployment: null, preview: { session_key: null, session_started: false, delivery_phase: null, locked: false, lock_reason: null, clip_count: 0, origin_active: false, origin_volumes: 0 } }
      }
      return {
        items: [{
          session_key: 'room:1200', started_at: 1000, title: '纯原始流场次',
          status: 'only_record', problem: null, task_id: null,
          can_choose: true, origin_only: true, origin_state: 'finished', origin_volumes: 2,
        }],
      }
    })
    const wrapper = mount(SessionPostingDialog, {
      props: { modelValue: true, targetId: sampleTarget.id, nickname: '测试主播' },
      global: { plugins: [ElementPlus], stubs: { teleport: true, RouterLink: true, ElSelect: true } },
    })
    await flushPromises()
    expect(wrapper.text()).toContain('原始流 2 卷')
    expect(wrapper.text()).toContain('纯原始流')
    expect(wrapper.text()).toContain('选择录像')
    expect(wrapper.text()).not.toContain('纯原始流，不投稿')
    // 切换为「都传」并保存
    const bothRadio = wrapper.findAll('input[type="radio"]').find(el => el.attributes('value') === 'both')!
    await bothRadio.setValue(true)
    await wrapper.get('form').trigger('submit')
    await flushPromises()
    expect(mocks.uploadRequest).toHaveBeenCalledWith(
      `/session-uploads/${sampleTarget.id}/settings`,
      expect.objectContaining({ enabled: true, media_source: 'both' }),
    )
  })

  it('SessionChoicePanel 支持模拟器 + 原始流双源勾选、回放与按模拟器在前排序提交', async () => {
    const account: UploadAccount = { id: 'acc-1', display_name: '甲', remote_user_id: '42' }
    mocks.uploadRequest
      .mockResolvedValueOnce({
        session_key: 'room:1200',
        version: 3,
        snapshot: 'snap-dual',
        name: '双源场次',
        name_source: '开录核实',
        items: [
          { number: 1, path: '001.mp4', selectable: true, interrupted: false, reason: null, quality_flags: [], notes: [], has_audio: true },
        ],
        origin_items: [
          { number: 1, path: '原始流/001.mp4', selectable: true, reason: null, actual_label: '原画', actual_resolution: '1080x1920', duration_sec: 120, size_bytes: 104857600, has_audio: true },
          { number: 2, path: '原始流/002.mp4', selectable: false, reason: '分卷状态异常（failed）' },
        ],
      })
      .mockResolvedValueOnce({ arrangement_id: 'arr-dual' })

    const panel = mount(SessionChoicePanel, {
      props: {
        path: '/session-uploads/' + sampleTarget.id,
        sessionKey: 'room:1200',
        accounts: [account],
        deployment: 'dep-1',
        defaultCategoryId: 171,
      },
      global: { plugins: [ElementPlus] },
    })
    await flushPromises()
    expect(panel.text()).toContain('模拟器切片')
    expect(panel.text()).toContain('原始流分卷')
    expect(panel.text()).toContain('原始流-001')

    const playBtns = panel.findAll('button').filter(b => b.text() === '回看')
    await playBtns[1]!.trigger('click')
    expect(panel.get('video').attributes('src')).toContain('/media/1?session_key=room%3A1200&kind=origin_stream')

    const click = async (label: string) => {
      const btn = panel.findAll('button').find(b => b.text() === label)!
      expect(btn).toBeDefined()
      await btn.trigger('click')
    }
    await click('全选合格片')
    expect(panel.text()).toContain('模拟器 1/1，原始流 1/2')
    const accountSelect = panel.findAllComponents({ name: 'ElSelect' })[0]!
    accountSelect.vm.$emit('update:modelValue', 'acc-1')
    await flushPromises()
    await click('核对合投摘要')
    expect(panel.text()).toContain('P1 · 模拟器-001')
    expect(panel.text()).toContain('P2 · 原始流-001')
    await click('确认合投')
    await flushPromises()
    expect(mocks.uploadRequest).toHaveBeenLastCalledWith(
      `/session-uploads/${sampleTarget.id}/choice`,
      expect.objectContaining({
        action: 'submit',
        selected: [1],
        selected_origin: [1],
      }),
    )
  })

  it('SegmentsView 原始流分卷页签展示分组、定位、回放，并经 SegmentUploadDialog 完成单卷预览确认', async () => {
    vi.stubGlobal('location', { hostname: '127.0.0.1', pathname: '/', origin: 'http://127.0.0.1:8000' })
    connection.system = {
      scheduler_running: true,
      discovered_instance_count: 0,
      mumu_mode: 'bypass_only',
      service_state: 'running',
      last_tick_at: 1000,
      server_time: 1000,
      service_version: 'test',
      api_version: 1,
      statistics_timezone: 'Asia/Shanghai',
      frontend_available: true,
    }
    const group: OriginVolumeGroup = {
      target_id: sampleTarget.id,
      session_key: 'room:1200',
      room_id: '1200',
      nickname: '测试主播',
      target_raw: sampleTarget.raw,
      started_at: 1000,
      updated_at: 1120,
      session_state: 'finished',
      actual_label: '原画',
      actual_resolution: '1080x1920',
      directory: 'D:/recordings/测试主播/场次',
      volume_count: 1,
      published_count: 1,
      failed_count: 0,
      volumes: [{
        volume_index: 1,
        state: 'published',
        file_name: '001.mp4',
        file_path: 'D:/recordings/测试主播/场次/原始流/001.mp4',
        size_bytes: 104857600,
        duration_sec: 120,
        has_audio: true,
        actual_label: '原画',
        source_count: 1,
        sources_cleaned: true,
        io_attempts: 0,
        retry_at: null,
        error_code: null,
        error_detail: null,
        error: null,
        published_at: 1120,
        cleanup_warning: false,
      }],
    }
    mocks.targets.mockResolvedValue({ items: [] })
    mocks.simulatorVolumes.mockResolvedValue({ items: [], total: 0, limit: 50, offset: 0, generated_at: 1000 })
    mocks.originVolumes.mockResolvedValue({ items: [group], total: 1, limit: 50, offset: 0, generated_at: 1000 })
    mocks.originList.mockResolvedValue({ items: [] })
    mocks.openOriginVolumeFolder.mockResolvedValue({ status: 'succeeded', file_path: group.volumes[0]!.file_path, folder_path: 'D:/recordings', revealed: true })
    vi.spyOn(ElMessage, 'success').mockImplementation(() => ({} as any))

    const router = makeRouter()
    await router.push('/segments')
    await router.isReady()
    const view = mount(SegmentsView, {
      global: { plugins: [ElementPlus, router] },
    })
    await mocks.loader?.()
    await flushPromises()
    // bypass_only 且无模拟器切片时自动聚焦原始流分卷页签
    expect(view.text()).toContain('原始流-001')
    expect(view.text()).toContain('共 1 场')

    await view.findAll('button').find(b => b.text() === '定位文件')!.trigger('click')
    expect(mocks.openOriginVolumeFolder).toHaveBeenCalledWith(sampleTarget.id, 'room:1200', 1)

    await view.findAll('button').find(b => b.text() === '回看')!.trigger('click')
    expect(view.get('video').attributes('src')).toBe(`/api/uploads/origin-volumes/media/${sampleTarget.id}/room%3A1200/1`)

    // 单卷原始流上传走 originVolumeUploads.context -> preview -> confirm
    const account: UploadAccount = { id: 'acc-1', display_name: '甲', remote_user_id: '42' }
    const form = { title: '测试主播｜原始流-001', description: '', tags: ['直播回放'], category_id: 171, copyright: 2 as const, source: '转载', publish_mode: 'self_only' as const }
    mocks.originContext.mockResolvedValue({ deployment: 'dep-1', accounts: [account], account_id: 'acc-1', filename: '原始流-001.mp4', duration_sec: 120, quality_flags: [], saved_offline_tail: false, defaults: form })
    mocks.originPreview.mockResolvedValue({ ticket: 'tk-origin', expires_at: '2026-12-22', work: form, options: form, video: '原始流/001.mp4', account, quality_flags: [], warnings: [], media_url: '/api/uploads/preview/tk-origin/media' })
    mocks.confirm.mockResolvedValue({ id: 'arr-1', work_id: 'w-1', task_id: null, automatic: false, rejected: false, can_continue: false, can_revise: false, observed: null, problem: null })

    const dialog = mount(SegmentUploadDialog, {
      global: {
        plugins: [ElementPlus, router],
        stubs: { ElDialog: { props: ['modelValue'], template: '<div v-if="modelValue"><slot /></div>' } },
      },
    })
    dialog.vm.show({ asset_kind: 'origin_stream', target_id: sampleTarget.id, session_key: 'room:1200', volume_index: 1 })
    await flushPromises()
    expect(mocks.originContext).toHaveBeenCalledTimes(1)
    await dialog.get('form').trigger('submit')
    await flushPromises()
    expect(mocks.originPreview).toHaveBeenCalledTimes(1)
    expect(dialog.text()).toContain('原始流/001.mp4')
    await dialog.findAll('button').find(b => b.text() === '确认安排')!.trigger('click')
    await flushPromises()
    expect(mocks.confirm).toHaveBeenCalledWith('tk-origin', false)
  })
})
