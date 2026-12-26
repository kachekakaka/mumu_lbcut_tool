import { afterEach, describe, expect, it, vi } from 'vitest'
import { enableAutoUnmount, flushPromises, mount } from '@vue/test-utils'
import ElementPlus from 'element-plus'
import { createMemoryHistory, createRouter } from 'vue-router'
import CompanionSettingsDialog from '../src/components/CompanionSettingsDialog.vue'
import CompanionItemsDialog from '../src/components/CompanionItemsDialog.vue'
import SessionPostingDialog from '../src/components/SessionPostingDialog.vue'
import SegmentUploadDialog from '../src/components/SegmentUploadDialog.vue'
import TargetsView from '../src/views/TargetsView.vue'
import SegmentsView from '../src/views/SegmentsView.vue'
import { api } from '../src/api'
import { companionApi, DEFAULT_COMPANION_ITEMS } from '../src/api/companion'
import * as segmentUploadsMod from '../src/api/segmentUploads'
import { connection } from '../src/poller'
import type { Instance, OriginVolumeGroup, Segment, Target } from '../src/api/types'

enableAutoUnmount(afterEach)
afterEach(() => {
  vi.restoreAllMocks()
  vi.unstubAllGlobals()
  connection.ok = null
  connection.system = null
})

function makeRouter() {
  return createRouter({
    history: createMemoryHistory(),
    routes: [{ path: '/:p(.*)', component: { template: '<div/>' } }],
  })
}

function makeTarget(extra: Partial<Target> = {}): Target {
  return {
    id: '0123456789abcdef0123456789abcdef',
    raw: 'https://live.douyin.com/111',
    nickname: '测试主播',
    created_at: 1,
    updated_at: 1,
    trusted_status: 'live',
    observed_status: 'live',
    observed_at: 1,
    confirmed_at: 1,
    auto_record: true,
    simulator_enabled: true,
    priority: 2,
    bound_vmindex: null,
    bound_instance_name: null,
    bound_instance_status: null,
    simulator_resolution_override: null,
    effective_simulator_resolution: '720p',
    simulator_bitrate_override: null,
    effective_simulator_bitrate: '2M',
    simulator_fps_override: null,
    effective_simulator_fps: 30,
    companion_enabled: true,
    companion_items_override: null,
    effective_companion_items: { ...DEFAULT_COMPANION_ITEMS },
    companion_needs_login: true,
    origin_stream_enabled: false,
    origin_stream_min_tier: 5,
    origin_stream_max_tier: 5,
    origin_stream: null,
    room_id: '7001',
    anchor_uid: '8001',
    session_key: 'room:7001',
    recording_intent: true,
    suppressed: false,
    needs_fix_reason: null,
    note: null,
    attempts: 0,
    retry_at: 0,
    is_retrying: false,
    last_failure_reason: null,
    active_job_id: null,
    active_job_status: null,
    active_job_vmindex: null,
    active_job_error_reason: null,
    ...extra,
  }
}

describe('T116 伴随设置胶囊 Tab、全选/仅纯游客与需登录单标', () => {
  it('CompanionSettingsDialog 默认停在「采集项」胶囊 Tab，支持全选/仅纯游客且仅给登录项打需登录标', async () => {
    vi.stubGlobal('location', { origin: segmentUploadsMod.CONSOLE_ORIGIN, hostname: '127.0.0.1' })
    vi.spyOn(companionApi, 'getSettings').mockResolvedValue({
      thousand_interval_sec: 60,
      audience34_interval_sec: 120,
      audience30_interval_sec: 30,
      http_min_interval_sec: 1.5,
      merge_grace_sec: 300,
      save_raw_archive: true,
      default_items: { ...DEFAULT_COMPANION_ITEMS },
      credential: {
        mode: null,
        state: 'unconfigured',
        collector_uid: null,
        nickname: null,
        source_path: null,
        verified_at: null,
        last_error: null,
      },
    })
    const saveSpy = vi.spyOn(companionApi, 'saveSettings').mockResolvedValue({
      thousand_interval_sec: 60,
      audience34_interval_sec: 120,
      audience30_interval_sec: 30,
      http_min_interval_sec: 1.5,
      merge_grace_sec: 300,
      save_raw_archive: true,
      default_items: { ...DEFAULT_COMPANION_ITEMS, gift: false, rank_thousand: false },
      credential: {
        mode: null,
        state: 'unconfigured',
        collector_uid: null,
        nickname: null,
        source_path: null,
        verified_at: null,
        last_error: null,
      },
    })

    const wrapper = mount(CompanionSettingsDialog, {
      attachTo: document.body,
      props: { modelValue: true },
      global: { plugins: [ElementPlus], stubs: { teleport: true } },
    })
    await flushPromises()

    // 三个胶囊 Tab，默认激活「采集项」，不渲染顶部整块黄色提示条和「纯游客」标签
    const tabs = wrapper.findAll('[role="tab"]')
    expect(tabs.map((t) => t.text().trim())).toEqual(['采集项', '网页凭据', '周期与合场'])
    expect(tabs[0]!.attributes('aria-selected')).toBe('true')
    expect(wrapper.text()).not.toContain('需登录凭据（缺凭据时自动降级纯游客保底）')
    expect(wrapper.findAll('.login-pill').map((el) => el.text().trim())).toEqual(['需登录', '需登录'])

    // 点击「仅纯游客」并保存，礼物与千钻排行置 false，其余 7 项为 true
    const guestBtn = wrapper.findAll('button').find((b) => b.text().trim() === '仅纯游客')!
    expect(guestBtn).toBeDefined()
    await guestBtn.trigger('click')
    await wrapper.get('form').trigger('submit')
    await flushPromises()
    expect(saveSpy).toHaveBeenCalledWith(expect.objectContaining({
      default_items: expect.objectContaining({
        chat: true, member: true, social: true, fansclub: true,
        rank_34: true, rank_30: true, like_visitors: true,
        gift: false, rank_thousand: false,
      }),
    }))

    // 点击「全选」后再切到「网页凭据」和「周期与合场」
    const allBtn = wrapper.findAll('button').find((b) => b.text().trim() === '全选')!
    await allBtn.trigger('click')
    await tabs[1]!.trigger('click')
    await flushPromises()
    expect(wrapper.find('textarea').exists()).toBe(true)

    await tabs[2]!.trigger('click')
    await flushPromises()
    expect(wrapper.text()).toContain('约 5 分钟')
    expect(wrapper.text()).toContain('原始报文留存')
  })

  it('CompanionItemsDialog 提供全选/仅纯游客按钮并移除纯游客标签', async () => {
    const target = makeTarget()
    const wrapper = mount(CompanionItemsDialog, {
      attachTo: document.body,
      props: { modelValue: true, target, writable: true, busy: false },
      global: { plugins: [ElementPlus], stubs: { teleport: true } },
    })
    await flushPromises()

    expect(wrapper.findAll('.login-pill').map((el) => el.text().trim())).toEqual(['需登录', '需登录'])
    const guestBtn = wrapper.findAll('button').find((b) => b.text().trim() === '仅纯游客')!
    expect(guestBtn).toBeDefined()
    await guestBtn.trigger('click')
    const saveBtn = wrapper.findAll('button').find((b) => b.text().trim() === '保存设置')!
    await saveBtn.trigger('click')
    const emitted = wrapper.emitted('save')?.[0]?.[0] as { override: Record<string, boolean> | null }
    expect(emitted.override).toEqual(expect.objectContaining({
      gift: false,
      rank_thousand: false,
      chat: true,
      rank_34: true,
      rank_30: true,
    }))
  })
})

describe('T117 主播表模拟器列收拢与设置小弹窗', () => {
  it('将模拟器/优先级/绑定模拟器/清晰度收拢为单一「模拟器」列，点设置弹出小窗修改', async () => {
    connection.ok = true
    connection.system = {
      scheduler_running: true,
      discovered_instance_count: 2,
      service_state: 'running',
      last_tick_at: 1,
      server_time: 10,
      service_version: '0.2.0',
      api_version: 1,
      statistics_timezone: 'Asia/Shanghai',
      frontend_available: true,
    }
    vi.spyOn(api, 'system').mockResolvedValue(connection.system)
    vi.spyOn(api, 'targets').mockResolvedValue({
      items: [makeTarget({
        priority: 1,
        bound_vmindex: 2,
        bound_instance_name: '二号机',
        simulator_resolution_override: '1080p',
        effective_simulator_resolution: '1080p',
        simulator_bitrate_override: '6M',
        effective_simulator_bitrate: '6M',
        simulator_fps_override: 30,
        effective_simulator_fps: 30,
      })],
      total: 1, limit: 50, offset: 0, generated_at: 10,
    })
    vi.spyOn(api, 'instances').mockResolvedValue({
      items: [{
        vmindex: 2, name: '二号机', status: 'idle', enabled: true,
        douyin_logged_in: false, login_expired_at: null, login_expired_reason: null,
        job_id: null, reason: null, updated_at: 1, target_id: null, nickname: null,
      } as Instance],
      total: 1, limit: 200, offset: 0, generated_at: 10,
    })
    vi.spyOn(api, 'captureQuality').mockResolvedValue({
      default_resolution: '720p',
      default_bitrate: '2M',
      default_max_fps: 30,
      resolution_presets: { '720p': 1280, '1080p': 1920 },
      bitrate_presets: ['2M', '3M', '4M', '6M', '8M'],
      fps_presets: [30, 60],
    })
    const setPrioritySpy = vi.spyOn(api, 'setPriority').mockResolvedValue({ command_id: 'c1', status: 'succeeded' })

    const router = makeRouter()
    await router.push('/targets')
    await router.isReady()
    const view = mount(TargetsView, {
      global: { plugins: [ElementPlus, router] },
    })
    await flushPromises()

    const headers = view.findAll('th').map((th) => th.text().trim())
    expect(headers).toContain('模拟器')
    expect(headers).not.toContain('优先级')
    expect(headers).not.toContain('绑定模拟器')
    expect(headers).not.toContain('清晰度')

    // 表格单元格内直接展示紧凑摘要（T160：优先级前缀 + 高/中/低）
    expect(view.text()).toContain('优先级:中 · 1080P/6M/30fps · 二号机 (#2)')

    // 点击「设置」打开轻量小弹窗并修改优先级
    const simSettingsBtn = view.findAll('button').find((b) => b.text().trim() === '设置')!
    expect(simSettingsBtn).toBeDefined()
    await simSettingsBtn.trigger('click')
    await flushPromises()

    const priSelect = view.get('select[aria-label="优先级"]')
    await priSelect.setValue('0')
    await flushPromises()
    expect(setPrioritySpy).toHaveBeenCalledWith('0123456789abcdef0123456789abcdef', 0, expect.any(String))
  })
})

describe('T124 自动投稿与网盘双 Tab + 常驻最近场次，T126 简介预填房间标题', () => {
  it('SessionPostingDialog 上方分 B 站投稿 / 百度网盘双 Tab，下方常驻最近场次', async () => {
    vi.stubGlobal('location', { origin: segmentUploadsMod.CONSOLE_ORIGIN, hostname: '127.0.0.1' })
    const fetchMock = vi.fn(async (url: string) => {
      if (url.endsWith('/settings')) {
        return { ok: true, json: async () => ({ enabled: false, saved: null, deployment: 'd1', accounts: [] }) }
      }
      if (url.endsWith('/baidu-settings')) {
        return {
          ok: true,
          json: async () => ({
            enabled: false, revision: 0, saved: null, deployment: 'd1', accounts: [],
            preview: { session_key: null, session_started: false, delivery_phase: null, locked: false, lock_reason: null, clip_count: 0, origin_active: false, origin_volumes: 0 },
          }),
        }
      }
      return {
        ok: true,
        json: async () => ({
          items: [{ session_key: 'room:1', started_at: 1000, title: '常驻场次标题', status: 'only_record', problem: null, task_id: null, origin_only: false, origin_state: null, origin_volumes: 0 }],
        }),
      }
    })
    vi.stubGlobal('fetch', fetchMock)

    const wrapper = mount(SessionPostingDialog, {
      attachTo: document.body,
      props: { modelValue: true, targetId: '0123456789abcdef0123456789abcdef', nickname: '主播甲' },
      global: { plugins: [ElementPlus], stubs: { teleport: true, RouterLink: true } },
    })
    await flushPromises()

    const tabs = wrapper.findAll('[role="tab"]')
    expect(tabs.map((t) => t.text().trim())).toEqual(['B 站投稿', '百度网盘'])
    expect(wrapper.text()).toContain('最近场次')
    expect(wrapper.text()).toContain('常驻场次标题')

    // 切到百度网盘 Tab 后最近场次依然可见
    await tabs[1]!.trigger('click')
    await flushPromises()
    expect(wrapper.text()).toContain('自动上传整场')
    expect(wrapper.text()).toContain('常驻场次标题')
  })

  it('SegmentUploadDialog 展示接口预填的本场房间标题简介且双列紧凑布局', async () => {
    vi.stubGlobal('location', { origin: segmentUploadsMod.CONSOLE_ORIGIN, hostname: '127.0.0.1' })
    const form = {
      title: '主播甲｜原始流-001',
      description: '少爷 少奶奶开播了',
      tags: ['直播回放'],
      category_id: 171,
      copyright: 2 as const,
      source: '转载',
      publish_mode: 'self_only' as const,
    }
    vi.spyOn(segmentUploadsMod.originVolumeUploads, 'context').mockResolvedValue({
      deployment: 'd1',
      accounts: [{ id: 'a1', display_name: '甲', remote_user_id: '42' }],
      account_id: 'a1',
      filename: '原始流-001.mp4',
      duration_sec: 120,
      saved_offline_tail: false,
      quality_flags: [],
      defaults: form,
    })
    const router = makeRouter()
    const wrapper = mount(SegmentUploadDialog, {
      global: {
        plugins: [ElementPlus, router],
        stubs: { ElDialog: { props: ['modelValue'], template: '<div v-if="modelValue"><slot /></div>' } },
      },
    })
    wrapper.vm.show({
      asset_kind: 'origin_stream',
      target_id: '0123456789abcdef0123456789abcdef',
      session_key: 'room:1',
      volume_index: 1,
    })
    await flushPromises()
    expect((wrapper.get('textarea').element as HTMLTextAreaElement).value).toBe('少爷 少奶奶开播了')
    expect(wrapper.find('.upload-grid-2').exists()).toBe(true)
  })
})

describe('T125 切片与原始流分卷右侧非遮罩竖屏侧边回看', () => {
  it('桌面端点击切片或原始流回看在右侧展开侧边播放栏，支持直接切卷与关闭恢复', async () => {
    vi.stubGlobal('location', { hostname: '127.0.0.1', pathname: '/', origin: 'http://127.0.0.1:8000' })
    const seg1: Segment = {
      job_id: '0123456789abcdef0123456789abcdef',
      target_id: 't1', nickname: '主播甲', target_raw: 'raw', segment_index: 1, status: 'finished',
      file_path: 'D:/001.mp4', duration_sec: 120, file_size_mb: 20, is_final: false, reason: null,
      created_at: 100, started_at: 100, ended_at: 220, updated_at: 220, saved_offline_tail: false, quality_flags: [],
    }
    const seg2: Segment = { ...seg1, segment_index: 2, file_path: 'D:/002.mp4' }
    const originGroup: OriginVolumeGroup = {
      target_id: '0123456789abcdef0123456789abcdef', session_key: 'room:1', room_id: '1',
      nickname: '主播甲', target_raw: 'raw', started_at: 100, updated_at: 220, session_state: 'finished',
      actual_label: '原画', actual_resolution: '720x1280', directory: 'D:/r',
      volume_count: 2, published_count: 2, failed_count: 0,
      volumes: [
        { volume_index: 1, state: 'published', file_name: '001.mp4', file_path: 'D:/r/001.mp4', size_bytes: 1000, duration_sec: 60, has_audio: true, actual_label: '原画', source_count: 1, sources_cleaned: true, io_attempts: 0, retry_at: null, error_code: null, error_detail: null, error: null, published_at: 160, cleanup_warning: false },
        { volume_index: 2, state: 'published', file_name: '002.mp4', file_path: 'D:/r/002.mp4', size_bytes: 1000, duration_sec: 60, has_audio: true, actual_label: '原画', source_count: 1, sources_cleaned: true, io_attempts: 0, retry_at: null, error_code: null, error_detail: null, error: null, published_at: 220, cleanup_warning: false },
      ],
    }
    const simGroup = {
      target_id: '0123456789abcdef0123456789abcdef', session_key: 'room:1', room_id: '1',
      nickname: '主播甲', target_raw: 'raw', started_at: 100, updated_at: 220,
      merge_state: 'completed', merge_due_at: null, job_ids: [seg1.job_id],
      latest_job_id: seg1.job_id, latest_job_status: 'finished',
      volume_count: 2, published_count: 2, review_count: 0, degraded_count: 0, pending_volume_count: 0,
      staged_count: 0, staged_review_count: 0, active_segment_count: 0, has_quality_flags: false,
      volumes: [
        { volume_index: 1, batch_seq: 1, kind: 'normal', state: 'published', file_name: '001.mp4', file_path: 'D:/001.mp4', size_bytes: 20971520, duration_sec: 120, has_audio: true, contains_interrupted: false, degraded_from_merge: false, source_count: 1, sources_cleaned: true, io_attempts: 0, retry_at: null, error_code: null, error_detail: null, error: null, published_at: 160, cleanup_warning: false, quality_flags: [], source_segments: [], can_upload: true, can_play: true, can_recheck: false },
        { volume_index: 2, batch_seq: 1, kind: 'normal', state: 'published', file_name: '002.mp4', file_path: 'D:/002.mp4', size_bytes: 20971520, duration_sec: 120, has_audio: true, contains_interrupted: false, degraded_from_merge: false, source_count: 1, sources_cleaned: true, io_attempts: 0, retry_at: null, error_code: null, error_detail: null, error: null, published_at: 220, cleanup_warning: false, quality_flags: [], source_segments: [], can_upload: true, can_play: true, can_recheck: false },
      ],
      staged_segments: [],
    }
    vi.spyOn(api, 'targets').mockResolvedValue({ items: [], total: 0, limit: 200, offset: 0, generated_at: 10 })
    vi.spyOn(api, 'simulatorVolumes').mockResolvedValue({
      items: [simGroup],
      total: 1, limit: 50, offset: 0, generated_at: 10,
    })
    vi.spyOn(api, 'originVolumes').mockResolvedValue({ items: [originGroup], total: 1, limit: 50, offset: 0, generated_at: 10 })
    vi.spyOn(segmentUploadsMod.simulatorVolumeUploads, 'list').mockResolvedValue({ items: [] })
    vi.spyOn(segmentUploadsMod.originVolumeUploads, 'list').mockResolvedValue({ items: [] })

    const router = makeRouter()
    await router.push('/segments')
    await router.isReady()
    const view = mount(SegmentsView, { global: { plugins: [ElementPlus, router] } })
    await flushPromises()

    // 初始无侧边栏
    expect(view.find('aside.segments-player-aside').exists()).toBe(false)

    // 模拟器成片点「回看」展开侧栏，自动精简次要列并支持直接切到第 2 卷
    const playBtns = view.findAll('button').filter((b) => b.text().trim() === '回看')
    expect(playBtns.length).toBeGreaterThanOrEqual(2)
    expect(view.text()).toContain('来源分段')
    await playBtns[0]!.trigger('click')
    await flushPromises()
    expect(view.find('aside.segments-player-aside').exists()).toBe(true)
    expect(view.get('aside.segments-player-aside video').attributes('src')).toBe(
      `/api/uploads/simulator-volumes/media/${simGroup.target_id}/room%3A1/1`,
    )
    expect(view.findAll('th').map((th) => th.text().trim())).not.toContain('来源分段')

    // 直接切到第 2 卷
    const nextPlayBtn = view.findAll('button').find((b) => b.text().trim() === '回看')
    expect(nextPlayBtn).toBeDefined()
    await nextPlayBtn!.trigger('click')
    await flushPromises()
    expect(view.get('aside.segments-player-aside video').attributes('src')).toBe(
      `/api/uploads/simulator-volumes/media/${simGroup.target_id}/room%3A1/2`,
    )

    // 点击侧栏关闭按钮后恢复全宽并恢复全部列
    await view.get('aside.segments-player-aside button[aria-label="关闭回看"]').trigger('click')
    await flushPromises()
    expect(view.find('aside.segments-player-aside').exists()).toBe(false)
    expect(view.findAll('th').map((th) => th.text().trim())).toContain('来源分段')
  })
})
