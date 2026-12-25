import { afterEach, describe, expect, it, vi } from 'vitest'
import { enableAutoUnmount, flushPromises, mount } from '@vue/test-utils'
import ElementPlus from 'element-plus'
import { createMemoryHistory, createRouter } from 'vue-router'
import RoomsView from '../src/views/RoomsView.vue'
import { startPolling, stopPolling } from '../src/poller'

const mockMainApi = vi.hoisted(() => ({
  system: vi.fn(),
  targets: vi.fn(),
}))

const mockRoomsApi = vi.hoisted(() => ({
  list: vi.fn(),
  summary: vi.fn(),
  messages: vi.fn(),
  ranks: vi.fn(),
  visitors: vi.fn(),
  pk: vi.fn(),
  visitorCard: vi.fn(),
  openFolder: vi.fn(),
}))

vi.mock('../src/api', () => ({ api: mockMainApi }))
vi.mock('../src/api/rooms', async (original) => ({
  ...(await original<typeof import('../src/api/rooms')>()),
  roomsApi: mockRoomsApi,
}))

enableAutoUnmount(afterEach)

function setDocumentHidden(hidden: boolean) {
  Object.defineProperty(document, 'hidden', { configurable: true, get: () => hidden })
  document.dispatchEvent(new Event('visibilitychange'))
}

function baseSummary(overrides: Record<string, any> = {}) {
  return {
    room: {
      target_id: 't-1',
      room_id: '7100',
      nickname: '水位测试主播',
      web_rid: '7100',
      is_live: true,
      finalizing: false,
      pending_segments: 0,
      pending_reason: null,
      state: 'collecting',
      directory_ready: true,
      index_incomplete: false,
      started_at: 1765400400,
      ended_at: null,
      duration_sec: 120,
      data_updated_at: 1765400520,
      thousand_changes: 2,
      audience34_changes: 3,
      audience30_changes: 1,
      audience30_updated_at: 1765400500,
      like_visitor_count: 5,
      channel_mode: 'ws_auth',
      effective_items: null,
      last_error: null,
      has_partial_line_skipped: false,
      ...(overrides.room ?? {}),
    },
    metrics: {
      chat_count: 10,
      emoji_chat_count: 2,
      total_chat_count: 12,
      standard_gift_groups: 1,
      light_gift_count: 0,
      standard_gift_diamonds: 100,
      light_gift_diamonds: 0,
      estimated_total_diamonds: 100,
      gift_sender_count: 1,
      member_events: 50,
      unique_member_users: 40,
      social_count: 0,
      fansclub_count: 0,
      thousand_count: 10,
      thousand_supplement_count: 0,
      thousand_online_count: 8,
      audience34_count: 34,
      audience30_count: 30,
      like_visitor_count: 5,
      gap_count: 0,
      gap_total_sec: 0,
      total_messages: 63,
      effective_messages: 13,
      ...(overrides.metrics ?? {}),
    },
    type_counts: {
      chat: 10,
      emoji_chat: 2,
      gift: 1,
      light_gift: 0,
      member: 50,
      social: 0,
      fansclub: 0,
      thousand_milestone: 0,
      pk: 0,
      ...(overrides.type_counts ?? {}),
    },
    pk_summary: {
      battle_count: 0,
      active_battle: null,
      ...(overrides.pk_summary ?? {}),
    },
    bucket_sec: 60,
    buckets: [],
    highlights: [],
    top_gifters: [],
    segments: [],
    origin_volumes: [],
    gaps: [],
    generated_at: 1765400520,
  }
}

afterEach(() => {
  stopPolling()
  setDocumentHidden(false)
  vi.useRealTimers()
  Object.values(mockMainApi).forEach((fn) => fn.mockReset())
  Object.values(mockRoomsApi).forEach((fn) => fn.mockReset())
})

describe('T152：后台暂停全局轮询与房间页按水位指纹增量刷新', () => {
  it('poller 切后台完全暂停周期请求，切回前台立即补刷并恢复 2s 节拍', async () => {
    vi.useFakeTimers()
    setDocumentHidden(false)
    mockMainApi.system.mockResolvedValue({
      scheduler_running: true,
      discovered_instance_count: 0,
      service_state: 'running',
      last_tick_at: 1000,
      server_time: 1000,
      upload_retry_available: false,
      service_version: '0.2.0',
      api_version: 1,
      statistics_timezone: 'Asia/Shanghai',
      frontend_available: true,
    })

    startPolling()
    await flushPromises()
    expect(mockMainApi.system).toHaveBeenCalledTimes(1)

    // 前台 2s 自动刷新一次
    await vi.advanceTimersByTimeAsync(2000)
    await flushPromises()
    expect(mockMainApi.system).toHaveBeenCalledTimes(2)

    // 切到后台，推进 60 秒预期 0 次新请求
    setDocumentHidden(true)
    await vi.advanceTimersByTimeAsync(60000)
    await flushPromises()
    expect(mockMainApi.system).toHaveBeenCalledTimes(2)

    // 切回前台，立即触发 1 次补刷并恢复 2s 周期
    setDocumentHidden(false)
    await flushPromises()
    expect(mockMainApi.system).toHaveBeenCalledTimes(3)

    await vi.advanceTimersByTimeAsync(2000)
    await flushPromises()
    expect(mockMainApi.system).toHaveBeenCalledTimes(4)
  })

  it('RoomsView 在播静默期仅发 1 路 summary，局部水位变动只刷对应子面板，手动刷新全量强刷', async () => {
    vi.useFakeTimers()
    setDocumentHidden(false)

    let currentSummary = baseSummary()
    mockRoomsApi.list.mockResolvedValue({
      items: [{ target_id: 't-1', room_id: '7100', nickname: '水位测试主播', is_live: true, finalizing: false, state: 'collecting', started_at: 1765400400, total_messages: 63 }],
      total: 1,
      limit: 100,
      offset: 0,
    })
    mockRoomsApi.summary.mockImplementation(async () => currentSummary)
    mockRoomsApi.messages.mockResolvedValue({ items: [], total: 0, offset: 0, limit: 100 })
    mockRoomsApi.ranks.mockResolvedValue({ source: 'thousand', snapshot: { change_seq: 2, entries: [] }, history: [] })
    mockRoomsApi.visitors.mockResolvedValue({ items: [], total: 0, room_total: 0, active_total: 0, available: true, sealed: false })
    mockRoomsApi.pk.mockResolvedValue({ battle_count: 0, battles: [], selected_battle: null })

    const router = createRouter({
      history: createMemoryHistory(),
      routes: [{ path: '/rooms/:targetId?/:roomId?', component: RoomsView }],
    })
    await router.push('/rooms/t-1/7100')
    await router.isReady()

    const wrapper = mount(RoomsView, {
      global: { plugins: [ElementPlus, router], stubs: { RoomTrendChart: true } },
    })
    await flushPromises()

    // 首次进房全量加载后清空计数
    mockRoomsApi.summary.mockClear()
    mockRoomsApi.messages.mockClear()
    mockRoomsApi.ranks.mockClear()
    mockRoomsApi.list.mockClear()

    // 1) 静默期 5s 自动轮询：只发 1 路 summary，主公屏/进场/榜单/列表全部 0 请求
    await vi.advanceTimersByTimeAsync(5000)
    await flushPromises()
    expect(mockRoomsApi.summary).toHaveBeenCalledTimes(1)
    expect(mockRoomsApi.messages).toHaveBeenCalledTimes(0)
    expect(mockRoomsApi.ranks).toHaveBeenCalledTimes(0)
    expect(mockRoomsApi.list).toHaveBeenCalledTimes(0)

    // 2) 仅进场数 +3：只拉 summary + member 进场小窗，不刷主公屏与榜单
    currentSummary = baseSummary({
      metrics: { member_events: 53, unique_member_users: 43, total_messages: 66 },
      type_counts: { member: 53 },
    })
    await vi.advanceTimersByTimeAsync(5000)
    await flushPromises()
    expect(mockRoomsApi.summary).toHaveBeenCalledTimes(2)
    const memberCalls = mockRoomsApi.messages.mock.calls.filter((c) => c[2]?.types === 'member')
    const mainCallsAfterMember = mockRoomsApi.messages.mock.calls.filter((c) => c[2]?.types !== 'member')
    expect(memberCalls).toHaveLength(1)
    expect(mainCallsAfterMember).toHaveLength(0)
    expect(mockRoomsApi.ranks).toHaveBeenCalledTimes(0)
    expect(mockRoomsApi.list).toHaveBeenCalledTimes(0)

    // 3) 仅千钻榜变动（thousand_changes 2 -> 3）：只刷 summary + ranks('thousand')，不刷主公屏与进场
    mockRoomsApi.summary.mockClear()
    mockRoomsApi.messages.mockClear()
    mockRoomsApi.ranks.mockClear()
    currentSummary = baseSummary({
      room: { thousand_changes: 3 },
      metrics: { member_events: 53, unique_member_users: 43, total_messages: 66, thousand_count: 11 },
      type_counts: { member: 53 },
    })
    await vi.advanceTimersByTimeAsync(5000)
    await flushPromises()
    expect(mockRoomsApi.summary).toHaveBeenCalledTimes(1)
    expect(mockRoomsApi.ranks).toHaveBeenCalledTimes(1)
    expect(mockRoomsApi.messages).toHaveBeenCalledTimes(0)

    // 4) 切后台推进 30 秒：0 请求；切回前台立刻补刷 1 次 summary
    mockRoomsApi.summary.mockClear()
    setDocumentHidden(true)
    await vi.advanceTimersByTimeAsync(30000)
    await flushPromises()
    expect(mockRoomsApi.summary).toHaveBeenCalledTimes(0)

    setDocumentHidden(false)
    await flushPromises()
    expect(mockRoomsApi.summary).toHaveBeenCalledTimes(1)

    // 5) 手动点击「刷新」按钮：即使水位未变也全量强刷（summary + 主公屏 + 榜单）
    mockRoomsApi.summary.mockClear()
    mockRoomsApi.messages.mockClear()
    mockRoomsApi.ranks.mockClear()
    const refreshBtn = wrapper.findAll('button').find((b) => b.text().trim() === '刷新')
    expect(refreshBtn).toBeTruthy()
    await refreshBtn!.trigger('click')
    await flushPromises()
    expect(mockRoomsApi.summary).toHaveBeenCalledTimes(1)
    expect(mockRoomsApi.ranks).toHaveBeenCalledTimes(1)
    expect(mockRoomsApi.messages.mock.calls.filter((c) => c[2]?.types !== 'member')).toHaveLength(1)
  })
})
