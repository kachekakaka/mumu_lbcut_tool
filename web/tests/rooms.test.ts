import { afterEach, describe, expect, it, vi } from 'vitest'
import { enableAutoUnmount, flushPromises, mount } from '@vue/test-utils'
import ElementPlus from 'element-plus'
import { createMemoryHistory, createRouter } from 'vue-router'
import { buildTrendChartOption, resolveBucketWindowFromClick } from '../src/rooms/chartOption'
import {
  DEFAULT_MESSAGE_TYPES,
  eventTypeLabel,
  fmtGiftSummary,
  fmtRankDiff,
  fmtSegmentOffset,
  fmtShortMinute,
  fmtUserDisplay,
  rankPrivacyBadge,
  stableHistoryKey,
} from '../src/rooms/formatting'
import type { RoomBucket, RoomGapSpan, RoomSegmentSpan } from '../src/api/rooms'
import RoomsView from '../src/views/RoomsView.vue'
import RoomRankPanel from '../src/components/RoomRankPanel.vue'
import TargetsView from '../src/views/TargetsView.vue'

const mockLocal = vi.hoisted(() => ({ value: true }))
const mockMainApi = vi.hoisted(() => ({
  system: vi.fn(),
  targets: vi.fn(),
  overview: vi.fn(),
  instances: vi.fn(),
}))
const mockRoomsApi = vi.hoisted(() => ({
  list: vi.fn(),
  summary: vi.fn(),
  messages: vi.fn(),
  ranks: vi.fn(),
  visitors: vi.fn(),
  visitorCard: vi.fn(),
  openFolder: vi.fn(),
}))

vi.mock('../src/api', () => ({ api: mockMainApi }))

vi.mock('../src/api/segmentUploads', async (original) => ({
  ...(await original<typeof import('../src/api/segmentUploads')>()),
  onLocalConsole: () => mockLocal.value,
}))

vi.mock('../src/api/rooms', async (original) => ({
  ...(await original<typeof import('../src/api/rooms')>()),
  roomsApi: mockRoomsApi,
}))

enableAutoUnmount(afterEach)
afterEach(() => {
  vi.useRealTimers()
  mockLocal.value = true
  Object.values(mockMainApi).forEach((fn) => fn.mockReset())
  Object.values(mockRoomsApi).forEach((fn) => fn.mockReset())
})

describe('房间数据纯逻辑：格式化与 ECharts 图表配置', () => {
  it('没有昵称时跳过占位账号，同时保留本场有效名和当时显示名', () => {
    const user = { uid: '111111', sec_uid: null, webcast_uid: 'abc', nickname: null, desensitized_nickname: null, mystery_man: 1 }
    expect(fmtUserDisplay(user)).toBe('未知观众')
    expect(fmtUserDisplay({ ...user, uid: '123' })).toBe('UID:123')
    expect(fmtUserDisplay({ ...user, nickname: '真实昵称', mystery_man: 2 })).toBe('神秘人（真实昵称）')
    expect(fmtUserDisplay({ ...user, display_name: '普通', nickname: '新名' })).toBe('普通')
    expect(fmtUserDisplay({ ...user, display_name: '🗽*＊', nickname: '自由女神' })).toBe('🗽*＊（自由女神）')
    expect(fmtUserDisplay({ ...user, display_name: 'dou1229', nickname: '新名' })).toBe('dou1229')
    expect(fmtUserDisplay({ ...user, display_name: 'dou1229', hidden: true, nickname: '新名' })).toBe('dou1229（新名）')
    // T114：任意前缀神秘人/匿名马甲双显、rank_hidden 明文不重复加括号、dou+数字回填有效号可双显且可查历史
    expect(fmtUserDisplay({ ...user, display_name: '奇特神秘甲', mystery_man: 2, nickname: '张三' })).toBe('奇特神秘甲（张三）')
    expect(fmtUserDisplay({ ...user, display_name: '匿名风筝', is_anonymous: true, nickname: '李四' })).toBe('匿名风筝（李四）')
    expect(fmtUserDisplay({ ...user, display_name: '明文榜隐', rank_hidden: true, hidden: true, nickname: '明文榜隐' })).toBe('明文榜隐')
    expect(fmtUserDisplay({ ...user, display_name: '明文榜隐旧', rank_hidden: true, hidden: true, nickname: '明文榜隐新' })).toBe('明文榜隐旧')
    const backfilledDou = { ...user, uid: '1002', id_placeholder: true, display_name: 'dou2171743', nickname: '李四' }
    expect(fmtUserDisplay(backfilledDou)).toBe('dou2171743（李四）')
    expect(stableHistoryKey(backfilledDou)).toBe('uid:1002')
    expect(stableHistoryKey({ ...user, uid: '111111', id_placeholder: true })).toBeNull()
    expect(stableHistoryKey({ user_key: 'uid:111111' })).toBeNull()
    expect(stableHistoryKey(null, 'uid:000')).toBeNull()
    expect(stableHistoryKey(null, 'sec:MS4wLjAB_ok')).toBe('sec:MS4wLjAB_ok')
    expect(rankPrivacyBadge({ mystery_man: 2, rank_hidden: true })).toBe('神秘人')
    expect(rankPrivacyBadge({ mystery_man: 1, is_anonymous: true })).toBeNull()
    expect(rankPrivacyBadge({ mystery_man: 1, is_anonymous: false, rank_hidden: true, hidden: true })).toBe('榜隐')
    expect(rankPrivacyBadge({ mystery_man: 1, hidden: true })).toBe('榜隐')
    expect(rankPrivacyBadge({ mystery_man: 1, hidden: false })).toBeNull()
  })

  it('34 榜清晰区分神秘人与榜隐高对比度徽标（匿名房不高亮），筛选标签与榜单使用相同的安全名称', async () => {
    stubRoomResponses(false)
    const data = await mockRoomsApi.ranks('t-1', '7100', 'audience34')
    const entry = data.snapshot.entries[0]
    data.snapshot.entries = [
      { ...entry, mystery_man: 1, user_key: 'wuid:a' },
      { ...entry, rank: '2', hidden: true, rank_hidden: false, is_anonymous: false, mystery_man: 2, display_name: '奇特神秘甲', nickname: '真实昵称', user_key: 'wuid:b' },
      { ...entry, rank: '3', hidden: true, rank_hidden: false, is_anonymous: true, mystery_man: 1, display_name: '匿名风筝', nickname: null, user_key: 'wuid:c' },
      { ...entry, rank: '4', hidden: true, rank_hidden: true, is_anonymous: false, mystery_man: 1, display_name: '明文榜隐', nickname: '明文榜隐', user_key: 'wuid:d' },
      { ...entry, rank: '5', hidden: true, nickname: '历史旧档隐藏', user_key: null },
    ]
    const wrapper = mount(RoomRankPanel, {
      props: { tab: 'audience34', data, loading: false, topGifters: [], selectedSeq: null },
      global: { plugins: [ElementPlus] },
    })
    expect(wrapper.findAll('.rank-user-name').map(row => row.text())).toEqual(['大哥甲', '奇特神秘甲（真实昵称）', '匿名风筝', '明文榜隐', '历史旧档隐藏'])
    expect(wrapper.findAll('.privacy-badge').map(b => b.text())).toEqual(['神秘人', '榜隐', '榜隐'])
    await wrapper.findAll('button.rank-user-name')[1].trigger('click')
    expect(wrapper.emitted('select-user')?.[0]?.[0]).toEqual(
      expect.objectContaining({ userKey: 'wuid:b', label: '奇特神秘甲（真实昵称）' }),
    )
  })

  it('默认筛选排除进场，切片偏移和礼物连击文案准确', () => {
    expect(DEFAULT_MESSAGE_TYPES).not.toContain('member')
    expect(DEFAULT_MESSAGE_TYPES).toEqual(['chat', 'emoji_chat', 'gift', 'light_gift', 'social', 'fansclub', 'thousand_milestone', 'pk'])
    expect(eventTypeLabel('chat')).toBe('聊天')
    expect(eventTypeLabel('pk')).toBe('PK')
    expect(eventTypeLabel('light_gift')).toBe('轻量礼物')

    expect(fmtSegmentOffset({ session_index: 3, segment_kind: 'normal', file_name: '003.mp4', offset_sec: 754.99 })).toBe('003.mp4 · 约12:34')
    expect(fmtSegmentOffset({ session_index: 1, segment_kind: 'normal', file_name: '001.mp4', offset_sec: 3665 })).toBe('001.mp4 · 约1:01:05')
    expect(fmtSegmentOffset(null)).toBe('')

    const rocketText = fmtGiftSummary('火箭', {
      effective_count: 5,
      diamond_unit: 1000,
      estimated_diamonds: 5000,
      combo_finalized: true,
      frame_count: 3,
      is_light_gift: false,
    })
    expect(rocketText).toContain('火箭 ×5（约 5,000 钻）')
    expect(rocketText).toContain('折叠 3 帧')

    expect(
      fmtGiftSummary('跑车', {
        effective_count: 2,
        diamond_unit: 100,
        estimated_diamonds: 200,
        combo_finalized: false,
        frame_count: 1,
        is_light_gift: false,
      }),
    ).toContain('未收结束帧')

    expect(
      fmtGiftSummary('小心心', {
        effective_count: 3,
        diamond_unit: 1,
        estimated_diamonds: 3,
        combo_finalized: true,
        frame_count: 1,
        is_light_gift: true,
      }),
    ).toContain('无发送者')

    expect(fmtRankDiff({ diff_status: 'new', rank_delta: null, score_changed: false, score_delta: null })).toBe('新上榜')
    expect(fmtRankDiff({ diff_status: 'up', rank_delta: 2, score_changed: true, score_delta: 500 })).toBe('↑2 (+500)')
    expect(fmtRankDiff({ diff_status: 'down', rank_delta: -1, score_changed: false, score_delta: null })).toBe('↓1')
  })

  it('构建双轴 ECharts 配置含切片与缺口 markArea，并能从点击索引换算时间区间', () => {
    const t0 = 1765400400
    const buckets: RoomBucket[] = [
      { bucket_start: t0, chat_count: 12, gift_count: 2, gift_diamonds: 500, member_count: 45, other_count: 1, peak_room_members: 120 },
      { bucket_start: t0 + 60, chat_count: 3, gift_count: 0, gift_diamonds: 0, member_count: 15, other_count: 0, peak_room_members: 110 },
      { bucket_start: t0 + 120, chat_count: 28, gift_count: 5, gift_diamonds: 3200, member_count: 80, other_count: 4, peak_room_members: 180 },
    ]
    const segments: RoomSegmentSpan[] = [
      { session_index: 1, segment_kind: 'normal', position_unavailable_reason: null, file_name: '001.mp4', started_at: t0, ended_at: t0 + 110, duration_sec: 110 },
      { session_index: 2, segment_kind: 'review', position_unavailable_reason: '解码失败', file_name: '002.mp4', started_at: t0, ended_at: t0 + 110, duration_sec: 110 },
    ]
    const gaps: RoomGapSpan[] = [
      { started_at: t0 + 65, ended_at: t0 + 95, duration_sec: 30, reason: 'ws_disconnected' },
    ]

    const option = buildTrendChartOption({
      buckets,
      bucketSec: 60,
      segments,
      gaps,
      seriesSelection: ['chat', 'diamonds', 'member'],
    })

    expect(option.xAxis.data).toEqual([fmtShortMinute(t0), fmtShortMinute(t0 + 60), fmtShortMinute(t0 + 120)])
    expect(option.yAxis).toHaveLength(2)
    expect(option.dataZoom).toHaveLength(2)
    expect(option.series.map((s) => s.name)).toEqual(['聊天/表情', '进场人次', '估算钻数'])
    // 切片与缺口标注挂载在首个系列 markArea 中，且缺口文字置顶避开底部柱子并在 tooltip 中补充缺口提示
    const areas = option.series[0].markArea?.data ?? []
    expect(areas.some((pair) => pair[0].name === '001.mp4')).toBe(true)
    const gapArea = areas.find((pair) => String(pair[0].name).includes('缺口'))
    expect(gapArea).toBeDefined()
    expect(gapArea?.[0].label?.position).toBe('insideTop')
    expect(gapArea?.[0].label?.show).toBe(true)
    const tipHtml = option.tooltip.formatter([{ dataIndex: 1 }])
    expect(tipHtml).toContain('采集缺口：约 30 秒')

    // 窄屏/高密度下窄缺口自动隐藏图上标签，避免文字挤压遮挡
    const denseBuckets: RoomBucket[] = Array.from({ length: 30 }, (_, i) => ({
      bucket_start: t0 + i * 60,
      chat_count: i,
      gift_count: 0,
      gift_diamonds: 0,
      member_count: 1,
      other_count: 0,
      peak_room_members: null,
    }))
    const narrowOption = buildTrendChartOption({
      width: 600,
      buckets: denseBuckets,
      bucketSec: 60,
      segments: [],
      gaps,
      seriesSelection: ['chat'],
    })
    const narrowGap = narrowOption.series[0].markArea?.data?.find((pair) => String(pair[0].name).includes('缺口'))
    expect(narrowGap?.[0].label?.show).toBe(false)

    expect(resolveBucketWindowFromClick(buckets, 60, 2)).toEqual({
      fromTime: t0 + 120,
      toTime: t0 + 180,
      label: `${fmtShortMinute(t0 + 120)} ~ ${fmtShortMinute(t0 + 180)}`,
    })
    expect(resolveBucketWindowFromClick(buckets, 60, 99)).toBeNull()
  })
})

function makeRouter(initialPath = '/rooms') {
  const router = createRouter({
    history: createMemoryHistory(),
    routes: [
      { path: '/rooms', component: RoomsView },
      { path: '/rooms/:targetId/:roomId', component: RoomsView },
    ],
  })
  void router.push(initialPath)
  return router
}

function stubRoomResponses(isLive = true) {
  const t0 = 1765400400
  mockRoomsApi.list.mockResolvedValue({
    items: [
      {
        target_id: 't-1',
        room_id: '7100',
        nickname: '测试主播',
        web_rid: '333',
        is_live: isLive,
        state: isLive ? 'collecting' : 'finished',
        started_at: t0,
        ended_at: isLive ? null : t0 + 3600,
        updated_at: t0 + 120,
        message_count: 174,
        thousand_updated_at: t0 + 100,
        thousand_changes: 2,
        audience34_updated_at: t0 + 110,
        audience34_changes: 3,
        gap_count: 1,
        segment_count: 2,
        has_directory: true,
        last_error: null,
      },
    ],
    total: 1,
    limit: 50,
    offset: 0,
    generated_at: t0 + 120,
  })
  mockRoomsApi.summary.mockResolvedValue({
    room: {
      target_id: 't-1',
      room_id: '7100',
      nickname: '测试主播',
      web_rid: '333',
      is_live: isLive,
      state: isLive ? 'collecting' : 'finished',
      directory_ready: true,
      started_at: t0,
      ended_at: isLive ? null : t0 + 3600,
      duration_sec: 3600,
      data_updated_at: t0 + 120,
      thousand_changes: 2,
      audience34_changes: 3,
      last_error: null,
      has_partial_line_skipped: false,
    },
    metrics: {
      chat_count: 40,
      emoji_chat_count: 5,
      total_chat_count: 45,
      standard_gift_groups: 6,
      light_gift_count: 3,
      standard_gift_diamonds: 1200,
      light_gift_diamonds: 15,
      estimated_total_diamonds: 1215,
      gift_sender_count: 4,
      member_events: 100,
      unique_member_users: 68,
      social_count: 4,
      fansclub_count: 2,
      thousand_count: 2,
      thousand_online_count: 1,
      audience34_count: 10,
      gap_count: 1,
      gap_total_sec: 12,
      total_messages: 174,
      effective_messages: 164,
    },
    type_counts: { chat: 40, emoji_chat: 5, gift: 10, light_gift: 3, member: 100, social: 4, fansclub: 2, thousand_milestone: 0 },
    bucket_sec: 60,
    buckets: [
      { bucket_start: t0, chat_count: 20, gift_count: 4, gift_diamonds: 800, member_count: 50, other_count: 3, peak_room_members: 120 },
      { bucket_start: t0 + 60, chat_count: 25, gift_count: 5, gift_diamonds: 415, member_count: 50, other_count: 3, peak_room_members: 160 },
    ],
    highlights: [
      { bucket_start: t0, bucket_sec: 60, kind: 'gift', chat_count: 20, gift_count: 4, gift_diamonds: 800 },
    ],
    top_gifters: [
      { rank: 1, user_key: 'uid:101', nickname: '大哥甲', estimated_diamonds: 1000, gift_count: 2, top_gift_name: '火箭' },
    ],
    segments: [{ session_index: 1, file_name: '001.mp4', started_at: t0, ended_at: t0 + 1800, duration_sec: 1800 }],
    gaps: [{ started_at: t0 + 30, ended_at: t0 + 42, duration_sec: 12, reason: 'ws_disconnected' }],
    generated_at: t0 + 120,
  })
  mockRoomsApi.messages.mockResolvedValue({
    items: [
      {
        seq: 12,
        event_type: 'gift',
        message_id: 'm2',
        received_at: t0 + 40,
        received_at_bj: '2025-12-11T05:20:40+08:00',
        platform_time: null,
        platform_time_unit: null,
        sender: { uid: '101', sec_uid: null, webcast_uid: null, nickname: '大哥甲', desensitized_nickname: null, mystery_man: null },
        user_key: 'uid:101',
        recipient: null,
        content: '火箭',
        detail: { gift_name: '火箭', diamond_count: 1000 },
        gift_summary: { effective_count: 1, diamond_unit: 1000, estimated_diamonds: 1000, combo_finalized: true, frame_count: 1, is_light_gift: false },
        segment_ref: { session_index: 1, file_name: '001.mp4', offset_sec: 40 },
      },
      {
        seq: 1,
        event_type: 'chat',
        message_id: 'm1',
        received_at: t0 + 10,
        received_at_bj: '2025-12-11T05:20:10+08:00',
        platform_time: null,
        platform_time_unit: null,
        sender: { uid: '101', sec_uid: null, webcast_uid: null, nickname: '大哥甲', desensitized_nickname: null, mystery_man: null },
        user_key: 'uid:101',
        recipient: null,
        content: '大家晚上好',
        detail: {},
        gift_summary: null,
        segment_ref: { session_index: 1, file_name: '001.mp4', offset_sec: 10 },
      },
    ],
    total: 2,
    limit: 100,
    offset: 0,
    collapse_gifts: true,
    order: 'desc',
    generated_at: t0 + 120,
  })
  mockRoomsApi.ranks.mockImplementation(async (_tid: string, _rid: string, source: string, seq?: number) => ({
    source,
    latest_checked_at: t0 + 110,
    latest_changed_at: t0 + 100,
    timeline: [
      { change_seq: 1, observed_at: t0 + 60, observed_at_bj: null, capture_phase: 'live', entry_count: 1, added_count: 0, moved_count: 0 },
      { change_seq: 2, observed_at: t0 + 100, observed_at_bj: null, capture_phase: 'live', entry_count: 2, added_count: 1, moved_count: 1 },
    ],
    snapshot: {
      change_seq: seq ?? 2,
      observed_at: (seq ?? 2) === 1 ? t0 + 60 : t0 + 100,
      observed_at_bj: null,
      capture_phase: 'live',
      groups: source === 'thousand' ? [{ index: 0, online: true, count: 1 }, { index: 1, online: false, count: 1 }] : undefined,
      platform_total: source === 'audience34' ? '10' : undefined,
      has_more: false,
      entries: [
        {
          rank: '1',
          uid: '101',
          sec_uid: null,
          webcast_uid: null,
          nickname: '大哥甲',
          hidden: false,
          score: '1200',
          exactly_score: '1200',
          score_description: null,
          gap_description: null,
          online: source === 'thousand' ? true : undefined,
          user_key: 'uid:101',
          diff_status: (seq ?? 2) === 1 ? 'initial' : 'up',
          prev_rank: (seq ?? 2) === 1 ? null : '2',
          rank_delta: (seq ?? 2) === 1 ? null : 1,
          score_changed: (seq ?? 2) !== 1,
          score_delta: (seq ?? 2) === 1 ? null : 200,
          online_changed: false,
        },
      ],
    },
    generated_at: t0 + 120,
  }))
  mockRoomsApi.visitorCard.mockResolvedValue({
    user: { uid: '101', sec_uid: null, webcast_uid: null, display_name: '大哥甲', nickname: '大哥甲', mystery_man: null },
    user_key: 'uid:101',
    activity: { gift_diamonds: 1000, gift_count: 1, thousand_rank: 1, audience34_rank: null, chat_count: 1, last_active_at: t0 + 40, is_active: true },
    in_visitor_archive: true,
  })
}

describe('RoomsView 房间数据看板交互', () => {
  it('仅最新视图展示达标补录，未知在线状态不进入离线列表，也不伪造排名和分值', async () => {
    stubRoomResponses(false)
    const ranks = await mockRoomsApi.ranks('t-1', '7100', 'thousand')
    const extra = [{ milestone_no: '113', display_name: '神秘人六阶', nickname: '张三', fans_club_level: 4,
      pay_grade_level: 31, supplement_source: 'ws_milestone', online: null, rank: null, score: null, user_key: 'wuid:test' }]
    const wrapper = mount(RoomRankPanel, {
      props: { tab: 'thousand', data: { ...ranks, timeline: [], snapshot: null, supplements: extra },
        selectedSeq: null, loading: false, topGifters: [] },
      global: { plugins: [ElementPlus] },
    })
    expect(wrapper.text()).toContain('消息补录 · No.113')
    expect(wrapper.text()).toContain('神秘人六阶（张三）')
    expect(wrapper.text()).toContain('团 4 · 荣耀 31')
    expect(wrapper.text()).toContain('离线 0')
    expect(wrapper.find('.rank-feed .status-dot, .rank-score-val, .rank-badge, .rank-diff-tag').exists()).toBe(false)
    await wrapper.findAll('.mini-pill')[2].trigger('click')
    expect(wrapper.text()).not.toContain('No.113')
    await wrapper.findAll('.mini-pill')[0].trigger('click')
    await wrapper.setProps({ data: { ...ranks, supplements: extra }, selectedSeq: 2 })
    expect(wrapper.text()).not.toContain('No.113')
    expect(wrapper.text()).toContain('回最新')
    await wrapper.get('.icon-step-btn.primary').trigger('click')
    expect(wrapper.emitted('select-seq')).toEqual([[null]])
  })

  it('游客不可见时零预取，切房、切页和卸载撤销，迟到结果不串场', async () => {
    stubRoomResponses(false)
    const router = makeRouter()
    await router.isReady()
    let finish!: (value: unknown) => void
    mockRoomsApi.visitors.mockImplementation(() => new Promise((resolve) => { finish = resolve }))
    const wrapper = mount(RoomsView, { global: { plugins: [ElementPlus, router], stubs: { RoomTrendChart: true } } })
    await flushPromises()
    const tab = (name: string) => wrapper.findAll('.wb-rank-pane .seg-pill').find(b => b.text().includes(name))!
    expect(mockRoomsApi.visitors).not.toHaveBeenCalled()
    await tab('房间游客').trigger('click')
    expect(mockRoomsApi.visitors).toHaveBeenCalledTimes(1)
    const first = mockRoomsApi.visitors.mock.calls[0]
    expect(first.slice(0, 3)).toEqual(['t-1', '7100', 0])
    const late = finish
    await router.push('/rooms/t-2/7200')
    await flushPromises()
    expect(first[3].aborted).toBe(true)
    const second = mockRoomsApi.visitors.mock.calls[1]
    expect(second.slice(0, 3)).toEqual(['t-2', '7200', 0])
    late({ items: [{ nickname: '旧场游客' }], total: 1, limit: 50, available: true })
    await flushPromises()
    expect(wrapper.text()).not.toContain('旧场游客')
    await tab('千钻排行').trigger('click')
    expect(second[3].aborted).toBe(true)
    await tab('房间游客').trigger('click')
    const last = mockRoomsApi.visitors.mock.calls.at(-1)!
    wrapper.unmount()
    expect(last[3].aborted).toBe(true)
  })

  it('默认隐藏进场、支持点击观众筛选与图表时间定位、且非本机隐藏打开目录按钮', async () => {
    mockLocal.value = false
    stubRoomResponses(false)
    const router = makeRouter('/rooms')
    await router.isReady()

    const wrapper = mount(RoomsView, {
      global: {
        plugins: [ElementPlus, router],
        stubs: {
          RoomTrendChart: {
            template: '<div class="chart-stub" @click="$emit(\'select-bucket\', { fromTime: 1765400460, toTime: 1765400520, label: \'05:21 ~ 05:22\' })" />',
          },
        },
      },
    })
    await flushPromises()

    // 1) 渲染 5 项指标卡片、估算口径提示和切片偏移
    expect(wrapper.text()).toContain('测试主播')
    expect(wrapper.text()).toContain('1,215')
    expect(wrapper.text()).toContain('估算')
    expect(wrapper.text()).toContain('001.mp4 · 约00:40')
    expect(wrapper.get('.message-counts').text()).toContain('已采集 174 条')
    expect(wrapper.get('.message-counts').text()).toContain('有效互动 164 条')
    expect(wrapper.findAll('.danmu-row')).toHaveLength(2)
    expect(wrapper.text()).toContain('大家晚上好')
    // 2) 非本机隐藏「打开目录」按钮
    expect(wrapper.text()).not.toContain('打开目录')

    // 3) 首次请求明细默认排除进场、开启连击折叠，且「最新在下」拉最新页(order=desc)后前端反转正序渲染
    expect(mockRoomsApi.messages).toHaveBeenCalledWith(
      't-1',
      '7100',
      expect.objectContaining({
        types: DEFAULT_MESSAGE_TYPES.join(','),
        collapse_gifts: true,
        order: 'desc',
      }),
    )
    expect(wrapper.findAll('.danmu-row')[0]!.text()).toContain('大家晚上好')
    expect(wrapper.findAll('.danmu-row')[1]!.text()).toContain('火箭')

    // 4) 点击图表定位时间区间 -> 带 from_time/to_time 且保持 asc
    await wrapper.get('.chart-stub').trigger('click')
    await flushPromises()
    expect(mockRoomsApi.messages).toHaveBeenLastCalledWith(
      't-1',
      '7100',
      expect.objectContaining({
        from_time: 1765400460,
        to_time: 1765400520,
        order: 'asc',
      }),
    )
    expect(wrapper.text()).toContain('05:21 ~ 05:22')

    // 5) 点击观众昵称先弹出游客信息卡，再点「只看 TA 本场」筛选该人本场全记录
    const userBtn = wrapper.findAll('.user-filter-link')[0]
    await userBtn.trigger('click')
    await flushPromises()
    const onlyBtn = wrapper.findAll('button').find((b) => b.text().trim() === '只看 TA 本场')!
    expect(onlyBtn).toBeDefined()
    await onlyBtn.trigger('click')
    await flushPromises()
    expect(mockRoomsApi.messages).toHaveBeenLastCalledWith(
      't-1',
      '7100',
      expect.objectContaining({
        user_key: 'uid:101',
        types: undefined,
      }),
    )
    expect(wrapper.text()).toContain('大哥甲')

    // 6) 切换榜单历史快照「上一版」触发 change_seq=1
    const prevRankBtn = wrapper.findAll('button').find((b) => b.text().includes('上一版'))
    expect(prevRankBtn).toBeTruthy()
    await prevRankBtn!.trigger('click')
    await flushPromises()
    expect(mockRoomsApi.ranks).toHaveBeenLastCalledWith('t-1', '7100', 'thousand', 1)
    expect(wrapper.text()).toContain('正在回看第 #1 版历史快照')

    // 7) 切到「本场送礼榜」Tab 展示估算钻数排行，且点击「高能直达」胶囊定位明细
    const gifterTab = wrapper.findAll('button').find((b) => b.text().includes('本场送礼榜'))
    expect(gifterTab).toBeTruthy()
    await gifterTab!.trigger('click')
    await flushPromises()
    expect(wrapper.text()).toContain('主力：火箭')

    const hlChip = wrapper.find('.highlight-chip')
    expect(hlChip.exists()).toBe(true)
    await hlChip.trigger('click')
    await flushPromises()
    expect(mockRoomsApi.messages).toHaveBeenLastCalledWith(
      't-1',
      '7100',
      expect.objectContaining({
        from_time: 1765400400,
        to_time: 1765400460,
        order: 'asc',
      }),
    )
  })

  it('只有台账时保留列表和详情的已采集数，不把缺失的有效互动数显示为零', async () => {
    stubRoomResponses(false)
    const summary = await mockRoomsApi.summary()
    mockRoomsApi.summary.mockResolvedValue({
      ...summary, metrics: { ...summary.metrics, effective_messages: null },
    })
    const router = makeRouter('/rooms')
    await router.isReady()
    const wrapper = mount(RoomsView, { global: { plugins: [ElementPlus, router],
      stubs: { RoomTrendChart: true, ElDrawer: { template: '<div><slot /></div>' } } } })
    await flushPromises()
    expect(wrapper.get('.room-item-counts').text()).toContain('已采集 174 条')
    expect(wrapper.get('.message-counts').text()).toContain('已采集 174 条')
    expect(wrapper.get('.message-counts').text()).toContain('有效互动 暂不可用')
    wrapper.unmount()
  })

  it('收尾中复播会继续刷新，最后一次补齐尾片和榜单，切换页不会被轮询重置', async () => {
    vi.useFakeTimers()
    stubRoomResponses(true)
    const live = await mockRoomsApi.summary()
    const closing = { ...live, room: { ...live.room, is_live: false, finalizing: true,
      pending_segments: 2, pending_reason: '媒体信息探测超时' } }
    const done = { ...live, room: { ...live.room, is_live: false, finalizing: false, state: 'finished' } }
    mockRoomsApi.summary.mockClear().mockResolvedValueOnce(live).mockResolvedValueOnce(closing)
      .mockResolvedValueOnce(live).mockResolvedValueOnce(closing).mockResolvedValueOnce(done)
      .mockResolvedValue({ ...done, segments: Array.from({ length: 13 }, (_, i) => ({
        session_index: i + 1, file_name: (i + 1) + '.mp4', segment_kind: i < 7 ? 'aborted' : i < 12 ? 'review' : 'normal',
        position_unavailable_reason: i === 8 ? '画面身份未确认' : null, duration_sec: 8,
      })) })
    const first = await mockRoomsApi.list()
    mockRoomsApi.list.mockClear().mockImplementation(async ({ offset }) => ({
      ...first, total: 101, items: offset ? [{ ...first.items[0], room_id: '7101' }] : first.items,
    }))
    const router = makeRouter('/rooms')
    await router.isReady()
    const wrapper = mount(RoomsView, { global: { plugins: [ElementPlus, router],
      stubs: { RoomTrendChart: true, ElDrawer: { template: '<div><slot /></div>' } } } })
    await flushPromises()
    await wrapper.get('.drawer-room-body .btn-next').trigger('click')
    await flushPromises()
    await vi.advanceTimersByTimeAsync(5000)
    expect(wrapper.text()).toContain('收尾中')
    expect(wrapper.text()).toContain('剩余 2 片 · 媒体信息探测超时')
    expect(mockRoomsApi.list).toHaveBeenLastCalledWith(expect.objectContaining({ offset: 100 }))
    expect(mockRoomsApi.summary).toHaveBeenLastCalledWith('t-1', '7100', 60)
    await vi.advanceTimersByTimeAsync(15000)
    await flushPromises()
    expect(wrapper.findAll('.room-clip')).toHaveLength(13)
    expect(wrapper.text()).toContain('画面身份未确认')
    expect(mockRoomsApi.summary).toHaveBeenCalledTimes(6)
    expect(mockRoomsApi.ranks).toHaveBeenCalledTimes(6)
    const mainFeedCalls = mockRoomsApi.messages.mock.calls.filter((c) => c[2]?.types !== 'member')
    expect(mainFeedCalls).toHaveLength(6)
    await vi.advanceTimersByTimeAsync(10000)
    expect(mockRoomsApi.summary).toHaveBeenCalledTimes(6)
    await wrapper.get('.drawer-room-body input').setValue('测试')
    await flushPromises()
    expect(mockRoomsApi.list).toHaveBeenLastCalledWith(expect.objectContaining({ offset: 0 }))
    wrapper.unmount()
  })

  it('在播场次默认 5 秒自动刷新且支持一键暂停，本机可打开目录', async () => {
    vi.useFakeTimers()
    mockLocal.value = true
    stubRoomResponses(true)
    mockRoomsApi.openFolder.mockResolvedValue({ status: 'succeeded', file_path: 'x', folder_path: 'x', revealed: true })

    const router = makeRouter('/rooms/t-1/7100')
    await router.isReady()
    const wrapper = mount(RoomsView, {
      global: {
        plugins: [ElementPlus, router],
        stubs: { RoomTrendChart: true },
      },
    })
    await flushPromises()

    const initialCalls = mockRoomsApi.summary.mock.calls.length
    expect(initialCalls).toBe(1)

    // 经过 5 秒自动刷新一次
    await vi.advanceTimersByTimeAsync(5000)
    await flushPromises()
    expect(mockRoomsApi.summary.mock.calls.length).toBe(2)

    // 点击暂停自动刷新后，再过 10 秒不再自动拉取
    const pauseBtn = wrapper.findAll('button').find((b) => b.text().includes('暂停刷新'))
    expect(pauseBtn).toBeTruthy()
    await pauseBtn!.trigger('click')
    await vi.advanceTimersByTimeAsync(10000)
    await flushPromises()
    expect(mockRoomsApi.summary.mock.calls.length).toBe(2)

    // 本机点击打开目录调用 roomsApi.openFolder
    const openBtn = wrapper.findAll('button').find((b) => b.text().includes('打开目录'))
    expect(openBtn).toBeTruthy()
    await openBtn!.trigger('click')
    await flushPromises()
    expect(mockRoomsApi.openFolder).toHaveBeenCalledWith('t-1', '7100')
  })

  it('主播页操作区提供直达对应主播房间数据的跳转入口', async () => {
    mockMainApi.system.mockResolvedValue({
      scheduler_running: true,
      discovered_instance_count: 1,
      service_state: 'running',
      last_tick_at: 1000,
      server_time: 1001,
      upload_retry_available: false,
      service_version: '0.2.0',
      api_version: 1,
      statistics_timezone: 'Asia/Shanghai',
      frontend_available: true,
    })
    mockMainApi.targets.mockResolvedValue({
      items: [
        {
          id: 't-anchor-9',
          raw: 'https://live.douyin.com/999',
          nickname: '直达主播',
          created_at: 1000,
          updated_at: 1000,
          trusted_status: 'ended',
          observed_status: 'ended',
          observed_at: 1000,
          confirmed_at: 1000,
          auto_record: true,
          companion_enabled: true,
          room_id: null,
          anchor_uid: 'u9',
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
        },
      ],
      total: 1,
      limit: 50,
      offset: 0,
      generated_at: 1000,
    })
    mockMainApi.overview.mockResolvedValue({ companion_credential_state: 'valid' })
    mockMainApi.instances.mockResolvedValue({ items: [], total: 0, limit: 200, offset: 0, generated_at: 1000 })

    const router = createRouter({
      history: createMemoryHistory(),
      routes: [
        { path: '/targets', component: TargetsView },
        { path: '/rooms', component: RoomsView },
      ],
    })
    await router.push('/targets')
    await router.isReady()

    const wrapper = mount(TargetsView, {
      global: { plugins: [ElementPlus, router], stubs: { AddTargetsDialog: true, CompanionSettingsDialog: true, SessionPostingDialog: true } },
    })
    await flushPromises()

    const roomLink = wrapper.find('a[href="/rooms?target_id=t-anchor-9"]')
    expect(roomLink.exists()).toBe(true)
    expect(roomLink.text()).toContain('房间数据')
  })
})
