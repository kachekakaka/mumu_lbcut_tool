import { afterEach, describe, expect, it, vi } from 'vitest'
import { enableAutoUnmount, flushPromises, mount } from '@vue/test-utils'
import ElementPlus from 'element-plus'
import { createMemoryHistory, createRouter } from 'vue-router'
import RoomsView from '../src/views/RoomsView.vue'
import RoomRankPanel from '../src/components/RoomRankPanel.vue'
import { roomsApi, type RoomMessageItem } from '../src/api/rooms'
import { fmtSegmentOffset, fmtUserDisplay, privacyBadgeClass, rankPrivacyBadge } from '../src/rooms/formatting'

enableAutoUnmount(afterEach)
afterEach(() => {
  vi.restoreAllMocks()
  vi.useRealTimers()
  localStorage.clear()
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

function mockBaseRoom(isLive = false) {
  const t0 = 1797938000
  vi.spyOn(roomsApi, 'list').mockResolvedValue({
    items: [{
      target_id: 't1', room_id: '7001', nickname: '测试主播', web_rid: '100',
      is_live: isLive, finalizing: false, state: isLive ? 'collecting' : 'finished',
      started_at: t0, ended_at: isLive ? null : t0 + 600, updated_at: t0 + 600,
      message_count: 10, thousand_updated_at: t0 + 100, thousand_changes: 1,
      audience34_updated_at: t0 + 120, audience34_changes: 1,
      gap_count: 0, segment_count: 0, has_directory: true, last_error: null,
    }],
    total: 1, limit: 100, offset: 0, generated_at: t0 + 600,
  })
  vi.spyOn(roomsApi, 'summary').mockResolvedValue({
    room: {
      target_id: 't1', room_id: '7001', nickname: '测试主播', web_rid: '100',
      is_live: isLive, finalizing: false, state: isLive ? 'collecting' : 'finished',
      directory_ready: true, started_at: t0, ended_at: isLive ? null : t0 + 600, duration_sec: 600,
      data_updated_at: t0 + 600, thousand_changes: 1, audience34_changes: 1,
      last_error: null, has_partial_line_skipped: false,
    },
    metrics: {
      chat_count: 8, emoji_chat_count: 0, total_chat_count: 8,
      standard_gift_groups: 1, light_gift_count: 0,
      standard_gift_diamonds: 500, light_gift_diamonds: 0, estimated_total_diamonds: 500, gift_sender_count: 1,
      member_events: 2, unique_member_users: 2, social_count: 0, fansclub_count: 0,
      thousand_count: 1, thousand_online_count: 1, audience34_count: 3, audience30_count: 2,
      gap_count: 0, gap_total_sec: 0, total_messages: 11, effective_messages: 11,
    },
    type_counts: { chat: 8, emoji_chat: 0, gift: 1, light_gift: 0, member: 2, social: 0, fansclub: 0, thousand_milestone: 0, pk: 0 },
    bucket_sec: 60,
    buckets: [],
    highlights: [],
    top_gifters: [],
    segments: [],
    origin_volumes: [{ media_source: 'origin_stream', volume_index: 1, file_name: '原始流-001.mp4', started_at: t0, ended_at: t0 + 600, duration_sec: 600 }],
    gaps: [],
    generated_at: t0 + 600,
  })
  vi.spyOn(roomsApi, 'ranks').mockResolvedValue({
    source: 'thousand', latest_checked_at: t0 + 100, latest_changed_at: t0 + 100,
    timeline: [], snapshot: null, generated_at: t0 + 600,
  })
}

describe('T120/T122 原始流定位与高对比度双标签收敛', () => {
  it('原始流定位格式化为「原始流-001 · 约12:34」，占位隐身不分前缀归神秘人且匿名房不高亮', () => {
    expect(fmtSegmentOffset({
      media_source: 'origin_stream',
      segment_kind: 'normal',
      session_index: null,
      volume_index: 1,
      file_name: '原始流-001.mp4',
      offset_sec: 754,
    })).toBe('原始流-001 · 约12:34')

    expect(fmtUserDisplay({
      display_name: '王者一二三',
      nickname: '真名老铁',
      placeholder_privacy: true,
    })).toBe('王者一二三（真名老铁）')

    expect(rankPrivacyBadge({ mystery_man: 2 })).toBe('神秘人')
    expect(rankPrivacyBadge({ mystery_man: 1, placeholder_privacy: true })).toBe('神秘人')
    expect(rankPrivacyBadge({ mystery_man: 1, id_placeholder: true })).toBe('神秘人')
    expect(rankPrivacyBadge({ mystery_man: 1, rank_hidden: true, hidden: true })).toBe('榜隐')
    expect(rankPrivacyBadge({ mystery_man: 1, is_anonymous: true, hidden: true })).toBeNull()
    expect(rankPrivacyBadge({ mystery_man: 1, is_anonymous: true, id_placeholder: true, hidden: true })).toBeNull()
    expect(privacyBadgeClass('神秘人')).toContain('privacy-badge-mystery')
    expect(privacyBadgeClass('榜隐')).toContain('privacy-badge-hidden')
  })

  it('RoomRankPanel 紧凑游客列表支持仅看活跃与权重/最近活动排序，并展示高对比度醒目标', async () => {
    const wrapper = mount(RoomRankPanel, {
      props: {
        tab: 'visitors',
        data: null,
        topGifters: [],
        selectedSeq: null,
        loading: false,
        visitorPage: 1,
        visitorSort: 'weight',
        visitorActiveOnly: false,
        visitors: {
          available: true,
          sealed: false,
          total: 3,
          active_total: 2,
          limit: 50,
          offset: 0,
          items: [
            {
              uid: '1001', display_name: '送礼大佬', nickname: '送礼大佬', user_key: 'uid:1001',
              activity: { gift_diamonds: 500, gift_count: 1, thousand_rank: 1, audience34_rank: null, chat_count: 2, last_active_at: 100, is_active: true },
            },
            {
              uid: null, webcast_uid: 'w2', display_name: '王者隐身甲', placeholder_privacy: true, user_key: 'wuid:w2',
              activity: { gift_diamonds: 0, gift_count: 0, thousand_rank: null, audience34_rank: 2, chat_count: 0, last_active_at: 90, is_active: true },
            },
            {
              uid: '1003', display_name: '榜隐观众', nickname: '榜隐观众', rank_hidden: true, hidden: true, user_key: 'uid:1003',
              activity: { gift_diamonds: 0, gift_count: 0, thousand_rank: null, thousand_milestone: true, audience34_rank: null, chat_count: 0, last_active_at: 80, is_active: true },
            },
          ],
        },
      },
      global: { plugins: [ElementPlus] },
    })

    expect(wrapper.findAll('.visitor-compact-row')).toHaveLength(3)
    expect(wrapper.text()).toContain('活跃 2')
    expect(wrapper.text()).toContain('500 钻')
    expect(wrapper.text()).toContain('千钻达标')
    expect(wrapper.text()).not.toContain('#999999')
    expect(wrapper.text()).toContain('34榜 #2')
    expect(wrapper.find('.privacy-badge-mystery').text()).toBe('神秘人')
    expect(wrapper.find('.privacy-badge-hidden').text()).toBe('榜隐')

    // 切换「按最近活动」和「仅看活跃」
    const recentBtn = wrapper.findAll('button').find((b) => b.text().trim() === '按最近活动')!
    expect(recentBtn).toBeDefined()
    await recentBtn.trigger('click')
    expect(wrapper.emitted('update:visitorSort')?.[0]).toEqual(['recent'])

    const activeCheck = wrapper.get('.visitor-controls input[type="checkbox"]')
    await activeCheck.setValue(true)
    expect(wrapper.emitted('update:visitorActiveOnly')?.[0]).toEqual([true])
  })
})

describe('T118/T121/T123 公屏正序、独立进场小窗、游客卡片与单人细选筛选', () => {
  it('默认正序最新在下、展示独立可折叠进场小窗（折叠后停止拉取进场）、点击观众先弹信息卡再进单人可筛选', async () => {
    vi.useFakeTimers()
    mockBaseRoom(true)
    const t0 = 1797938000
    const mainChat: RoomMessageItem = {
      seq: 2, event_type: 'chat', message_id: 'm2',
      received_at: t0 + 15, received_at_bj: '2026-12-22 19:20:15',
      platform_time: t0 + 15, platform_time_unit: 's',
      sender: { uid: '1001', sec_uid: 'sec_1001', webcast_uid: 'w_1001', nickname: '阿远哥哥', display_name: '阿远哥哥', desensitized_nickname: null, mystery_man: 1, fans_club_level: 4, pay_grade_level: 22 },
      user_key: 'uid:1001', recipient: null, content: '晚上好', detail: {}, gift_summary: null,
      segment_ref: { media_source: 'origin_stream', segment_kind: 'normal', session_index: null, volume_index: 1, file_name: '原始流-001.mp4', offset_sec: 15 },
    }
    const olderChat: RoomMessageItem = {
      ...mainChat,
      seq: 1,
      message_id: 'm0',
      received_at: t0 + 5,
      content: '较早弹幕',
    }
    const memberMsg: RoomMessageItem = {
      seq: 1, event_type: 'member', message_id: 'm1',
      received_at: t0 + 10, received_at_bj: '2026-12-22 19:20:10',
      platform_time: t0 + 10, platform_time_unit: 's',
      sender: { uid: '1001', sec_uid: 'sec_1001', webcast_uid: 'w_1001', nickname: '阿远哥哥', display_name: '阿远哥哥', desensitized_nickname: null, mystery_man: 1 },
      user_key: 'uid:1001', recipient: null, content: '通过用户推荐来了', detail: {}, gift_summary: null, segment_ref: null,
    }
    const msgSpy = vi.spyOn(roomsApi, 'messages').mockImplementation(async (_tid, _rid, q) => {
      if (q?.types === 'member') {
        return { items: [memberMsg], total: 1, limit: 30, offset: 0, collapse_gifts: true, order: 'desc', generated_at: t0 + 20 }
      }
      if (q?.user_key === 'uid:1001') {
        const filtered = q.types && !String(q.types).includes('member') ? [mainChat] : [memberMsg, mainChat]
        return {
          items: filtered,
          total: filtered.length,
          limit: 100,
          offset: 0,
          collapse_gifts: true,
          order: (q.order as 'asc' | 'desc') || 'asc',
          user_type_counts: { chat: 1, emoji_chat: 0, gift: 0, light_gift: 0, member: 1, social: 0, fansclub: 0, thousand_milestone: 0, pk: 0 },
          generated_at: t0 + 20,
        }
      }
      return {
        items: [mainChat, olderChat], total: 2, limit: 100, offset: 0,
        collapse_gifts: true, order: (q?.order as 'asc' | 'desc') || 'desc', generated_at: t0 + 20,
      }
    })
    const cardSpy = vi.spyOn(roomsApi, 'visitorCard').mockResolvedValue({
      user: {
        uid: '1001', sec_uid: 'sec_1001', webcast_uid: 'w_1001',
        display_name: '阿远哥哥', nickname: '阿远哥哥',
        fans_club_level: 4, pay_grade_level: 22, mystery_man: 1,
      },
      user_key: 'uid:1001',
      activity: { gift_diamonds: 500, gift_count: 1, thousand_rank: 2, audience34_rank: 3, chat_count: 1, last_active_at: t0 + 15, is_active: true },
      in_visitor_archive: true,
    })

    const router = makeRouter('/rooms')
    await router.isReady()
    const wrapper = mount(RoomsView, {
      global: { plugins: [ElementPlus, router], stubs: { RoomTrendChart: true } },
    })
    await flushPromises()

    // 1. 默认「最新在下」向后端按 desc 取最新页再反转为正序（较早在上、最新在下），原始流定位与独立进场小窗均正常
    const mainCall = msgSpy.mock.calls.find((c) => c[2]?.types !== 'member')
    expect(mainCall?.[2]).toEqual(expect.objectContaining({ order: 'desc' }))
    const danmuBodies = wrapper.findAll('.danmu-row .danmu-body').map((el) => el.text().trim())
    expect(danmuBodies).toEqual(['较早弹幕', '晚上好'])
    expect(wrapper.text()).toContain('原始流-001 · 约00:15')
    expect(wrapper.find('.member-mini-box').exists()).toBe(true)
    expect(wrapper.get('.member-mini-box').text()).toContain('通过用户推荐来了')

    // 2. 折叠进场小窗后，轮询不再请求 types=member
    const memberCallsBefore = msgSpy.mock.calls.filter((c) => c[2]?.types === 'member').length
    await wrapper.get('.member-mini-toggle').trigger('click')
    await flushPromises()
    expect(localStorage.getItem('rooms.memberBoxCollapsed')).toBe('1')
    await vi.advanceTimersByTimeAsync(5000)
    await flushPromises()
    expect(msgSpy.mock.calls.filter((c) => c[2]?.types === 'member').length).toBe(memberCallsBefore)

    // 3. 点击公屏观众名先弹「游客信息卡片」而非直接筛公屏
    await wrapper.get('.danmu-user').trigger('click')
    await flushPromises()
    expect(cardSpy).toHaveBeenCalledWith('t1', '7001', 'uid:1001', expect.any(AbortSignal))
    expect(wrapper.text()).toContain('约 500 钻')
    expect(wrapper.text()).toContain('千钻 #2')
    expect(wrapper.text()).toContain('只看 TA 本场')
    expect(wrapper.text()).toContain('查 TA 跨场历史')

    // 4. 在信息卡片点「只看 TA 本场」，进入单人筛选且顶部预设与「细选」均不禁用，细选展示 user_type_counts
    const onlyBtn = wrapper.findAll('button').find((b) => b.text().trim() === '只看 TA 本场')!
    await onlyBtn.trigger('click')
    await flushPromises()

    const chatPresetBtn = wrapper.findAll('.wb-feed-pane .seg-pill').find((b) => b.text().trim() === '仅聊天')!
    expect(chatPresetBtn.attributes('disabled')).toBeUndefined()

    // 展开细选，确认括号内显示该人本场条数（聊天(1)、进场(1) 而非全房 8 / 2）
    const fineToggle = wrapper.findAll('button').find((b) => b.text().trim() === '细选')!
    await fineToggle.trigger('click')
    await flushPromises()
    expect(wrapper.get('.type-chips').text()).toContain('聊天(1)')
    expect(wrapper.get('.type-chips').text()).toContain('进场(1)')

    // 在单人筛选下点击「仅聊天」，同时传 user_key 与 types=chat,emoji_chat
    await chatPresetBtn.trigger('click')
    await flushPromises()
    expect(msgSpy).toHaveBeenLastCalledWith(
      't1',
      '7001',
      expect.objectContaining({
        user_key: 'uid:1001',
        types: 'chat,emoji_chat',
      }),
    )
  })
})
