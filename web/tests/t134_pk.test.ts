import { afterEach, describe, expect, it, vi } from 'vitest'
import { enableAutoUnmount, flushPromises, mount } from '@vue/test-utils'
import ElementPlus from 'element-plus'
import { COMPANION_ITEM_META, companionItemsNeedLogin, DEFAULT_COMPANION_ITEMS } from '../src/api/companion'
import type { PkBattleDetail, RoomPkResponse } from '../src/api/rooms'
import RoomPkBar from '../src/components/RoomPkBar.vue'
import RoomPkPanel from '../src/components/RoomPkPanel.vue'
import VisitorCardDialog from '../src/components/VisitorCardDialog.vue'
import VisitorSearchDrawer from '../src/components/VisitorSearchDrawer.vue'

const mockRoomsApi = vi.hoisted(() => ({
  visitorCard: vi.fn(),
  searchVisitors: vi.fn(),
  visitorAppearances: vi.fn(),
}))

vi.mock('../src/api/rooms', async (original) => ({
  ...(await original<typeof import('../src/api/rooms')>()),
  roomsApi: mockRoomsApi,
}))

enableAutoUnmount(afterEach)
afterEach(() => {
  Object.values(mockRoomsApi).forEach((fn) => fn.mockReset())
})

function makeNineAnchorBattle(overrides: Partial<PkBattleDetail> = {}): PkBattleDetail {
  const anchors = Array.from({ length: 9 }, (_, idx) => ({
    anchor_id: String(501 + idx),
    sec_anchor_id: `SEC_${501 + idx}`,
    nickname: `主播${idx + 1}`,
    room_id: String(77001 + idx),
    team_id: null,
    value: String((9 - idx) * 100),
    display: String((9 - idx) * 100),
    battle_rank: idx + 1,
    is_host: idx === 0,
  }))
  return {
    index: 1,
    battle_id: '9501',
    channel_id: '8501',
    mode_label: '巅峰赛',
    is_team_mode: false,
    phase: 'running',
    state: 'running',
    anchor_count: 9,
    start_time_ms: Date.now() - 30_000,
    end_time_ms: null,
    punish_start_ms: null,
    duration_seconds: 300,
    punish_duration_seconds: 120,
    full_ranklist_status: null,
    full_ranklist_reason: null,
    first_received_at: 1766400000,
    last_received_at: 1766400030,
    start_segment_ref: { segment_kind: 'normal', session_index: 1, file_name: '001.mp4', offset_sec: 12 },
    end_segment_ref: null,
    anchors,
    contributors_by_anchor: {
      '501': {
        anchor_id: '501',
        source_scope: 'full_top100',
        total_uv: 86,
        relative_score: '领先 100',
        users: [
          {
            uid: '90001',
            sec_uid: 'SEC_90001',
            nickname: '本房榜一大哥',
            position: 1,
            value: '900',
            is_anonymous: false,
            pay_grade_level: 45,
            fans_club_level: 12,
            user_key: 'uid:90001',
          },
          {
            uid: '111111',
            sec_uid: null,
            nickname: '神秘人',
            position: 2,
            value: '200',
            is_anonymous: true,
            user_key: null,
          },
        ],
      },
      '502': {
        anchor_id: '502',
        source_scope: 'ws_top20',
        total_uv: null,
        users: [
          {
            uid: '90002',
            sec_uid: 'SEC_90002',
            nickname: '外房榜一大哥',
            position: 1,
            value: '800',
            is_anonymous: false,
            pay_grade_level: 39,
            user_key: 'uid:90002',
          },
        ],
      },
    },
    score_changes: [
      {
        timestamp_ms: 1766400030000,
        received_at: 1766400030,
        kind: 'scores',
        scores: [
          { anchor_id: '501', nickname: '主播1', value: '900', display: '900', delta: 300, battle_rank: 1 },
          { anchor_id: '502', nickname: '主播2', value: '800', display: '800', delta: 100, battle_rank: 2 },
        ],
        recent_helpers: [
          { anchor_id: '501', uid: '90001', sec_uid: 'SEC_90001', nickname: '本房榜一大哥', value: '900', delta: 300, is_anonymous: false, user_key: 'uid:90001' },
        ],
        segment_ref: { segment_kind: 'normal', session_index: 1, file_name: '001.mp4', offset_sec: 42 },
        position_unavailable_reason: null,
      },
    ],
    ...overrides,
  }
}

describe('T134 多人 PK 伴随与外房观众前端交互', () => {
  it('第 10 项 pk 开关默认开启且属于纯游客可用项', () => {
    expect(DEFAULT_COMPANION_ITEMS.pk).toBe(true)
    const pkMeta = COMPANION_ITEM_META.find((m) => m.key === 'pk')
    expect(pkMeta).toBeDefined()
    expect(pkMeta?.needsLogin).toBe(false)
    expect(companionItemsNeedLogin({ ...DEFAULT_COMPANION_ITEMS, gift: false, rank_thousand: false, pk: true })).toBe(false)
  })

  it('RoomPkBar 无进行中战局零占位；9 人混战展示 Top3 + 剩余人数并点击直达战局', async () => {
    const empty = mount(RoomPkBar, { props: { battle: null } })
    expect(empty.find('button').exists()).toBe(false)

    const battle = makeNineAnchorBattle()
    const wrapper = mount(RoomPkBar, { props: { battle } })
    expect(wrapper.text()).toContain('9人巅峰赛')
    expect(wrapper.text()).toContain('进行中')
    expect(wrapper.text()).toContain('+6人')
    await wrapper.get('button').trigger('click')
    expect(wrapper.emitted('open-pk')?.[0]).toEqual(['9501'])
  })

  it('RoomPkPanel 支持 9 主播切换、111111 匿名位不可点、本机在播才显示查完整榜', async () => {
    const battle = makeNineAnchorBattle()
    const pkResp: RoomPkResponse = {
      battle_count: 1,
      battles: [battle],
      selected_battle: battle,
      host_anchor_id: '501',
      can_manual_fetch: true,
      generated_at: 1766400035,
    }

    // 1) 本机 + 直播中：显示「查完整榜（前 100 人）」
    const wrapper = mount(RoomPkPanel, {
      props: {
        data: pkResp,
        loading: false,
        selectedBattleId: '9501',
        selectedAnchorId: '501',
        isLocal: true,
        fetchingAnchorId: null,
      },
      global: { plugins: [ElementPlus] },
    })
    expect(wrapper.findAll('.pk-anchor-chip')).toHaveLength(9)
    expect(wrapper.text()).toContain('百人完整榜')
    expect(wrapper.text()).toContain('平台匿名位')
    // 只有非匿名本房大哥可点击，111111 不渲染按钮
    expect(wrapper.findAll('button.rank-user-name')).toHaveLength(1)
    const fetchBtn = wrapper.findAll('button').find((b) => b.text().includes('查完整榜'))
    expect(fetchBtn).toBeDefined()
    await fetchBtn!.trigger('click')
    expect(wrapper.emitted('fetch-ranklist')?.[0]?.[0]).toEqual(
      expect.objectContaining({ battleId: '9501', anchorId: '501', secAnchorId: 'SEC_501' }),
    )

    // 切到分值变化子视图，展示 +300 涨分与 001.mp4 录像定位
    const changesBtn = wrapper.findAll('button').find((b) => b.text().includes('分值变化'))!
    await changesBtn.trigger('click')
    expect(wrapper.text()).toContain('+300')
    expect(wrapper.text()).toContain('001.mp4')

    // 2) 非本机（局域网只读）不显示手动查完整榜按钮
    const lanWrapper = mount(RoomPkPanel, {
      props: {
        data: pkResp,
        loading: false,
        selectedBattleId: '9501',
        selectedAnchorId: '502',
        isLocal: false,
        fetchingAnchorId: null,
      },
      global: { plugins: [ElementPlus] },
    })
    expect(lanWrapper.findAll('button').find((b) => b.text().includes('查完整榜'))).toBeUndefined()
    expect(lanWrapper.text()).toContain('外房主播榜')
    await lanWrapper.get('button.rank-user-name').trigger('click')
    expect(lanWrapper.emitted('select-contributor')?.[0]?.[0]).toEqual(
      expect.objectContaining({ anchorId: '502', isHost: false, battleId: '9501' }),
    )

    // 3) 双阵营团战按红方（我方）/蓝方（对方）分组展示，且仅带 sec_uid 的非匿名贡献者可点击
    const teamBattle = makeNineAnchorBattle({
      mode_label: '团战',
      is_team_mode: true,
      anchor_count: 4,
      anchors: [
        { anchor_id: '501', nickname: '我方主', team_id: 1, team_score: '1500', value: '900', display: '900', battle_rank: 1, is_host: true },
        { anchor_id: '502', nickname: '我方友', team_id: 1, team_score: '1500', value: '600', display: '600', battle_rank: 2, is_host: false },
        { anchor_id: '503', nickname: '蓝方一', team_id: 2, team_score: '1100', value: '700', display: '700', battle_rank: 1, is_host: false },
        { anchor_id: '504', nickname: '蓝方二', team_id: 2, team_score: '1100', value: '400', display: '400', battle_rank: 2, is_host: false },
      ],
      contributors_by_anchor: {
        '501': {
          anchor_id: '501',
          source_scope: 'ws_top20',
          total_uv: null,
          users: [
            { uid: null, sec_uid: 'SEC_ONLY_1', nickname: '仅sec观众', position: 1, value: '300', is_anonymous: false, user_key: 'sec:SEC_ONLY_1' },
          ],
        },
      },
    })
    const teamWrapper = mount(RoomPkPanel, {
      props: {
        data: { ...pkResp, battles: [teamBattle], selected_battle: teamBattle },
        loading: false,
        selectedBattleId: '9501',
        selectedAnchorId: '501',
        isLocal: false,
        fetchingAnchorId: null,
      },
      global: { plugins: [ElementPlus] },
    })
    expect(teamWrapper.text()).toContain('红方（我方阵营 · 2人）')
    expect(teamWrapper.text()).toContain('蓝方（对方阵营 · 2人）')
    expect(teamWrapper.findAll('button.rank-user-name')).toHaveLength(1)
    expect(teamWrapper.text()).not.toContain('平台匿名位')
  })

  it('VisitorCardDialog 对纯外房 PK 贡献者隐藏本房公屏筛选按钮，保留跨场历史入口', async () => {
    mockRoomsApi.visitorCard.mockResolvedValue({
      user: { uid: '90002', sec_uid: 'SEC_90002', nickname: '外房榜一大哥', pay_grade_level: 39 },
      user_key: 'uid:90002',
      activity: {
        gift_diamonds: 0, gift_count: 0, thousand_rank: null, audience34_rank: null,
        chat_count: 0, last_active_at: null, is_active: false,
      },
      in_visitor_archive: false,
    })
    const wrapper = mount(VisitorCardDialog, {
      attachTo: document.body,
      props: {
        modelValue: true,
        targetId: 't-1',
        roomId: '77001',
        userKey: 'uid:90002',
        fallbackLabel: '外房榜一大哥',
        pkContext: { anchorNickname: '主播2', isHost: false, modeLabel: '巅峰赛', scoreValue: '800', rankPosition: 1 },
      },
      global: { plugins: [ElementPlus], stubs: { teleport: true } },
    })
    await flushPromises()
    expect(wrapper.text()).toContain('外房 PK 贡献者')
    expect(wrapper.text()).toContain('查 TA 跨场历史')
    expect(wrapper.text()).not.toContain('在本房公屏仅看 TA')
    expect(wrapper.text()).not.toContain('只看 TA 本场')
  })

  it('VisitorSearchDrawer 默认 scope=room、切换 scope=all 可搜外房 PK 并触发 jump-pk 联动', async () => {
    mockRoomsApi.searchVisitors.mockResolvedValueOnce({
      items: [], total: 0, limit: 50, offset: 0, scope: 'room', available_years: [2026],
    }).mockResolvedValueOnce({
      items: [
        {
          uid: '90003',
          sec_uid: 'SEC_90003',
          user_key: 'uid:90003',
          latest_nickname: '纯外房路人',
          latest_display_name: '纯外房路人',
          aliases: [],
          pay_grade_level: 36,
          first_seen_at: 1766400000,
          last_seen_at: 1766400300,
          session_count: 0,
          external_pk_count: 2,
          years: [2026],
        },
      ],
      total: 1, limit: 50, offset: 0, scope: 'all', available_years: [2026],
    })
    mockRoomsApi.visitorAppearances.mockResolvedValue({
      profile: {
        uid: '90003', sec_uid: 'SEC_90003', user_key: 'uid:90003',
        latest_nickname: '纯外房路人', latest_display_name: '纯外房路人', aliases: [],
        pay_grade_level: 36, first_seen_at: 1766400000, last_seen_at: 1766400300,
        session_count: 0, external_pk_count: 2, years: [2026],
      },
      items: [
        {
          appearance_kind: 'pk_external',
          target_id: 't-1',
          room_id: '77001',
          anchor_uid: '501',
          anchor_nickname: '主播1',
          started_at: 1766400300,
          observed_at: 1766400300,
          year: 2026,
          display_name: '纯外房路人',
          nickname: '纯外房路人',
          fans_club_level: null,
          pay_grade_level: 36,
          hidden: false,
          mystery_man: null,
          user_key: 'uid:90003',
          battle_id: '9501',
          peer_anchor_id: '502',
          peer_anchor_nickname: '主播2',
          peer_room_id: '77002',
          mode_label: '巅峰赛',
          score_value: 888,
          rank_position: 1,
        },
      ],
      total: 1, limit: 100, offset: 0, scope: 'all', available_years: [2026],
    })

    const wrapper = mount(VisitorSearchDrawer, {
      attachTo: document.body,
      props: { modelValue: true, targets: [{ id: 't-1', nickname: '主播1', raw: 'live-1' }] },
      global: { plugins: [ElementPlus] },
    })
    await flushPromises()
    await wrapper.get('input').setValue('纯外房路人')
    await wrapper.findAll('button').find((b) => b.text().trim() === '搜索')!.trigger('click')
    await flushPromises()
    expect(mockRoomsApi.searchVisitors).toHaveBeenLastCalledWith(expect.objectContaining({ scope: 'room' }))

    // 切到「全部（含纯外房）」后自动重搜并展示外房 PK 次数
    await wrapper.findAll('button').find((b) => b.text().includes('全部（含纯外房）'))!.trigger('click')
    await flushPromises()
    expect(mockRoomsApi.searchVisitors).toHaveBeenLastCalledWith(expect.objectContaining({ scope: 'all' }))
    expect(wrapper.text()).toContain('外房 PK 2 次')

    // 点开历史 -> 点击外房 PK 打卡行 -> 触发 jump-pk 定位到捕获场次 + 战局 + 对方主播
    await wrapper.get('.vs-person-card').trigger('click')
    await flushPromises()
    expect(wrapper.text()).toContain('外房 PK')
    expect(wrapper.text()).toContain('主播2')
    expect(wrapper.text()).toContain('888 分')
    await wrapper.get('.vs-appearance-row').trigger('click')
    expect(wrapper.emitted('jump-pk')?.[0]?.[0]).toEqual({
      targetId: 't-1',
      roomId: '77001',
      battleId: '9501',
      peerAnchorId: '502',
    })
  })
})
