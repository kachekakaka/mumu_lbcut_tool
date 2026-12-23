import { afterEach, describe, expect, it, vi } from 'vitest'
import { enableAutoUnmount, flushPromises, mount } from '@vue/test-utils'
import ElementPlus from 'element-plus'
import { createMemoryHistory, createRouter } from 'vue-router'
import { api } from '../src/api'
import { companionApi } from '../src/api/companion'
import { roomsApi } from '../src/api/rooms'
import * as segmentUploadsMod from '../src/api/segmentUploads'
import BaiduSettings from '../src/components/BaiduSettings.vue'
import CompanionSettingsDialog from '../src/components/CompanionSettingsDialog.vue'
import RoomRankPanel from '../src/components/RoomRankPanel.vue'
import TaskDetail from '../src/components/TaskDetail.vue'
import VisitorSearchDrawer from '../src/components/VisitorSearchDrawer.vue'
import { reasonLabel } from '../src/labels'
import { connection } from '../src/poller'
import RoomsView from '../src/views/RoomsView.vue'

enableAutoUnmount(afterEach)
afterEach(() => {
  vi.restoreAllMocks()
  vi.unstubAllGlobals()
  connection.ok = null
  connection.system = null
})

describe('第 4 批 T97：任务详情原始流手动停止中性展示', () => {
  it('reasonLabel 避免 code 与 detail 重复，TaskDetail 对 stopped_by_user 展示中性提示', async () => {
    expect(reasonLabel({ code: 'stopped_by_user', detail: 'stopped_by_user' })).toBe('已手动停止')
    expect(reasonLabel({ code: 'stopped_by_user', detail: '已手动停止' })).toBe('已手动停止')
    expect(reasonLabel({ code: 'timeout_killed', detail: '合卷超时' })).toBe('原始流处理超时：合卷超时')

    connection.ok = true
    vi.spyOn(api, 'taskDetail').mockResolvedValue({
      target_id: 't1',
      session_key: 'room:9001',
      nickname: '简爱',
      target_raw: 'https://live.douyin.com/9001',
      room_id: '9001',
      started_at: 1000,
      updated_at: 1200,
      ended_at: 1200,
      active: false,
      overall_status: 'finished',
      has_issue: false,
      issue_summary: null,
      can_stop: false,
      focus_job_id: null,
      simulator: null,
      simulator_jobs: [],
      origin: null,
      companion: null,
      origin_detail: {
        state: 'finished',
        actual_label: '原画',
        actual_resolution: '1080p',
        target_min_tier: 4,
        target_max_tier: 5,
        actual_tier: 5,
        disk_stopped: false,
        reconnect_count: 0,
        estimated_gap_sec: 0,
        hls_missing_segments: 0,
        published_volumes: 1,
        pending_volumes: 0,
        failed_volumes: 0,
        cleanup_warning_volumes: 0,
        cleanup_retry_volumes: 0,
        permanent_error: { code: 'stopped_by_user', detail: 'stopped_by_user' },
        last_error: { code: 'stopped_by_user', detail: 'stopped_by_user' },
        directory: 'E:/rec/简爱/场次',
        updated_at: 1200,
        volumes: [],
      },
      companion_detail: null,
    })

    const wrapper = mount(TaskDetail, {
      props: { targetId: 't1', sessionKey: 'room:9001' },
      global: { plugins: [ElementPlus] },
    })
    await flushPromises()

    expect(wrapper.text()).toContain('原始流已手动停止')
    expect(wrapper.text()).not.toContain('原始流永久异常')
    expect(wrapper.text()).not.toContain('最近异常')
    expect(wrapper.find('.el-alert--info').exists()).toBe(true)
    expect(wrapper.find('.el-alert--error').exists()).toBe(false)
  })
})

describe('第 4 批 T82：伴随原始报文开关与百度网盘零复制直传勾选', () => {
  it('CompanionSettingsDialog 支持 save_raw_archive 默认开启并提交修改', async () => {
    vi.stubGlobal('location', { origin: segmentUploadsMod.CONSOLE_ORIGIN, hostname: '127.0.0.1' })
    vi.spyOn(companionApi, 'getSettings').mockResolvedValue({
      thousand_interval_sec: 60,
      audience34_interval_sec: 120,
      http_min_interval_sec: 1.5,
      merge_grace_sec: 300,
      save_raw_archive: true,
      credential: {
        mode: 'inline',
        state: 'valid',
        collector_uid: '888',
        nickname: '采集号',
        source_path: null,
        verified_at: 1000,
        last_error: null,
      },
    })
    const saveSpy = vi.spyOn(companionApi, 'saveSettings').mockResolvedValue({
      thousand_interval_sec: 60,
      audience34_interval_sec: 120,
      http_min_interval_sec: 1.5,
      merge_grace_sec: 300,
      save_raw_archive: false,
      credential: {
        mode: 'inline',
        state: 'valid',
        collector_uid: '888',
        nickname: '采集号',
        source_path: null,
        verified_at: 1000,
        last_error: null,
      },
    })

    const wrapper = mount(CompanionSettingsDialog, {
      attachTo: document.body,
      props: { modelValue: true },
      global: { plugins: [ElementPlus], stubs: { teleport: true } },
    })
    await flushPromises()

    // T116：切到「周期与合场」胶囊 Tab 查看原始报文留存开关与悬浮 Tips
    const scheduleTab = wrapper.findAll('[role="tab"]').find((t) => t.text().includes('周期与合场'))!
    await scheduleTab.trigger('click')
    await flushPromises()

    expect(wrapper.text()).toContain('原始报文留存（伴随数据/raw/）')
    const tips = wrapper.findAllComponents({ name: 'ElTooltip' }).map((t) => String(t.props('content') ?? '')).join(' ')
    expect(tips).toContain('绝不保存任何 Cookie')

    const sw = wrapper.findComponent({ name: 'ElSwitch' })
    expect(sw.props('modelValue')).toBe(true)
    await sw.vm.$emit('update:modelValue', false)
    await wrapper.get('form').trigger('submit')
    await flushPromises()

    expect(saveSpy).toHaveBeenCalledWith(expect.objectContaining({ save_raw_archive: false }))
  })

  it('BaiduSettings 默认勾选同时备份原始报文，取消包含伴随时禁用子勾选并提交 false', async () => {
    vi.stubGlobal('location', { origin: segmentUploadsMod.CONSOLE_ORIGIN, hostname: '127.0.0.1' })
    const preview = {
      session_key: null,
      session_started: false,
      delivery_phase: null,
      locked: false,
      lock_reason: null,
      clip_count: 0,
      origin_active: false,
      origin_volumes: 0,
    }
    const fetchMock = vi.fn(async (_url: string, init?: RequestInit) => {
      if (!init || !init.method || init.method === 'GET') {
        return {
          ok: true,
          json: async () => ({
            enabled: true,
            revision: 1,
            deployment: 'dep-1',
            accounts: [{ id: 'acc-1', remote_user_id: '302', display_name: '网盘甲', default_directory: '/回放' }],
            saved: {
              deployment: 'dep-1',
              account: { id: 'acc-1', remote_user_id: '302', display_name: '网盘甲' },
              parent: '/回放',
              include_companion: true,
              include_companion_raw: true,
              include_origin_stream: true,
            },
            preview,
          }),
        }
      }
      const parsed = JSON.parse(String(init.body))
      return {
        ok: true,
        json: async () => ({
          enabled: true,
          revision: 2,
          saved: {
            deployment: 'dep-1',
            account: { id: 'acc-1', remote_user_id: '302', display_name: '网盘甲' },
            parent: parsed.parent,
            include_companion: parsed.include_companion,
            include_companion_raw: parsed.include_companion_raw,
            include_origin_stream: parsed.include_origin_stream,
          },
          preview,
        }),
      }
    })
    vi.stubGlobal('fetch', fetchMock)

    const wrapper = mount(BaiduSettings, {
      props: { path: '/session-uploads/t1' },
      global: { plugins: [ElementPlus] },
    })
    await flushPromises()

    expect(wrapper.text()).toContain('含伴随（含原始报文）')
    expect(wrapper.text()).toContain('同时备份伴随原始报文（伴随数据/raw/）')
    const baiduTips = wrapper.findAllComponents({ name: 'ElTooltip' }).map((t) => String(t.props('content') ?? '')).join(' ')
    expect(baiduTips).toContain('零复制直传')

    const checks = wrapper.findAllComponents({ name: 'ElCheckbox' })
    // 0: 包含伴随文件, 1: 同时备份伴随原始报文, 2: 包含原始流文件, 3: 确认框
    expect(checks[0]!.props('modelValue')).toBe(true)
    expect(checks[1]!.props('modelValue')).toBe(true)
    expect(checks[1]!.props('disabled')).toBe(false)

    // 取消勾选“包含伴随文件”后，子勾选自动禁用
    await checks[0]!.vm.$emit('update:modelValue', false)
    await flushPromises()
    expect(checks[1]!.props('disabled')).toBe(true)

    await checks[3]!.vm.$emit('update:modelValue', true)
    await wrapper.get('form').trigger('submit')
    await flushPromises()

    const postCall = fetchMock.mock.calls.find((c) => c[1]?.method === 'POST')
    expect(postCall).toBeDefined()
    const payload = JSON.parse(String(postCall![1]!.body))
    expect(payload.include_companion).toBe(false)
    expect(payload.include_companion_raw).toBe(false)
  })
})

describe('第 4 批 T95：跨场搜观众、单场查历史与神秘人隔离', () => {
  it('RoomRankPanel 仅为带稳定账号标识的观众展示查历史，纯匿名神秘人不显示', async () => {
    const wrapper = mount(RoomRankPanel, {
      props: {
        tab: 'visitors',
        data: null,
        topGifters: [],
        selectedSeq: null,
        loading: false,
        visitorPage: 1,
        visitors: {
          available: true,
          sealed: true,
          total: 2,
          limit: 50,
          offset: 0,
          items: [
            { uid: '1001', sec_uid: 'sec_u1', display_name: '铁粉甲', nickname: '铁粉甲', user_key: 'uid:1001' },
            { uid: null, sec_uid: null, webcast_uid: 'w_anon', display_name: '神秘人三阶', nickname: null, hidden: true, mystery_man: 2, user_key: 'wuid:w_anon' },
          ],
        },
      },
      global: { plugins: [ElementPlus] },
    })

    const histBtns = wrapper.findAll('.history-chip-btn')
    expect(histBtns).toHaveLength(1)
    await histBtns[0]!.trigger('click')
    expect(wrapper.emitted('lookup-history')?.[0]?.[0]).toEqual({ userKey: 'uid:1001', label: '铁粉甲' })
  })

  it('VisitorSearchDrawer 支持跨场搜人、查看历史出场并跳回目标场次自动按人筛选', async () => {
    const searchSpy = vi.spyOn(roomsApi, 'searchVisitors').mockResolvedValue({
      items: [{
        uid: '1001',
        sec_uid: 'sec_u1',
        user_key: 'uid:1001',
        latest_nickname: '新名字',
        latest_display_name: '新名字',
        aliases: ['老名字'],
        pay_grade_level: 28,
        first_seen_at: 1700000000,
        last_seen_at: 1760000000,
        session_count: 3,
        years: [2026, 2025],
      }],
      total: 1,
      limit: 50,
      offset: 0,
      available_years: [2026, 2025],
    })
    const appSpy = vi.spyOn(roomsApi, 'visitorAppearances').mockResolvedValue({
      profile: {
        uid: '1001',
        sec_uid: 'sec_u1',
        user_key: 'uid:1001',
        latest_nickname: '新名字',
        latest_display_name: '新名字',
        aliases: ['老名字'],
        pay_grade_level: 28,
        first_seen_at: 1700000000,
        last_seen_at: 1760000000,
        session_count: 3,
        years: [2026, 2025],
      },
      items: [{
        target_id: 't-b',
        room_id: 'r2026',
        anchor_uid: '9002',
        anchor_nickname: '主播乙',
        started_at: 1760000000,
        year: 2026,
        display_name: '新名字',
        nickname: '新名字',
        fans_club_level: 10,
        pay_grade_level: 28,
        hidden: false,
        mystery_man: null,
        user_key: 'uid:1001',
      }],
      total: 1,
      limit: 100,
      offset: 0,
      available_years: [2026, 2025],
    })

    const wrapper = mount(VisitorSearchDrawer, {
      attachTo: document.body,
      props: { modelValue: true, targets: [{ id: 't-b', nickname: '主播乙', raw: '2' }] },
      global: { plugins: [ElementPlus] },
    })
    await flushPromises()

    const input = wrapper.find('input')
    await input.setValue('老名字')
    const searchBtn = wrapper.findAll('button').find((b) => b.text().trim() === '搜索')!
    await searchBtn.trigger('click')
    await flushPromises()

    expect(searchSpy).toHaveBeenCalledWith(expect.objectContaining({ q: '老名字' }))
    expect(wrapper.text()).toContain('新名字')
    expect(wrapper.text()).toContain('曾用名：老名字')
    expect(wrapper.text()).toContain('3 场')
    expect(wrapper.text()).toContain('荣耀 28 级')
    expect(wrapper.text()).not.toContain('财富')

    await wrapper.get('.vs-person-card').trigger('click')
    await flushPromises()
    expect(appSpy).toHaveBeenCalledWith(expect.objectContaining({ user_key: 'uid:1001' }))
    expect(wrapper.text()).toContain('主播乙')
    expect(wrapper.text()).toContain('荣耀 28级')
    expect(wrapper.text()).not.toContain('财富')

    await wrapper.get('.vs-appearance-row').trigger('click')
    expect(wrapper.emitted('jump')?.[0]?.[0]).toEqual({
      targetId: 't-b',
      roomId: 'r2026',
      userKey: 'uid:1001',
      label: '新名字',
    })
  })

  it('RoomsView 顶部提供跨场搜观众按钮，跳转后自动切场次并携带 user_key 筛公屏', async () => {
    vi.spyOn(api, 'targets').mockResolvedValue({ items: [], total: 0, limit: 200, offset: 0, generated_at: 100 })
    vi.spyOn(roomsApi, 'list').mockResolvedValue({
      items: [{
        target_id: 't1', room_id: 'r1', nickname: '主播甲', web_rid: '1', is_live: false, finalizing: false,
        state: 'finished', started_at: 1000, ended_at: 1600, updated_at: 1600, message_count: 5,
        thousand_updated_at: null, thousand_changes: 0, audience34_updated_at: null, audience34_changes: 0,
        gap_count: 0, segment_count: 0, has_directory: true, last_error: null,
      }],
      total: 1, limit: 100, offset: 0, generated_at: 100,
    })
    vi.spyOn(roomsApi, 'summary').mockResolvedValue({
      room: {
        target_id: 't1', room_id: 'r1', nickname: '主播甲', web_rid: '1', state: 'finished', is_live: false,
        finalizing: false, directory_ready: true, started_at: 1000, ended_at: 1600, duration_sec: 600,
        data_updated_at: 1600, thousand_changes: 0, audience34_changes: 0, last_error: null, has_partial_line_skipped: false,
      },
      metrics: {
        chat_count: 1, emoji_chat_count: 0, total_chat_count: 1, standard_gift_groups: 0, light_gift_count: 0,
        standard_gift_diamonds: 0, light_gift_diamonds: 0, estimated_total_diamonds: 0, gift_sender_count: 0,
        member_events: 0, unique_member_users: 0, social_count: 0, fansclub_count: 0,
        thousand_count: 0, thousand_online_count: 0, audience34_count: 0,
        gap_count: 0, gap_total_sec: 0, total_messages: 1, effective_messages: 1,
      },
      type_counts: { chat: 1, emoji_chat: 0, gift: 0, light_gift: 0, member: 0, social: 0, fansclub: 0, thousand_milestone: 0, pk: 0 },
      bucket_sec: 60, buckets: [], highlights: [], top_gifters: [], segments: [], gaps: [], generated_at: 100,
    })
    const msgSpy = vi.spyOn(roomsApi, 'messages').mockResolvedValue({
      items: [
        {
          seq: 1,
          message_id: 'm1',
          event_type: 'chat',
          received_at: 1001,
          received_at_bj: '2026-12-19 00:00:01',
          platform_time: 1001,
          platform_time_unit: 's',
          sender: { uid: null, sec_uid: null, webcast_uid: 'w_m1', display_name: '神秘人三阶', nickname: null, desensitized_nickname: null, hidden: true, mystery_man: 2 },
          recipient: null,
          user_key: 'wuid:w_m1',
          content: '测试神秘人发言',
          detail: {},
          gift_summary: null,
          segment_ref: null,
        },
        {
          seq: 2,
          message_id: 'm2',
          event_type: 'chat',
          received_at: 1002,
          received_at_bj: '2026-12-19 00:00:02',
          platform_time: 1002,
          platform_time_unit: 's',
          sender: { uid: '1001', sec_uid: 'sec_1001', webcast_uid: 'w_1001', display_name: '铁粉甲', nickname: '铁粉甲', desensitized_nickname: null, mystery_man: null },
          recipient: null,
          user_key: 'uid:1001',
          content: '测试实名发言',
          detail: {},
          gift_summary: null,
          segment_ref: null,
        },
      ],
      total: 2, limit: 100, offset: 0, collapse_gifts: true, order: 'desc', generated_at: 100,
    })
    vi.spyOn(roomsApi, 'ranks').mockResolvedValue({
      source: 'thousand', timeline: [], snapshot: null, latest_checked_at: null, latest_changed_at: null, generated_at: 100,
    })

    const router = createRouter({
      history: createMemoryHistory(),
      routes: [{ path: '/rooms', component: RoomsView }, { path: '/rooms/:targetId/:roomId', component: RoomsView }],
    })
    await router.push('/rooms')
    await router.isReady()
    const wrapper = mount(RoomsView, { global: { plugins: [ElementPlus, router], stubs: { teleport: true } } })
    await flushPromises()

    // 验证公屏神秘人（仅有 wuid: 无 uid/sec_uid）仅渲染一次昵称且不显示「历史」按钮；实名观众显示一次「历史」按钮
    const danmuRows = wrapper.findAll('.danmu-row')
    expect(danmuRows).toHaveLength(2)
    const mysteryRow = danmuRows.find((r) => r.text().includes('神秘人三阶'))!
    const realRow = danmuRows.find((r) => r.text().includes('铁粉甲'))!
    expect(mysteryRow.text().match(/神秘人三阶/g)).toHaveLength(1)
    expect(mysteryRow.find('.danmu-history-btn').exists()).toBe(false)
    expect(realRow.text().match(/铁粉甲/g)).toHaveLength(1)
    expect(realRow.find('.danmu-history-btn').exists()).toBe(true)

    const openBtn = wrapper.findAll('button').find((b) => b.text().trim() === '跨场搜观众')
    expect(openBtn).toBeDefined()

    const drawer = wrapper.findComponent(VisitorSearchDrawer)
    drawer.vm.$emit('jump', { targetId: 't2', roomId: 'r2', userKey: 'uid:1001', label: '老朋友' })
    await flushPromises()

    expect(router.currentRoute.value.path).toBe('/rooms/t2/r2')
    expect(msgSpy).toHaveBeenLastCalledWith('t2', 'r2', expect.objectContaining({ user_key: 'uid:1001' }))
  })
})
