import { afterEach, describe, expect, it, vi } from 'vitest'
import { enableAutoUnmount, flushPromises, mount } from '@vue/test-utils'
import { nextTick } from 'vue'
import ElementPlus, { ElMessageBox } from 'element-plus'
import { createMemoryHistory, createRouter } from 'vue-router'
import { api } from '../src/api'
import { roomsApi } from '../src/api/rooms'
import { segmentUploads } from '../src/api/segmentUploads'
import type { Instance, Job, Segment, SegmentGroup, SessionTask, SessionTaskDetail, Target } from '../src/api/types'
import { actionTick, connection, tick } from '../src/poller'
import JobsView from '../src/views/JobsView.vue'
import OverviewView from '../src/views/OverviewView.vue'
import RoomsView from '../src/views/RoomsView.vue'
import SegmentsView from '../src/views/SegmentsView.vue'
import TargetsView from '../src/views/TargetsView.vue'

enableAutoUnmount(afterEach)
afterEach(() => {
  vi.restoreAllMocks()
  vi.useRealTimers()
  connection.ok = null
  connection.system = null
})

function readySystem(credState: 'unconfigured' | 'valid' | 'invalid' = 'valid') {
  connection.ok = true
  connection.system = {
    scheduler_running: true,
    discovered_instance_count: 2,
    service_state: 'running',
    last_tick_at: 100,
    server_time: 100,
    companion_credential_state: credState,
    service_version: '0.2.0',
    api_version: 1,
    statistics_timezone: 'Asia/Shanghai',
    frontend_available: true,
  }
  vi.spyOn(api, 'system').mockResolvedValue(connection.system)
}

function makeJob(extra: Partial<Job> = {}): Job {
  return {
    id: 'job-1',
    target_id: 't1',
    nickname: '测试主播',
    target_raw: 'https://live.douyin.com/1',
    vmindex: 1,
    status: 'running',
    created_at: 1000,
    started_at: 1005,
    recording_started_at: 1010,
    ended_at: null,
    exit_code: null,
    stop_reason: null,
    error_reason: null,
    recovery_context: null,
    elapsed_sec: 120,
    fps: 30,
    room_identity_status: 'verified',
    room_identity_checked_at: 1100,
    room_identity_confirmed_at: 1100,
    room_identity_age_sec: 1,
    room_identity_stale: false,
    room_identity_reason: null,
    heartbeat_at: 1120,
    finished_segment_count: 2,
    aborted_segment_count: 0,
    reconcile_requested: false,
    archive_problem: null,
    ...extra,
  }
}

function makeTask(extra: Partial<SessionTask> = {}): SessionTask {
  return {
    target_id: 't1',
    session_key: 'room:1001',
    nickname: '三路主播',
    target_raw: 'https://live.douyin.com/1001',
    room_id: '1001',
    started_at: 1000,
    updated_at: 1120,
    ended_at: null,
    active: true,
    overall_status: 'running',
    has_issue: false,
    issue_summary: null,
    can_stop: true,
    simulator: {
      latest_job: makeJob({ id: 'j-now' }),
      attempt_count: 2,
      finished_segment_count: 2,
      aborted_segment_count: 1,
    },
    origin: {
      state: 'recording',
      actual_label: '原画',
      actual_resolution: '1080p',
      reconnect_count: 1,
      estimated_gap_sec: 4,
      hls_missing_segments: 0,
      published_volumes: 1,
      pending_volumes: 0,
      failed_volumes: 0,
      cleanup_warning_volumes: 1,
      cleanup_retry_volumes: 0,
      permanent_error: null,
      last_error: null,
      directory: 'D:/rec/主播/场次',
      updated_at: 1120,
    },
    companion: {
      state: 'collecting',
      room_id: '1001',
      message_count: 88,
      thousand_updated_at: 1110,
      thousand_changes: 3,
      audience34_updated_at: 1115,
      audience34_changes: 5,
      gap_count: 0,
      last_error: null,
      directory: 'D:/rec/主播/场次/伴随数据',
      updated_at: 1120,
    },
    ...extra,
  }
}

function makeTarget(extra: Partial<Target> = {}): Target {
  return {
    id: 't1',
    raw: 'https://live.douyin.com/1',
    nickname: '测试主播',
    created_at: 1,
    updated_at: 1,
    trusted_status: 'ended',
    observed_status: 'ended',
    observed_at: 10,
    confirmed_at: 10,
    auto_record: true,
    simulator_enabled: true,
    priority: 2,
    bound_vmindex: null,
    bound_instance_name: null,
    bound_instance_status: null,
    companion_enabled: false,
    companion_state: null,
    origin_stream_enabled: false,
    origin_stream_min_tier: 5,
    origin_stream_max_tier: 5,
    origin_stream: null,
    room_id: '1001',
    anchor_uid: '2001',
    session_key: 'room:1001',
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

describe('第 3 批 T96 多通道任务页、详情抽屉与跨页联动', () => {
  it('任务页一行汇总展示三通道与重试角标，点停止本场调用 stopTarget，旧链接反查详情且完结历史停刷', async () => {
    readySystem()
    const activeTask = makeTask()
    const historyDetail: SessionTaskDetail = {
      ...makeTask({
        target_id: 't2',
        session_key: 'room:2002',
        nickname: '历史原流主播',
        active: false,
        overall_status: 'failed',
        has_issue: true,
        issue_summary: '原始流 1 卷失败',
        can_stop: false,
        simulator: null,
        companion: null,
      }),
      focus_job_id: null,
      simulator_jobs: [],
      origin_detail: {
        state: 'finished',
        actual_label: '原画',
        actual_resolution: '1080p',
        target_min_tier: 4,
        target_max_tier: 5,
        actual_tier: 5,
        disk_stopped: false,
        reconnect_count: 2,
        estimated_gap_sec: 12,
        hls_missing_segments: 0,
        published_volumes: 0,
        pending_volumes: 0,
        failed_volumes: 1,
        cleanup_warning_volumes: 1,
        cleanup_retry_volumes: 0,
        permanent_error: { code: 'timeout_killed', detail: '合卷超时' },
        last_error: { code: 'timeout_killed', detail: '合卷超时' },
        directory: 'D:/rec/历史/场次',
        updated_at: 900,
        volumes: [{
          volume_index: 1,
          state: 'failed',
          file_name: '001.mp4',
          file_path: 'D:/rec/历史/场次/原始流/001.mp4',
          size_bytes: 52428800,
          duration_sec: 300,
          has_audio: true,
          actual_label: '原画',
          source_count: 1,
          sources_cleaned: false,
          io_attempts: 2,
          retry_at: null,
          error_code: 'timeout_killed',
          error_detail: 'work_cleanup_pending:PermissionError',
          error: { code: 'timeout_killed', detail: 'work_cleanup_pending:PermissionError' },
          published_at: null,
          cleanup_warning: true,
        }],
      },
      companion_detail: null,
    }

    vi.spyOn(api, 'targets').mockResolvedValue({ items: [], total: 0, limit: 200, offset: 0, generated_at: 100 })
    const tasksSpy = vi.spyOn(api, 'tasks').mockResolvedValue({
      items: [activeTask],
      total: 1,
      limit: 50,
      offset: 0,
      generated_at: 100,
    })
    const detailSpy = vi.spyOn(api, 'taskDetail').mockResolvedValue(historyDetail)
    const stopSpy = vi.spyOn(api, 'stopTarget').mockResolvedValue({ command_id: 'cmd-1', status: 'succeeded' })
    vi.spyOn(api, 'command').mockResolvedValue({
      id: 'cmd-1', request_id: 'r1', kind: 'stop_target', subject: 't1', status: 'succeeded',
      result: { outcome: 'stop_requested' }, error_code: null, message: null, created_at: 100, started_at: 100, finished_at: 100,
    })
    vi.spyOn(ElMessageBox, 'confirm').mockResolvedValue('confirm' as any)

    const router = createRouter({
      history: createMemoryHistory(),
      routes: [{ path: '/:p(.*)', component: { template: '<div/>' } }],
    })
    await router.push('/jobs?target_id=t2&session_key=room:2002')
    await router.isReady()

    const wrapper = mount(JobsView, { global: { plugins: [ElementPlus, router] } })
    await flushPromises()

    expect(tasksSpy).toHaveBeenCalled()
    expect(wrapper.text()).toContain('三路主播')
    expect(wrapper.text()).toContain('×2 次')
    expect(wrapper.text()).toContain('原画 1080p')
    expect(wrapper.text()).toContain('88 条消息')
    expect(wrapper.text()).toContain('清理告警 1 卷')

    // 抽屉直接加载历史原始流详情并展示分卷失败与清理告警；同时自动切至历史视图；已完结历史详情不再跟随 tick 空刷，但操作触发 actionTick 会补刷一次
    expect(detailSpy).toHaveBeenCalledTimes(1)
    expect(detailSpy).toHaveBeenCalledWith({ target_id: 't2', session_key: 'room:2002' })
    expect(tasksSpy).toHaveBeenCalledWith(expect.objectContaining({ active: false }))
    expect(wrapper.text()).toContain('001.mp4')
    expect(wrapper.text()).toContain('原始流处理超时')
    tick.value++
    await nextTick()
    await flushPromises()
    expect(detailSpy).toHaveBeenCalledTimes(1)
    actionTick.value++
    await nextTick()
    await flushPromises()
    expect(detailSpy).toHaveBeenCalledTimes(2)

    // 行内「停止本场」按钮调 stopTarget
    const stopBtn = wrapper.findAll('button').find((b) => b.text().trim() === '停止本场')
    expect(stopBtn).toBeDefined()
    await stopBtn!.trigger('click')
    await flushPromises()
    expect(stopSpy).toHaveBeenCalledWith('t1', 'room:1001', expect.any(String))
  })

  it('总览页点击原始流与伴随单场告警直接跳转对应场次任务详情', async () => {
    readySystem()
    vi.spyOn(api, 'instances').mockResolvedValue({ items: [], total: 0, limit: 200, offset: 0, generated_at: 100 })
    vi.spyOn(api, 'overview').mockResolvedValue({
      instance_counts: { idle: 1, offline: 0 },
      job_counts: {},
      recording_count: 0,
      pending_count: 0,
      today_finished_segments: 0,
      statistics_timezone: 'Asia/Shanghai',
      generated_at: 100,
      companion_credential_state: 'valid',
      alerts: {
        items: [
          {
            type: 'origin_volume_failed',
            object_type: 'origin_volume',
            target_id: 't4',
            session_key: 'room:r4',
            job_id: null,
            segment_index: 1,
            nickname: '原流主播',
            target_raw: null,
            reason: { code: 'timeout_killed', detail: null },
            attempts: null,
            retry_at: null,
            timestamp: 100,
          },
          {
            type: 'companion_rate_limited',
            object_type: 'target',
            target_id: 't3',
            session_key: 'room:r3',
            job_id: null,
            segment_index: null,
            nickname: '伴随主播',
            target_raw: null,
            reason: { code: 'rate_limited', detail: null },
            attempts: null,
            retry_at: null,
            timestamp: 99,
          },
        ],
        total: 2,
        limit: 20,
        offset: 0,
        generated_at: 100,
      },
    })
    const router = createRouter({
      history: createMemoryHistory(),
      routes: [{ path: '/:p(.*)', component: { template: '<div/>' } }],
    })
    await router.push('/')
    await router.isReady()
    const wrapper = mount(OverviewView, { global: { plugins: [ElementPlus, router] } })
    await flushPromises()
    const rows = wrapper.findAll('.el-table__body tr')
    await rows[0]!.trigger('click')
    await flushPromises()
    expect(router.currentRoute.value.path).toBe('/jobs')
    expect(router.currentRoute.value.query).toEqual({ target_id: 't4', session_key: 'room:r4' })
    await rows[1]!.trigger('click')
    await flushPromises()
    expect(router.currentRoute.value.query).toEqual({ target_id: 't3', session_key: 'room:r3' })
  })
})

describe('第 3 批 T89 去冗余轮询、停录精准置灰、切片懒加载与房间后台暂停', () => {
  it('主播页不拉 overview、实例列表不随轮询重拉，自然下播三路全停置灰停止本场，并显示纯原始流/伴随任务', async () => {
    readySystem('valid')
    const overviewSpy = vi.spyOn(api, 'overview')
    const instancesSpy = vi.spyOn(api, 'instances').mockResolvedValue({
      items: [{ vmindex: 1, name: 'M1', status: 'idle', enabled: true, job_id: null, reason: null, updated_at: 1, target_id: null, nickname: null } as Instance],
      total: 1, limit: 200, offset: 0, generated_at: 100,
    })
    const targetList = [
      makeTarget({ id: 't-ended', nickname: '已彻底下播', trusted_status: 'ended', recording_intent: true, origin_stream: { state: 'finished', actual_label: '原画', actual_resolution: '1080p', volume_count: 1, reconnect_count: 0, estimated_gap_sec: 0 }, companion_state: 'finished' }),
      makeTarget({ id: 't-origin', nickname: '纯原始流在录', trusted_status: 'ended', recording_intent: true, origin_stream: { state: 'finalizing', actual_label: '原画', actual_resolution: '1080p', volume_count: 1, reconnect_count: 0, estimated_gap_sec: 0 } }),
      makeTarget({ id: 't-unknown', nickname: '状态暂未知', trusted_status: 'unknown', recording_intent: true }),
      makeTarget({ id: 't-comp', nickname: '纯伴随在采', trusted_status: 'ended', recording_intent: true, companion_state: 'collecting' }),
    ]
    vi.spyOn(api, 'targets').mockResolvedValue({ items: targetList, total: targetList.length, limit: 50, offset: 0, generated_at: 100 })

    const router = createRouter({
      history: createMemoryHistory(),
      routes: [{ path: '/:p(.*)', component: { template: '<div/>' } }],
    })
    await router.push('/targets')
    await router.isReady()
    const wrapper = mount(TargetsView, { global: { plugins: [ElementPlus, router] } })
    await flushPromises()

    expect(overviewSpy).not.toHaveBeenCalled()
    expect(instancesSpy).toHaveBeenCalledTimes(1)
    expect(wrapper.text()).toContain('原始流·收尾中')
    expect(wrapper.text()).toContain('伴随·采集中')

    const stopButtons = wrapper.findAll('button').filter((b) => b.text().trim() === '停止本场')
    expect(stopButtons).toHaveLength(4)
    // t-ended 彻底结束 -> 置灰；t-origin / t-unknown / t-comp -> 可点
    expect(stopButtons[0]!.attributes('disabled')).toBeDefined()
    expect(stopButtons[1]!.attributes('disabled')).toBeUndefined()
    expect(stopButtons[2]!.attributes('disabled')).toBeUndefined()
    expect(stopButtons[3]!.attributes('disabled')).toBeUndefined()
  })

  it('切片页按场次展示模拟器成片与来源分段折叠摘要，操作触发 actionTick 时刷新', async () => {
    readySystem()
    const simGroup = {
      target_id: 't1',
      session_key: 'room:hist-1',
      room_id: 'hist-1',
      nickname: '历史主播',
      target_raw: '1',
      started_at: 1000,
      updated_at: 2000,
      merge_state: 'completed',
      merge_due_at: null,
      job_ids: ['hist-1'],
      latest_job_id: 'hist-1',
      latest_job_status: 'finished',
      volume_count: 1,
      published_count: 1,
      review_count: 0,
      degraded_count: 0,
      pending_volume_count: 0,
      staged_count: 0,
      staged_review_count: 0,
      active_segment_count: 0,
      has_quality_flags: true,
      volumes: [{
        volume_index: 1,
        batch_seq: 1,
        kind: 'normal',
        state: 'published',
        file_name: '001.mp4',
        file_path: 'D:/recordings/001.mp4',
        size_bytes: 52428800,
        duration_sec: 180,
        has_audio: true,
        contains_interrupted: true,
        degraded_from_merge: false,
        source_count: 3,
        sources_cleaned: true,
        io_attempts: 0,
        retry_at: null,
        error_code: null,
        error_detail: null,
        error: null,
        published_at: 2000,
        cleanup_warning: false,
        quality_flags: [{ flag: 'overlay_live_panel_window', suspected_start_time: 1060, triggered_at: 1065, position_kind: 'media' as const, offset_sec: 60 }],
        source_segments: [
          { job_id: 'hist-1', segment_index: 1, status: 'finished', started_at: 1000, ended_at: 1060, duration_sec: 60, media_offset: 0 },
          { job_id: 'hist-1', segment_index: 2, status: 'aborted', started_at: 1060, ended_at: 1120, duration_sec: 60, media_offset: 60 },
          { job_id: 'hist-1', segment_index: 3, status: 'finished', started_at: 1120, ended_at: 1180, duration_sec: 60, media_offset: 120 },
        ],
        can_upload: true,
        can_play: true,
        can_recheck: false,
      }],
      staged_segments: [],
    }
    const simSpy = vi.spyOn(api, 'simulatorVolumes').mockResolvedValue({
      items: [simGroup], total: 1, limit: 50, offset: 0, generated_at: 100,
    })
    vi.spyOn(api, 'targets').mockResolvedValue({ items: [], total: 0, limit: 200, offset: 0, generated_at: 100 })
    const segSpy = vi.spyOn(api, 'segments')

    const router = createRouter({
      history: createMemoryHistory(),
      routes: [{ path: '/:p(.*)', component: { template: '<div/>' } }],
    })
    await router.push('/segments')
    await router.isReady()
    const wrapper = mount(SegmentsView, { global: { plugins: [ElementPlus, router] } })
    await flushPromises()

    expect(simSpy).toHaveBeenCalledTimes(1)
    expect(segSpy).not.toHaveBeenCalled()
    expect(wrapper.text()).toContain('001.mp4')
    expect(wrapper.text()).toContain('含中断续接')
    expect(wrapper.text()).toContain('来源 3 段')
    expect(wrapper.text()).toContain('有质量标记')

    actionTick.value++
    await nextTick()
    await flushPromises()
    expect(simSpy).toHaveBeenCalledTimes(2)
  })

  it('房间数据页切后台暂停自动轮询，切回前台立即补刷一次', async () => {
    vi.useFakeTimers()
    let hidden = false
    Object.defineProperty(document, 'hidden', { configurable: true, get: () => hidden })

    vi.spyOn(roomsApi, 'list').mockResolvedValue({
      items: [{
        target_id: 't1', room_id: 'r1', nickname: '主播甲', target_raw: '1', session_key: 'room:r1',
        state: 'collecting', is_live: true, finalizing: false, started_at: 1000, ended_at: null,
        duration_sec: 120, message_count: 10, gift_count: 1, total_diamonds_est: 10, segment_count: 0,
        thousand_changes: 0, audience34_changes: 0, gap_count: 0, last_error: null,
      } as any],
      total: 1, limit: 100, offset: 0, generated_at: 100,
    })
    const summarySpy = vi.spyOn(roomsApi, 'summary').mockResolvedValue({
      room: {
        target_id: 't1', room_id: 'r1', nickname: '主播甲', web_rid: '1', state: 'collecting', is_live: true,
        directory_ready: true, started_at: 1000, ended_at: null, duration_sec: 120, data_updated_at: 1120,
        thousand_changes: 0, audience34_changes: 0, last_error: null, has_partial_line_skipped: false,
      },
      metrics: {
        chat_count: 5, emoji_chat_count: 0, total_chat_count: 5, standard_gift_groups: 1, light_gift_count: 0,
        standard_gift_diamonds: 10, light_gift_diamonds: 0, estimated_total_diamonds: 10, gift_sender_count: 1,
        member_events: 4, unique_member_users: 3, social_count: 0, fansclub_count: 0,
        thousand_count: 0, thousand_online_count: 0, audience34_count: 0,
        gap_count: 0, gap_total_sec: 0, total_messages: 10, effective_messages: 6,
      },
      type_counts: { chat: 5, emoji_chat: 0, gift: 1, light_gift: 0, member: 4, social: 0, fansclub: 0, thousand_milestone: 0 },
      bucket_sec: 60,
      buckets: [],
      highlights: [],
      top_gifters: [],
      segments: [],
      gaps: [],
      generated_at: 100,
    } as any)
    vi.spyOn(roomsApi, 'messages').mockResolvedValue({ items: [], total: 0, limit: 100, offset: 0, generated_at: 100 } as any)
    vi.spyOn(roomsApi, 'ranks').mockResolvedValue({ source: 'thousand', versions: [], selected_seq: null, items: [], generated_at: 100 } as any)

    const router = createRouter({
      history: createMemoryHistory(),
      routes: [{ path: '/rooms', component: RoomsView }, { path: '/rooms/:targetId/:roomId', component: RoomsView }],
    })
    await router.push('/rooms')
    await router.isReady()
    mount(RoomsView, { global: { plugins: [ElementPlus, router] } })
    await flushPromises()

    const initialCalls = summarySpy.mock.calls.length
    expect(initialCalls).toBeGreaterThanOrEqual(1)

    // 切后台后推进 20 秒，不再发起轮询
    hidden = true
    document.dispatchEvent(new Event('visibilitychange'))
    await vi.advanceTimersByTimeAsync(20000)
    await flushPromises()
    expect(summarySpy.mock.calls.length).toBe(initialCalls)

    // 切回前台立即补刷一次
    hidden = false
    document.dispatchEvent(new Event('visibilitychange'))
    await flushPromises()
    expect(summarySpy.mock.calls.length).toBeGreaterThan(initialCalls)
  })
})
