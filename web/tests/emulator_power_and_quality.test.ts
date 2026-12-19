import { afterEach, describe, expect, it, vi } from 'vitest'
import { enableAutoUnmount, flushPromises, mount } from '@vue/test-utils'
import ElementPlus from 'element-plus'
import { createMemoryHistory, createRouter } from 'vue-router'
import { api } from '../src/api'
import { CONSOLE_ORIGIN } from '../src/api/segmentUploads'
import type { IdleShutdownSettings, Instance, Target } from '../src/api/types'
import { hostPowerHint } from '../src/instances'
import { captureQualityLabel, errorCodeLabel, instanceReasonLabel } from '../src/labels'
import { connection } from '../src/poller'
import IdleShutdownSettingsDialog from '../src/components/IdleShutdownSettingsDialog.vue'
import InstancesView from '../src/views/InstancesView.vue'
import TargetsView from '../src/views/TargetsView.vue'

enableAutoUnmount(afterEach)
afterEach(() => {
  vi.restoreAllMocks()
  vi.unstubAllGlobals()
})

function makeInstance(extra: Partial<Instance> = {}): Instance {
  return {
    vmindex: 1,
    name: 'MuMu-1',
    status: 'offline',
    enabled: true,
    douyin_logged_in: false,
    login_expired_at: null,
    login_expired_reason: null,
    job_id: null,
    reason: { code: 'idle_shutdown', detail: null },
    updated_at: 100,
    target_id: null,
    nickname: null,
    ...extra,
  }
}

function makeTarget(extra: Partial<Target> = {}): Target {
  return {
    id: 't1',
    raw: 'https://live.douyin.com/100',
    nickname: '主播甲',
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
    simulator_quality_override: null,
    effective_simulator_quality: '720p',
    companion_enabled: false,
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

function makePolicy(extra: Partial<IdleShutdownSettings> = {}): IdleShutdownSettings {
  return {
    enabled: true,
    start_hour: 3,
    end_hour: 7,
    idle_minutes: 30,
    local_editable: true,
    isolated_test_disabled: false,
    ...extra,
  }
}

describe('第二批（T98 闲时自动关机 / T102 录制清晰度）前端交互', () => {
  it('正确映射 idle_shutdown 原因、未启用本机未开机提示与错误码文案', () => {
    expect(instanceReasonLabel({ code: 'idle_shutdown', detail: null })).toBe('闲时已自动关机')
    expect(hostPowerHint(makeInstance({ enabled: false, status: 'offline', reason: { code: 'idle_shutdown', detail: null } }))).toBe('本机未开机')
    expect(errorCodeLabel('instance_shutting_down')).toContain('闲时自动关机中')
    expect(captureQualityLabel('720p')).toBe('720P')
    expect(captureQualityLabel('1080p')).toBe('1080P')
  })

  it('实例页：局域网仅展示只读摘要且隐藏设置按钮；本机展示设置按钮且可保存策略', async () => {
    const sys = {
      scheduler_running: true,
      discovered_instance_count: 1,
      service_state: 'running',
      last_tick_at: 1,
      server_time: 100,
      service_version: '0.2.0',
      api_version: 1,
      statistics_timezone: 'Asia/Shanghai',
      frontend_available: true,
    }
    connection.ok = true
    connection.system = sys
    vi.spyOn(api, 'system').mockResolvedValue(sys)
    vi.spyOn(api, 'instances').mockResolvedValue({
      items: [makeInstance()],
      total: 1,
      limit: 50,
      offset: 0,
      generated_at: 100,
    })

    // 1. 局域网访问：展示策略摘要 + 闲时已自动关机文案，隐藏设置按钮
    vi.stubGlobal('location', { origin: 'http://192.168.1.10:8000', hostname: '192.168.1.10' })
    const policySpy = vi.spyOn(api, 'idleShutdown').mockResolvedValue(makePolicy({ local_editable: false }))
    const lanView = mount(InstancesView, { global: { plugins: [ElementPlus], stubs: { RouterLink: true } } })
    await flushPromises()
    expect(lanView.text()).toContain('闲时已自动关机')
    expect(lanView.text()).toContain('每天 03:00～07:00 连续空闲满 30 分钟自动关闭')
    expect(lanView.text()).toContain('仅录制机本机可修改')
    expect(lanView.text()).not.toContain('闲时关机设置')
    lanView.unmount()

    // 2. 本机访问：展示「闲时关机设置」按钮
    vi.stubGlobal('location', { origin: CONSOLE_ORIGIN, hostname: '127.0.0.1' })
    policySpy.mockResolvedValue(makePolicy({ local_editable: true }))
    const localView = mount(InstancesView, { global: { plugins: [ElementPlus], stubs: { RouterLink: true } } })
    await flushPromises()
    expect(localView.text()).toContain('闲时关机设置')
    expect(localView.text()).not.toContain('仅录制机本机可修改')
    localView.unmount()

    // 3. 隔离测试模式下摘要提示已自动禁用
    policySpy.mockResolvedValue(makePolicy({ isolated_test_disabled: true }))
    const isoView = mount(InstancesView, { global: { plugins: [ElementPlus], stubs: { RouterLink: true } } })
    await flushPromises()
    expect(isoView.text()).toContain('闲时关机：隔离测试模式已自动禁用')
    isoView.unmount()

    // 4. 弹窗在本机修改时段后保存新策略并派发 saved 事件
    const updated = makePolicy({ start_hour: 23, end_hour: 6, idle_minutes: 30 })
    const saveSpy = vi.spyOn(api, 'saveIdleShutdown').mockResolvedValue(updated)
    const dialog = mount(IdleShutdownSettingsDialog, {
      props: { modelValue: true, initial: makePolicy() },
      global: { plugins: [ElementPlus], stubs: { teleport: true } },
    })
    await flushPromises()
    await dialog.find('select[aria-label="开始时段"]').setValue('23')
    await dialog.find('select[aria-label="结束时段"]').setValue('6')
    await dialog.find('form').trigger('submit')
    await flushPromises()
    expect(saveSpy).toHaveBeenCalledWith({
      enabled: true,
      start_hour: 23,
      end_hour: 6,
      idle_minutes: 30,
    })
    expect(dialog.emitted('saved')?.[0]?.[0]).toEqual(updated)
  })

  it('主播页：局域网与本机均可切换全局默认清晰度与单主播覆盖（含恢复跟随全局）', async () => {
    vi.stubGlobal('location', { origin: 'http://192.168.1.10:8000', hostname: '192.168.1.10' })
    const sys = {
      scheduler_running: true,
      discovered_instance_count: 1,
      service_state: 'running',
      last_tick_at: 1,
      server_time: 100,
      service_version: '0.2.0',
      api_version: 1,
      statistics_timezone: 'Asia/Shanghai',
      frontend_available: true,
    }
    connection.ok = true
    connection.system = sys
    vi.spyOn(api, 'system').mockResolvedValue(sys)
    vi.spyOn(api, 'instances').mockResolvedValue({
      items: [], total: 0, limit: 200, offset: 0, generated_at: 100,
    })
    vi.spyOn(api, 'captureQuality').mockResolvedValue({
      default_quality: '720p',
      presets: {
        '720p': { max_size: 1280, bit_rate: '4M' },
        '1080p': { max_size: 1920, bit_rate: '8M' },
      },
    })
    const saveQualitySpy = vi.spyOn(api, 'saveCaptureQuality').mockResolvedValue({
      default_quality: '1080p',
      presets: {
        '720p': { max_size: 1280, bit_rate: '4M' },
        '1080p': { max_size: 1920, bit_rate: '8M' },
      },
    })
    const setTargetQualitySpy = vi.spyOn(api, 'setSimulatorQuality').mockResolvedValue({
      command_id: 'cmd-q1',
      status: 'succeeded',
    })
    vi.spyOn(api, 'command').mockResolvedValue({
      id: 'cmd-q1', request_id: 'req-q1', kind: 'update', subject: 't1', status: 'succeeded',
      result: {}, error_code: null, message: null, created_at: 1, started_at: 1, finished_at: 1,
    })
    vi.spyOn(api, 'targets').mockResolvedValue({
      items: [
        makeTarget({ id: 't1', simulator_quality_override: null, effective_simulator_quality: '720p' }),
        makeTarget({ id: 't2', nickname: '主播乙', simulator_quality_override: '1080p', effective_simulator_quality: '1080p' }),
      ],
      total: 2,
      limit: 50,
      offset: 0,
      generated_at: 100,
    })

    const router = createRouter({
      history: createMemoryHistory(),
      routes: [{ path: '/:p(.*)', component: { template: '<div/>' } }],
    })
    await router.push('/targets')
    await router.isReady()

    const view = mount(TargetsView, { global: { plugins: [ElementPlus, router] } })
    await flushPromises()

    // 1. 切换全局默认清晰度到 1080p
    const globalSelect = view.find('select[aria-label="全局默认清晰度"]')
    expect(globalSelect.exists()).toBe(true)
    await globalSelect.setValue('1080p')
    await flushPromises()
    expect(saveQualitySpy).toHaveBeenCalledWith('1080p')

    // 2. 单主播 t1 设置为 1080p，单主播 t2 恢复跟随全局 (null)
    const rowSelects = view.findAll('select[aria-label="模拟器清晰度"]')
    expect(rowSelects).toHaveLength(2)
    await rowSelects[0].setValue('1080p')
    await flushPromises()
    expect(setTargetQualitySpy).toHaveBeenCalledWith('t1', '1080p', expect.any(String))

    await rowSelects[1].setValue('')
    await flushPromises()
    expect(setTargetQualitySpy).toHaveBeenCalledWith('t2', null, expect.any(String))
  })
})
