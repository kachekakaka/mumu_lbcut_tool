import { afterEach, describe, expect, it, vi } from 'vitest'
import { enableAutoUnmount, flushPromises, mount } from '@vue/test-utils'
import ElementPlus from 'element-plus'
import { createMemoryHistory, createRouter } from 'vue-router'
import { api } from '../src/api'
import { connection } from '../src/poller'
import type { Instance, Target } from '../src/api/types'
import TargetsView from '../src/views/TargetsView.vue'

enableAutoUnmount(afterEach)
afterEach(() => {
  vi.restoreAllMocks()
})

function makeTarget(extra: Partial<Target> = {}): Target {
  return {
    id: 't1',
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

function makeInstance(vmindex: number, name: string, extra: Partial<Instance> = {}): Instance {
  return {
    vmindex,
    name,
    status: 'idle',
    enabled: true,
    douyin_logged_in: false,
    login_expired_at: null,
    login_expired_reason: null,
    job_id: null,
    reason: null,
    updated_at: 1,
    target_id: null,
    nickname: null,
    ...extra,
  }
}

async function mountTargets(targetList: Target[], instanceList: Instance[]) {
  connection.ok = true
  connection.system = {
    scheduler_running: true,
    discovered_instance_count: instanceList.length,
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
    items: targetList,
    total: targetList.length,
    limit: 50,
    offset: 0,
    generated_at: 10,
  })
  vi.spyOn(api, 'overview').mockResolvedValue({
    instance_counts: {},
    job_counts: {},
    recording_count: 0,
    pending_count: 0,
    today_finished_segments: 0,
    statistics_timezone: 'Asia/Shanghai',
    generated_at: 10,
    companion_credential_state: 'valid',
    alerts: { items: [], total: 0, limit: 1, offset: 0, generated_at: 10 },
  })
  vi.spyOn(api, 'instances').mockResolvedValue({
    items: instanceList,
    total: instanceList.length,
    limit: 200,
    offset: 0,
    generated_at: 10,
  })
  const router = createRouter({
    history: createMemoryHistory(),
    routes: [{ path: '/:p(.*)', component: { template: '<div/>' } }],
  })
  await router.push('/targets')
  await router.isReady()
  const view = mount(TargetsView, {
    global: { plugins: [ElementPlus, router] },
  })
  await flushPromises()
  return view
}

describe('T78 主播页总开关、优先级、绑定实例与弹窗交互', () => {
  it('展示优先级与实例选项（含未启用与未发现回显），局域网亦可编辑原始流', async () => {
    const view = await mountTargets(
      [
        makeTarget({
          id: 't-miss',
          priority: 0,
          bound_vmindex: 9,
          bound_instance_status: 'not_discovered',
          origin_stream_enabled: true,
          origin_stream_min_tier: 4,
          origin_stream_max_tier: 5,
        }),
      ],
      [
        makeInstance(1, '主录机'),
        makeInstance(2, '维护机', { enabled: false }),
      ],
    )
    // T160：紧凑摘要带「优先级:」前缀，弹窗表单标题为「优先级」，选项为高/中/低
    expect(view.text()).toContain('优先级:高 · ')
    // T117：点击「模拟器」列中的「设置」打开小窗检查实例选项
    const settingsBtn = view.findAll('button').find((b) => b.text().trim() === '设置')!
    expect(settingsBtn).toBeDefined()
    await settingsBtn.trigger('click')
    await flushPromises()
    const priSelect = view.get('select[aria-label="优先级"]')
    expect(priSelect.findAll('option').map((o) => o.text())).toEqual(['高', '中', '低'])
    expect(view.findAll('.el-form-item__label').map((l) => l.text().trim())).toContain('优先级')
    expect(view.text()).not.toContain('调度优先级')
    const boundSelect = view.get('select[aria-label="绑定模拟器"]')
    const labels = boundSelect.findAll('option').map((o) => o.text())
    expect(labels).toEqual(['自动分配', '主录机 (#1)', '维护机 (#2)（未启用）', '#9（未发现）'])
    expect(view.text()).toContain('绑定实例 #9 未发现')
    // 即使在 jsdom 非 127.0.0.1:8000 地址下，原始流下拉框也保持可编辑
    expect(view.find('select[aria-label="最低期望"]').exists()).toBe(true)
  })

  it('录中切换固定绑定至不同实例时弹窗三选一并正确传递 interrupt_current', async () => {
    const setBound = vi.spyOn(api, 'setBoundVmindex').mockResolvedValue({ command_id: 'c1', status: 'succeeded' })
    vi.spyOn(api, 'command').mockResolvedValue({
      id: 'c1',
      request_id: 'r1',
      kind: 'update',
      subject: 't-live',
      status: 'succeeded',
      result: {},
      error_code: null,
      message: null,
      created_at: 1,
      started_at: 1,
      finished_at: 1,
    })

    const view = await mountTargets(
      [
        makeTarget({
          id: 't-live',
          active_job_id: 'j1',
          active_job_status: 'running',
          active_job_vmindex: 1,
          bound_vmindex: null,
        }),
      ],
      [makeInstance(1, '一号机'), makeInstance(2, '二号机')],
    )

    // T117：先点行内「设置」打开模拟器设置弹窗
    const settingsBtn = view.findAll('button').find((b) => b.text().trim() === '设置')!
    await settingsBtn.trigger('click')
    await flushPromises()

    const clickDialogButton = async (label: string) => {
      const btn = view.findAll('.el-dialog button').find((b) => b.text().trim() === label)
      expect(btn, `缺少弹窗按钮：${label}`).toBeTruthy()
      await btn!.trigger('click')
      await flushPromises()
    }

    // 1) 选择“立即平滑切换”
    await view.get('select[aria-label="绑定模拟器"]').setValue('2')
    await flushPromises()
    await clickDialogButton('立即平滑切换')
    expect(setBound).toHaveBeenLastCalledWith('t-live', 2, true, expect.any(String))

    // 2) 选择“下轮生效”
    await view.get('select[aria-label="绑定模拟器"]').setValue('2')
    await flushPromises()
    await clickDialogButton('下轮生效')
    expect(setBound).toHaveBeenLastCalledWith('t-live', 2, false, expect.any(String))

    // 3) 点击显式“取消”按钮放弃修改，不发新请求
    const countBeforeClose = setBound.mock.calls.length
    await view.get('select[aria-label="绑定模拟器"]').setValue('2')
    await flushPromises()
    await clickDialogButton('取消')
    expect(setBound).toHaveBeenCalledTimes(countBeforeClose)
  })

  it('三通道全关时点击立即开录提前拦截不提交命令', async () => {
    const rec = vi.spyOn(api, 'record')
    const view = await mountTargets(
      [makeTarget({ id: 't-empty', simulator_enabled: false, origin_stream_enabled: false, companion_enabled: false })],
      [makeInstance(1, '一号机')],
    )
    const btn = view.findAll('button').find((b) => b.text().trim() === '立即开录')!
    await btn.trigger('click')
    await flushPromises()
    expect(rec).not.toHaveBeenCalled()
  })
})
