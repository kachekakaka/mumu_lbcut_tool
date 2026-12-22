import { afterEach, describe, expect, it, vi } from 'vitest'
import { enableAutoUnmount, flushPromises, mount } from '@vue/test-utils'
import ElementPlus from 'element-plus'
import CompanionSettingsDialog from '../src/components/CompanionSettingsDialog.vue'
import JobDetail from '../src/components/JobDetail.vue'
import { alertTypeLabel, companionStateLabel } from '../src/labels'
import { connection } from '../src/poller'

const mockLocal = vi.hoisted(() => ({ value: true }))
const mockCompanionApi = vi.hoisted(() => ({
  getSettings: vi.fn(),
  saveSettings: vi.fn(),
  saveCredential: vi.fn(),
  verifyCredential: vi.fn(),
  deleteCredential: vi.fn(),
}))
const mockApi = vi.hoisted(() => ({
  job: vi.fn(),
  segments: vi.fn(),
  diagnostics: vi.fn(),
  openCompanionFolder: vi.fn(),
}))

vi.mock('../src/api/segmentUploads', async (original) => ({
  ...(await original<typeof import('../src/api/segmentUploads')>()),
  onLocalConsole: () => mockLocal.value,
}))

vi.mock('../src/api/companion', async (original) => ({
  ...(await original<typeof import('../src/api/companion')>()),
  companionApi: mockCompanionApi,
}))

vi.mock('../src/api', () => ({ api: mockApi }))
vi.mock('../src/api/rooms', () => ({ roomsApi: { openFolder: mockApi.openCompanionFolder } }))

enableAutoUnmount(afterEach)
afterEach(() => {
  mockLocal.value = true
  Object.values(mockCompanionApi).forEach((fn) => fn.mockReset())
  Object.values(mockApi).forEach((fn) => fn.mockReset())
  connection.ok = true
})

describe('伴随采集本机设置与状态展示', () => {
  it('非本机访问时隐藏敏感凭据表单并提示仅本机可配置', async () => {
    mockLocal.value = false
    const wrapper = mount(CompanionSettingsDialog, {
      attachTo: document.body,
      props: { modelValue: true },
      global: { plugins: [ElementPlus], stubs: { teleport: true } },
    })
    await flushPromises()
    expect(wrapper.text()).toContain('仅录制机本机可配置')
    expect(wrapper.find('textarea').exists()).toBe(false)
    expect(mockCompanionApi.getSettings).not.toHaveBeenCalled()
  })

  it('本机访问可展示脱敏凭据状态、提交 Cookie 后清空输入框且不渲染明文', async () => {
    mockCompanionApi.getSettings.mockResolvedValue({
      thousand_interval_sec: 60,
      audience34_interval_sec: 120,
      http_min_interval_sec: 1.5,
      merge_grace_sec: 300,
      credential: {
        mode: 'inline',
        state: 'valid',
        collector_uid: '777001',
        nickname: '采集测试号',
        source_path: null,
        verified_at: 1763640540,
        last_error: null,
      },
    })
    mockCompanionApi.saveCredential.mockResolvedValue({
      credential: {
        mode: 'inline',
        state: 'valid',
        collector_uid: '777002',
        nickname: '新核验号',
        source_path: null,
        verified_at: 1763640600,
        last_error: null,
      },
    })
    const wrapper = mount(CompanionSettingsDialog, {
      attachTo: document.body,
      props: { modelValue: true },
      global: { plugins: [ElementPlus], stubs: { teleport: true } },
    })
    await flushPromises()
    const tabs = wrapper.findAll('[role="tab"]')
    // T116：切到「周期与合场」验证合场提示，再切到「网页凭据」提交 Cookie
    await tabs[2]!.trigger('click')
    await flushPromises()
    expect(wrapper.text()).toContain('约 5 分钟')

    await tabs[1]!.trigger('click')
    await flushPromises()
    expect(wrapper.text()).toContain('采集测试号（UID 777001）')

    const textarea = wrapper.get('textarea')
    await textarea.setValue('sessionid=TOP_SECRET_COOKIE_XYZ')
    await wrapper.get('form').trigger('submit')
    await flushPromises()

    expect(mockCompanionApi.saveCredential).toHaveBeenCalledWith({
      mode: 'inline',
      cookie: 'sessionid=TOP_SECRET_COOKIE_XYZ',
    })
    expect((textarea.element as HTMLTextAreaElement).value).toBe('')
    expect(wrapper.text()).not.toContain('TOP_SECRET_COOKIE_XYZ')
    expect(wrapper.text()).toContain('新核验号（UID 777002）')
  })

  it.each([true, false])('任务详情展示本场伴随采集摘要，按本机限制打开目录 %s', async (local) => {
    mockLocal.value = local
    connection.ok = true
    mockApi.job.mockResolvedValue({
      id: 'job-1',
      target_id: 't-1',
      nickname: '测试主播',
      target_raw: 'live-a',
      vmindex: 0,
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
      room_identity_checked_at: 1120,
      room_identity_confirmed_at: 1120,
      room_identity_age_sec: 2,
      room_identity_stale: false,
      room_identity_reason: null,
      heartbeat_at: 1120,
      finished_segment_count: 1,
      aborted_segment_count: 0,
      reconcile_requested: false,
      recent_events: [],
      companion: {
        enabled: true,
        state: 'collecting',
        room_id: '1200',
        message_count: 42,
        thousand_updated_at: 1100,
        thousand_changes: 3,
        audience34_updated_at: 1110,
        audience34_changes: 2,
        gap_count: 1,
        directory: 'D:\\recordings\\测试主播\\2026-11-20_2009_1200\\伴随数据',
        last_error: null,
      },
    })
    mockApi.segments.mockResolvedValue({ items: [], total: 0, limit: 20, offset: 0, generated_at: 1120 })
    mockApi.diagnostics.mockRejectedValue(new Error('skip'))
    mockApi.openCompanionFolder.mockResolvedValue({
      status: 'succeeded',
      file_path: 'D:\\recordings\\测试主播\\2026-11-20_2009_1200\\伴随数据',
      folder_path: 'D:\\recordings\\测试主播\\2026-11-20_2009_1200\\伴随数据',
      revealed: false,
    })

    const wrapper = mount(JobDetail, {
      attachTo: document.body,
      props: { jobId: 'job-1' },
      global: {
        plugins: [ElementPlus],
        stubs: { RouterLink: { props: ['to'], template: '<a class="router-link-stub" :data-to="to"><slot /></a>' } },
      },
    })
    await flushPromises()
    expect(wrapper.text()).toContain('本场伴随采集')
    expect(wrapper.text()).toContain('查看房间数据')
    expect(wrapper.get('.router-link-stub').attributes('data-to')).toBe('/rooms/t-1/1200')
    expect(wrapper.text()).toContain('采集中')
    expect(wrapper.text()).toContain('42 条')
    expect(wrapper.text()).toContain('变更 3 次')
    expect(wrapper.text()).toContain('变更 2 次')
    expect(wrapper.text()).toContain('1 次')

    const openBtn = wrapper.findAll('button').find((b) => b.text().includes('打开目录'))
    if (!local) {
      expect(openBtn).toBeUndefined()
      return
    }
    expect(openBtn).toBeDefined()
    await openBtn!.trigger('click')
    await flushPromises()
    expect(mockApi.openCompanionFolder).toHaveBeenCalledWith('t-1', '1200')
  })

  it('告警与伴随状态标签映射完整', () => {
    expect(alertTypeLabel('companion_credential_invalid')).toBe('伴随凭据失效')
    expect(alertTypeLabel('companion_rate_limited')).toBe('伴随采集限流')
    expect(alertTypeLabel('companion_disconnected')).toBe('伴随弹幕断连')
    expect(companionStateLabel('collecting')).toBe('采集中')
    expect(companionStateLabel('credential_invalid')).toBe('凭据失效')
    expect(companionStateLabel('closing')).toBe('收尾补拉中')
  })
})
