import { afterEach, expect, it, vi } from 'vitest'
import { enableAutoUnmount, flushPromises, mount } from '@vue/test-utils'
import ElementPlus, { ElMessageBox } from 'element-plus'
import SessionPostingDialog from '../src/components/SessionPostingDialog.vue'
import SessionChoicePanel from '../src/components/SessionChoicePanel.vue'
import BaiduSettings from '../src/components/BaiduSettings.vue'

const request = vi.hoisted(() => vi.fn())
vi.mock('../src/api/segmentUploads', async original => ({
  ...await original<typeof import('../src/api/segmentUploads')>(), request,
}))
enableAutoUnmount(afterEach)
afterEach(() => request.mockReset())

it('百度只预填就绪账号的目录，默认含伴随，须显式确认且修改后重新确认', async () => {
  const account = { id: 'a', remote_user_id: '42', display_name: '甲', default_directory: '/直播' }
  request.mockResolvedValueOnce({ enabled: false, revision: 0, accounts: [account], deployment: 'd' })
  const panel = mount(BaiduSettings, { props: { path: '/session-uploads/t' }, global: { plugins: [ElementPlus] } })
  await flushPromises()
  await panel.get('.el-switch__input').setValue(true)
  const select = panel.getComponent({ name: 'ElSelect' })
  select.vm.$emit('update:modelValue', 'a')
  await flushPromises()
  select.vm.$emit('change', 'a')
  await flushPromises()
  expect(panel.text()).toContain('原样上传互动消息')
  expect(panel.text()).toContain('按原编号备份')
  expect(panel.text()).toContain('整套伴随不上传')
  expect(panel.get('input[placeholder="/直播回放"]').element).toHaveProperty('value', '/直播')
  const checkboxes = panel.findAll('.el-checkbox__original')
  expect(checkboxes[0]!.element).toHaveProperty('checked', true)
  await panel.get('form').trigger('submit')
  expect(request).toHaveBeenCalledTimes(1)
  expect(checkboxes[1]!.element).toHaveProperty('checked', true)
  await checkboxes[2]!.setValue(true)
  await checkboxes[0]!.setValue(false)
  await flushPromises()
  expect(checkboxes[2]!.element).toHaveProperty('checked', false)
  await checkboxes[2]!.setValue(true)
  await checkboxes[1]!.setValue(false)
  await flushPromises()
  expect(checkboxes[2]!.element).toHaveProperty('checked', false)
  expect(panel.text()).toContain('纯原始流场次没有可上传的录像')
  await checkboxes[2]!.setValue(true)
  request.mockResolvedValueOnce({ enabled: true, revision: 1 })
  await panel.get('form').trigger('submit')
  expect(request).toHaveBeenLastCalledWith('/session-uploads/t/baidu-settings', {
    enabled: true, confirmed: true, revision: 0, account_id: 'a', remote_user_id: '42',
    include_companion: false, include_origin_stream: false, parent: '/直播', deployment: 'd',
  }, 55000)
})

it('切换主播不采纳过期网盘设置，部署离线也能关闭', async () => {
  let first!: (value: unknown) => void
  request.mockImplementationOnce(() => new Promise(resolve => { first = resolve }))
    .mockResolvedValueOnce({ enabled: true, revision: 4, accounts: [], problem: '乙离线' })
  const panel = mount(BaiduSettings, { props: { path: '/甲' }, global: { plugins: [ElementPlus] } })
  await panel.setProps({ path: '/乙' })
  first({ enabled: false, revision: 1, accounts: [] })
  await flushPromises()
  expect(panel.text()).toContain('乙离线')
  await panel.get('.el-switch__input').setValue(false)
  request.mockResolvedValueOnce({ enabled: false, revision: 5 })
  await panel.get('form').trigger('submit')
  expect(request).toHaveBeenLastCalledWith('/乙/baidu-settings', { enabled: false, revision: 4 }, 55000)
})

it('最近场次并列显示百度异常与 B 站任务，取消保留快照，确认携带原交付版本', async () => {
  const cloud = { id: 'd', version: 7, phase: 'review', counts: { FAILED: 1 }, batch_id: 'batch',
    notice: '仅查原单', backup_warning: '原始流缺 001',
    can_close: true, issues: [{ id: 'item-1', status: 'FAILED' }], logical: 256, copied: null }
  request.mockImplementation(async (path: string) => {
    if (path.endsWith('settings')) return { enabled: false, saved: null, accounts: [], revision: 0 }
    return { items: [{ session_key: 's', started_at: 1, status: 'delivered', task_id: 'btask', baidu: cloud }] }
  })
  const ask = vi.spyOn(ElMessageBox, 'confirm').mockRejectedValueOnce('cancel')
    .mockResolvedValueOnce('confirm' as Awaited<ReturnType<typeof ElMessageBox.confirm>>)
  try {
    const view = mount(SessionPostingDialog, {
      props: { modelValue: true, targetId: 't1', nickname: '主播' },
      global: { plugins: [ElementPlus], stubs: { teleport: true, RouterLink: true } },
    })
    await flushPromises()
    expect(view.text()).toContain('实际复制 0 字节')
    expect(view.text()).toContain('FAILED · item-1')
    expect(view.text()).toContain('仅查原单')
    expect(view.text()).toContain('原始流缺 001')
    expect(view.text()).not.toContain('可用文件已备份')
    expect(view.findAll('router-link-stub').map(link => link.attributes('to'))).toEqual([
      '/uploads/tasks/btask', '/uploads/batches/batch',
    ])
    const button = view.findAll('button').find(el => el.text() === '核实结案并释放快照')!
    await button.trigger('click')
    await flushPromises()
    expect(request.mock.calls.some(([path]) => path.endsWith('/close'))).toBe(false)
    await button.trigger('click')
    await flushPromises()
    expect(request).toHaveBeenCalledWith('/session-uploads/t1/baidu-deliveries/d/close',
      { confirmed: true, version: 7 }, 90000)
  } finally {
    ask.mockRestore()
  }
})

it('只有平台成功才将缺件单显示为可用文件已备份', async () => {
  request.mockImplementation(async (path: string) => path.endsWith('settings')
    ? { enabled: false, saved: null, accounts: [], revision: 0 }
    : { items: [{ session_key: 's', started_at: 1, status: 'only_record',
      baidu: { id: 'd', phase: 'succeeded', backup_warning: '第 2 轮无可用录像', counts: {}, issues: [] } }] })
  const view = mount(SessionPostingDialog, {
    props: { modelValue: true, targetId: 't1', nickname: '主播' },
    global: { plugins: [ElementPlus], stubs: { teleport: true, RouterLink: true } },
  })
  await flushPromises()
  expect(view.text()).toContain('可用文件已备份，有缺口')
  expect(view.text()).toContain('第 2 轮无可用录像')
  view.unmount()
})

const choiceView = {
  session_key: 's:1', version: 2, snapshot: '本场证据', name: '测试', name_source: '开录核实',
  items: [1, 2, 3].map(number => ({
    number, path: number + '.mp4', selectable: number !== 2, interrupted: number === 3,
    reason: number === 2 ? '确认录错房' : null, quality_flags: [], notes: number === 1 ? ['缺音轨'] : [],
  })),
}

function choicePanel() {
  return mount(SessionChoicePanel, {
    props: { path: '/session-uploads/t1', sessionKey: 's:1', accounts: [], deployment: null },
    global: { plugins: [ElementPlus], stubs: { ElSelect: true } },
  })
}

it('只全选可用录像，回看和返回修改不交单，确认仅保留无需账号', async () => {
  request.mockResolvedValueOnce(choiceView).mockResolvedValueOnce({ arrangement_id: null })
  const panel = choicePanel()
  await flushPromises()
  const click = async (label: string) => {
    const button = panel.findAll('button').find(el => el.text() === label)
    expect(button).toBeDefined()
    await button!.trigger('click')
  }
  expect(request).toHaveBeenCalledWith('/session-uploads/t1/clips?session_key=s%3A1')
  await click('全选合格片')
  expect(panel.text()).toContain('已选 2 / 3 片')
  expect(panel.text()).toContain('缺音轨')
  expect(panel.text()).toContain('录像 003 · 中断')
  expect(panel.get('input[type=checkbox]:disabled').element).toBeDefined()
  await click('回看')
  expect(panel.get('video').attributes('src')).toBe('/api/uploads/session-uploads/t1/media/1?session_key=s%3A1')
  await click('仅保留录像')
  expect(panel.text()).toContain('002 未选 · 确认录错房')
  await click('返回修改')
  expect(request).toHaveBeenCalledTimes(1)
  await click('仅保留录像')
  await click('确认仅保留')
  await flushPromises()
  expect(request).toHaveBeenCalledTimes(2)
  expect(request).toHaveBeenLastCalledWith('/session-uploads/t1/choice', {
    action: 'keep', selected: [], session_key: 's:1', request_id: expect.any(String), version: 2, snapshot: '本场证据',
  })
  expect(panel.emitted('close')).toHaveLength(1)
})

it('已冻结场次保留回看，不显示改选和再次确认', async () => {
  request.mockResolvedValueOnce({ ...choiceView, locked: '已冻结',
    items: choiceView.items.map(clip => ({ ...clip, selectable: false })) })
  const panel = choicePanel()
  await flushPromises()
  expect(panel.text()).toContain('已冻结')
  expect(panel.text()).toContain('回看')
  expect(panel.find('input[type=checkbox]').exists()).toBe(false)
  expect(panel.text()).not.toContain('仅保留录像')
  expect(panel.text()).not.toContain('核对合投摘要')
  expect(request).toHaveBeenCalledTimes(1)
})

it('原部署离线时仍可关闭自动投稿，并显示既有任务入口', async () => {
  const route = '/session-uploads/主播'
  request.mockImplementation(async (path: string, body?: { enabled: boolean }) => {
    if (body) return { enabled: body.enabled }
    if (path.endsWith('/settings')) return {
      enabled: true, saved: { deployment: 'original', category_id: 171,
        account: { id: 'a', display_name: '测试账号', remote_user_id: '42' } },
      deployment: null, accounts: [], problem: '原上传平台当前离线',
    }
    return { items: [{ session_key: 'room:1', started_at: 1, title: '开录标题', status: 'delivered',
      observed: 'UNCERTAIN', task_id: 'original-task', problem: null }] }
  })
  const wrapper = mount(SessionPostingDialog, {
    attachTo: document.body,
    props: { modelValue: true, targetId: '主播', nickname: '测试主播' },
    global: { plugins: [ElementPlus], stubs: { teleport: true, RouterLink: true } },
  })
  await flushPromises()
  expect(wrapper.text()).toContain('开录标题')
  expect(wrapper.text()).toContain('平台已受理 · 平台待核验')
  expect(wrapper.get('router-link-stub').attributes('to')).toBe('/uploads/tasks/original-task')
  expect(wrapper.text()).toContain('原上传平台当前离线')
  expect(wrapper.get('button[type="submit"]').attributes('disabled')).toBeDefined()
  await wrapper.get('.el-switch__input').setValue(false)
  expect(wrapper.get('button[type="submit"]').attributes('disabled')).toBeUndefined()
  await wrapper.get('form').trigger('submit')
  expect(request).toHaveBeenCalledWith(route + '/settings', { enabled: false })
})

it('保存时带回刚看过的本场和冻结状态', async () => {
  const preview = { session_key: 'room:1200', frozen: false, clip_count: 3 }
  const account = { id: 'b', display_name: '乙', remote_user_id: '42' }
  request.mockImplementation(async (path: string) => path.endsWith('/settings') ? {
    enabled: true, saved: { deployment: 'dep', category_id: 171, account },
    deployment: 'dep', accounts: [account], preview,
  } : { items: [] })
  const wrapper = mount(SessionPostingDialog, {
    props: { modelValue: true, targetId: 't1', nickname: '主播甲' },
    global: { plugins: [ElementPlus], stubs: { teleport: true, RouterLink: true, ElSelect: true } },
  })
  await flushPromises()
  expect(wrapper.text()).toContain('本场将使用账号 乙 投稿')
  expect(wrapper.text()).toContain('3 片')
  await wrapper.get('form').trigger('submit')
  expect(request).toHaveBeenCalledWith('/session-uploads/t1/settings', expect.objectContaining({ preview }))
})

it('自然下播合场静默等待期显示剩余分钟倒计时', async () => {
  const futureUntil = Math.floor(Date.now() / 1000) + 210
  request.mockImplementation(async (path: string) => {
    if (path.endsWith('/settings')) return {
      enabled: true,
      saved: { deployment: 'dep-1', category_id: 171,
        account: { id: 'a', display_name: '测试账号', remote_user_id: '42' } },
      deployment: null,
      accounts: [],
    }
    return {
      items: [{
        session_key: 'room:1200', started_at: 1, title: '测试直播',
        status: 'waiting_merge', merge_grace_until: futureUntil,
        problem: null, task_id: null,
      }],
    }
  })
  const wrapper = mount(SessionPostingDialog, {
    attachTo: document.body,
    props: { modelValue: true, targetId: 't1', nickname: '主播甲' },
    global: { plugins: [ElementPlus], stubs: { teleport: true, RouterLink: true } },
  })
  await flushPromises()
  expect(wrapper.text()).toContain('等待合场（剩余 4 分）')
})
