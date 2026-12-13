import { afterEach, expect, it, vi } from 'vitest'
import { enableAutoUnmount, flushPromises, mount } from '@vue/test-utils'
import ElementPlus from 'element-plus'
import SessionPostingDialog from '../src/components/SessionPostingDialog.vue'
import SessionChoicePanel from '../src/components/SessionChoicePanel.vue'

const request = vi.hoisted(() => vi.fn())
vi.mock('../src/api/segmentUploads', async original => ({
  ...await original<typeof import('../src/api/segmentUploads')>(), request,
}))
enableAutoUnmount(afterEach)
afterEach(() => request.mockReset())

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
