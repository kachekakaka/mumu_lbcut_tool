import { afterEach, expect, it, vi } from 'vitest'
import { enableAutoUnmount, flushPromises, mount } from '@vue/test-utils'
import ElementPlus from 'element-plus'
import SessionPostingDialog from '../src/components/SessionPostingDialog.vue'

const request = vi.hoisted(() => vi.fn())
vi.mock('../src/api/segmentUploads', async original => ({
  ...await original<typeof import('../src/api/segmentUploads')>(), request,
}))
enableAutoUnmount(afterEach)
afterEach(() => request.mockReset())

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
