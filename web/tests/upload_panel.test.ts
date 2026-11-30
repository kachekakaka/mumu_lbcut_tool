import { expect, it, vi } from 'vitest'
import { flushPromises, mount } from '@vue/test-utils'
import UploadPanel from '../src/components/UploadPanel.vue'
import { PLATFORM_ORIGIN, request } from '../src/api/segmentUploads'

vi.mock('../src/poller', () => ({ connection: { system: { upload_retry_available: true } } }))

vi.mock('../src/api/segmentUploads', async original => ({
  ...await original<typeof import('../src/api/segmentUploads')>(),
  onLocalConsole: () => true,
  request: vi.fn(),
}))

it('切回时已就绪的 iframe 可立即操作并上报更新，核对失败则移除页面', async () => {
  const panel = { deployment: 'a2817465-d30d-4d7f-8b15-f2f8f9106eb1', path: '/embed/app/overview' }
  vi.mocked(request).mockResolvedValueOnce(panel)
  const view = mount(UploadPanel, { attachTo: document.body, props: { page: 'overview' },
    global: { stubs: { ElAlert: true, ElButton: true } } })
  try {
    await flushPromises()
    expect(view.find('[role=status]').exists()).toBe(true)
    const frame = view.get('iframe').element
    window.dispatchEvent(new MessageEvent('message', {
      source: frame.contentWindow, origin: PLATFORM_ORIGIN,
      data: { protocol: 'upload-platform-embed', version: 1, type: 'ready', payload: {} },
    }))
    await view.setProps({ active: false })
    let finish!: (panel: unknown) => void
    vi.mocked(request).mockImplementationOnce(() => new Promise(resolve => { finish = resolve }))
    await view.setProps({ active: true })
    expect(view.find('[role=status]').exists()).toBe(false)
    expect(view.get('iframe').isVisible()).toBe(true)
    expect(frame.closest('[inert]')).toBeNull()
    window.dispatchEvent(new MessageEvent('message', {
      source: frame.contentWindow, origin: PLATFORM_ORIGIN,
      data: { protocol: 'upload-platform-embed', version: 1, type: 'task-updated',
        payload: { id: '1758c83c-d4d0-4c32-987e-bd19a8c24b62', status: 'CANCELLED' } },
    }))
    expect(view.emitted('taskUpdated')).toEqual([['1758c83c-d4d0-4c32-987e-bd19a8c24b62']])
    finish(panel)
    await flushPromises()
    expect(view.get('iframe').element).toBe(frame)
    expect(frame.hasAttribute('inert')).toBe(false)
    await view.setProps({ active: false })
    vi.mocked(request).mockRejectedValueOnce(new Error('部署不符'))
    await view.setProps({ active: true })
    await flushPromises()
    expect(view.find('iframe').exists()).toBe(false)
    expect(view.get('el-alert-stub').attributes('title')).toBe('部署不符')
  } finally {
    view.unmount()
  }
})

it('未绑定时点击重试上传后台，成功后自动打开上传概览', async () => {
  const panel = { deployment: 'a2817465-d30d-4d7f-8b15-f2f8f9106eb1', path: '/embed/app/overview' }
  vi.mocked(request).mockReset().mockRejectedValueOnce(new Error('工作区尚未绑定'))
    .mockResolvedValueOnce({ message: '上传后台已就绪' }).mockResolvedValueOnce(panel)
  const view = mount(UploadPanel, { props: { page: 'overview' },
    global: { stubs: { ElAlert: true, ElButton: { template: '<button><slot /></button>' } } } })
  try {
    await flushPromises()
    await view.findAll('button').find(button => button.text() === '重试上传后台')!.trigger('click')
    await flushPromises()
    expect(vi.mocked(request).mock.calls.map(([path]) => path)).toEqual(['/panel?page=overview', '/retry', '/panel?page=overview'])
    expect(view.get('iframe').attributes('src')).toBe(PLATFORM_ORIGIN + panel.path + '?deployment=' + panel.deployment)
  } finally {
    view.unmount()
  }
})
