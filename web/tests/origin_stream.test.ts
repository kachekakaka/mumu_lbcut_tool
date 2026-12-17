import { afterEach, expect, it, vi } from 'vitest'
import { enableAutoUnmount, flushPromises, mount } from '@vue/test-utils'
import ElementPlus from 'element-plus'
import { api } from '../src/api'
import type { Target } from '../src/api/types'
import OriginStreamSettings from '../src/components/OriginStreamSettings.vue'

enableAutoUnmount(afterEach)
afterEach(() => vi.restoreAllMocks())
const target = { id: 'abc', origin_stream_enabled: true, origin_stream_min_tier: 2, origin_stream_max_tier: 3,
  origin_stream: { state: 'recording', actual_label: '超清', actual_resolution: '1280×720',
    reconnect_count: 2, estimated_gap_sec: 6.2, volume_count: 1 } } as Target

it('局域网仅显示原始流区间、实际清晰度与重连统计', () => {
  const view = mount(OriginStreamSettings, { props: { target, writable: false } })
  expect(view.find('input, select').exists()).toBe(false)
  expect(view.text()).toContain('540P ～ 720P')
  expect(view.text()).toContain('录制中 超清 1280×720 · 1 卷')
  expect(view.text()).toContain('重连 2 次，估计中断 6 秒')
})

it('本机可独立开关原始流，修改区间时两端保持有序', async () => {
  const update = vi.spyOn(api, 'setOrigin').mockImplementation(async (_, body) => body)
  const view = mount(OriginStreamSettings, { props: { target, writable: true }, global: { plugins: [ElementPlus] } })
  expect(view.findAll('option')).toHaveLength(10)
  await view.get('select[aria-label="最低期望"]').setValue('5')
  await flushPromises()
  expect(update).toHaveBeenCalledWith('abc', { enabled: true, min_tier: 5, max_tier: 5 })
  await view.get('select[aria-label="最高期望"]').setValue('1')
  await flushPromises()
  expect(update).toHaveBeenCalledWith('abc', { enabled: true, min_tier: 1, max_tier: 1 })
  await view.get('.el-switch').trigger('click')
  await flushPromises()
  expect(update).toHaveBeenLastCalledWith('abc', { enabled: false, min_tier: 2, max_tier: 3 })
  expect(view.emitted('saved')).toHaveLength(3)
})
