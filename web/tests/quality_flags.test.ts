import { afterEach, describe, expect, it } from 'vitest'
import { enableAutoUnmount, mount } from '@vue/test-utils'
import ElementPlus, { ElTooltip } from 'element-plus'
import QualityFlags from '../src/components/QualityFlags.vue'
import type { QualityFlag } from '../src/api/types'
import { fmtTime } from '../src/format'

enableAutoUnmount(afterEach)

describe('QualityFlags 质量标记聚合与展示', () => {
  function render(flags: QualityFlag[]) {
    return mount(QualityFlags, {
      props: { flags },
      global: { plugins: [ElementPlus] },
    })
  }

  it('无标记时显示占位符', () => {
    expect(render([]).text()).toBe('—')
  })

  it('身份回看位置按实测、估算、跨片与触发时刻区分定位信息', () => {
    const base = { flag: 'identity_unconfirmed', suspected_start_time: null }
    expect(render([{ ...base, position_kind: 'start', offset_sec: 788.7 }]).text()).toContain('13:08')
    const mixed = render([
      { ...base, position_kind: 'media', offset_sec: 2.9 },
      { ...base, position_kind: 'unknown', offset_sec: null },
    ]).text()
    expect(mixed).toContain('00:02')
    expect(mixed).toContain('未知')
    const continued = render([{ ...base, position_kind: 'continued', offset_sec: 0 }]).text()
    expect(continued).toContain('00:00')
    expect(continued).toContain('上一片延续')
    const trigger = render([{ ...base, position_kind: 'trigger', offset_sec: 12 }]).text()
    expect(trigger).toContain('00:12')
    expect(trigger).toContain('未知')
  })

  it('同名标记聚合计数并在 tooltip 中给出时间范围，刷新时完全替换而非累积', async () => {
    const wrapper = render([
      { flag: 'low_frame_rate', suspected_start_time: 1794807990 },
      { flag: 'overlay_live_panel_window', suspected_start_time: 1794808000 },
      { flag: 'low_frame_rate', suspected_start_time: 1794808281 },
    ])
    const tags = wrapper.findAll('.el-tag')
    expect(tags).toHaveLength(2)
    expect(tags[0]!.text()).toContain('2 条')
    expect(tags[1]!.text()).not.toContain('条')
    const tip = wrapper.findAllComponents(ElTooltip)[0]!.props('content') as string
    expect(tip).toContain(fmtTime(1794807990))
    expect(tip).toContain(fmtTime(1794808281))

    await wrapper.setProps({ flags: [{ flag: 'low_frame_rate', suspected_start_time: 0 }] })
    expect(wrapper.findAll('.el-tag')).toHaveLength(1)
    expect(wrapper.findComponent(ElTooltip).props('content')).toContain('未知')
  })

  it('非有限时间按未知处理，且 null 与字面量 __null__ 不碰撞', () => {
    const wrapper = render([
      { flag: null, suspected_start_time: null },
      { flag: '__null__', suspected_start_time: Number.NaN },
      { flag: '__null__', suspected_start_time: Infinity },
    ])
    const tags = wrapper.findAll('.el-tag').map((t) => t.text())
    expect(tags).toHaveLength(2)
    expect(tags[0]).not.toContain('__null__')
    expect(tags[1]).toContain('__null__')
    expect(tags[1]).toContain('2 条')
    const tips = wrapper.findAllComponents(ElTooltip).map((t) => String(t.props('content')))
    expect(tips.every((t) => t.includes('未知'))).toBe(true)
  })

  it.each([
    ['start', 1423.03, '23:43'],
    ['start', 0, '00:00'],
    ['trigger', 14, '00:14'],
    ['continued', null, '上一片延续'],
  ] as const)('片内位置保留关键偏移语义 %s %s', (position_kind, offset_sec, expected) => {
    const flags = [{ flag: 'static_picture', suspected_start_time: 0, position_kind, offset_sec }]
    expect(render(flags).text()).toContain(expected)
  })
})
