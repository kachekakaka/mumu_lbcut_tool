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

  it('无标记时显示横杠', () => {
    const wrapper = render([])
    expect(wrapper.text()).toBe('—')
  })

  it('身份回看位置区分实测、估算、跨片、发现时刻与未知区间', () => {
    const base = { flag: 'identity_unconfirmed', suspected_start_time: null }
    expect(render([{ ...base, position_kind: 'start', offset_sec: 788.7 }]).text()).toContain('约从本片 13:08 起回看')
    expect(render([{ ...base, position_kind: 'media', offset_sec: 2.9 },
      { ...base, position_kind: 'unknown', offset_sec: null }]).text()).toContain('从本片 00:02 起回看，另有起点未知的区间')
    expect(render([{ ...base, position_kind: 'continued', offset_sec: 0 }]).text()).toContain('从本片 00:00 起回看（上一片延续）')
    expect(render([{ ...base, position_kind: 'trigger', offset_sec: 12 }]).text()).toContain('本片约 00:12 检测到，起点未知')
  })

  it('单个标记显示中文名称，无倍数后缀', () => {
    const wrapper = render([
      { flag: 'low_frame_rate', suspected_start_time: 1794807934 },
    ])
    const tag = wrapper.find('.el-tag')
    expect(tag.exists()).toBe(true)
    expect(tag.text()).toBe('低帧率 · 片内位置未知')
  })

  it('同一切片多个同名标记显示记录条数及疑似时间范围', () => {
    const wrapper = render([
      { flag: 'low_frame_rate', suspected_start_time: 1794807990 },
      { flag: 'low_frame_rate', suspected_start_time: 1794808176 },
      { flag: 'low_frame_rate', suspected_start_time: 1794808281 },
    ])
    const tags = wrapper.findAll('.el-tag')
    expect(tags.length).toBe(1)
    expect(tags[0]!.text()).toBe('低帧率 · 3 条 · 片内位置未知')
    expect(wrapper.findComponent(ElTooltip).props('content')).toBe(
      `标记 3 条；最早疑似开始：${fmtTime(1794807990)}；最晚疑似开始：${fmtTime(1794808281)}（low_frame_rate）`,
    )
  })

  it('不同标记各自保留一个标签并按出现顺序展示', () => {
    const wrapper = render([
      { flag: 'low_frame_rate', suspected_start_time: 1794807990 },
      { flag: 'overlay_live_panel_window', suspected_start_time: 1794808000 },
      { flag: 'low_frame_rate', suspected_start_time: 1794808176 },
    ])
    const tags = wrapper.findAll('.el-tag')
    expect(tags.length).toBe(2)
    expect(tags[0]!.text()).toBe('低帧率 · 2 条 · 片内位置未知')
    expect(tags[1]!.text()).toBe('遮挡：直播面板 · 片内位置未知')
  })

  it('同名记录保留条数，零值按未知时间展示', async () => {
    const flag = { flag: 'low_frame_rate', suspected_start_time: 0 }
    const wrapper = render([flag, flag, { ...flag, suspected_start_time: null }])
    expect(wrapper.find('.el-tag').text()).toBe('低帧率 · 3 条 · 片内位置未知')
    expect(wrapper.findComponent(ElTooltip).props('content')).toBe(
      '标记 3 条；疑似开始时间未知（low_frame_rate）',
    )
    // 刷新替换完整列表，不在组件内累积旧结果。
    await wrapper.setProps({ flags: [flag, flag] })
    expect(wrapper.find('.el-tag').text()).toBe('低帧率 · 2 条 · 片内位置未知')
  })

  it('非有限时间按未知处理，null 与未知字符串名称不碰撞', () => {
    const wrapper = render([
      { flag: null, suspected_start_time: null },
      { flag: '__null__', suspected_start_time: Number.NaN },
      { flag: '__null__', suspected_start_time: Infinity },
    ])
    expect(wrapper.findAll('.el-tag').map(t => t.text())).toEqual(['未知标记 · 片内位置未知', '__null__ · 2 条 · 片内位置未知'])
    expect(wrapper.findAllComponents(ElTooltip).map(t => t.props('content'))).toEqual([
      '标记 1 条；疑似开始时间未知', '标记 2 条；疑似开始时间未知（__null__）',
    ])
  })

  it.each([
    ['start', 1423.03, '本片约 23:43 开始'],
    ['start', 0, '本片 00:00 开始'],
    ['trigger', 14, '本片约 00:14 触发'],
    ['continued', null, '从上一片延续'],
  ] as const)('显示片内位置 %s %s', (position_kind, offset_sec, label) => {
    const flags = [{flag: 'static_picture', suspected_start_time: 0, position_kind, offset_sec}]
    expect(render(flags).text()).toBe('画面疑似静止 · ' + label)
  })
})
