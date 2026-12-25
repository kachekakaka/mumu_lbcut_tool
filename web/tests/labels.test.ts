import { describe, expect, it } from 'vitest'
import {
  exitCodeLabel, identityLabel, instanceReasonLabel, instanceStatusLabel,
  instanceStatusType, jobStatusLabel, priorityLabel, qualityFlagLabel, reasonLabel, trustedStatusLabel,
} from '../src/labels'

const r = (code: string, detail: string | null = null) => ({ code, detail })

describe('标签映射规则', () => {
  it('防原型污染与未知值/空值回退', () => {
    expect(instanceStatusLabel('brand_new')).toBe('brand_new')
    expect(instanceStatusType('brand_new')).toBe('info')
    expect(instanceReasonLabel(r('brand_new_reason'))).toBe('brand_new_reason')
    expect(jobStatusLabel('weird_status')).toBe('weird_status')
    expect(trustedStatusLabel('mystery_state')).toBe('mystery_state')
    expect(exitCodeLabel(77)).toBe('77')
    expect(exitCodeLabel(null)).toBe('—')
    expect(jobStatusLabel(null)).toBe('—')
    expect(reasonLabel(r('toString'))).toBe('toString')
    expect(jobStatusLabel('toString')).toBe('toString')
    expect(qualityFlagLabel('constructor')).toBe('constructor')
    expect(qualityFlagLabel(null)).toBe('未知标记')
  })

  it('带明细原因的拼接规则与 unspecified 兜底', () => {
    expect(reasonLabel(r('capture_restart_failed', 'adb timeout'))).toContain('adb timeout')
    expect(reasonLabel(r('unspecified', '录制进程崩溃'))).toContain('录制进程崩溃')
    expect(reasonLabel(r('brand_new', 'detail'))).toBe('brand_new：detail')
    expect(reasonLabel(r('player_video_stalled'))).toBe('播放器视频层停播')
  })

  it('遮挡前缀规则同时兼容已知与未知遮挡类型', () => {
    expect(qualityFlagLabel('overlay_live_panel_window')).toBe('遮挡：直播面板')
    expect(qualityFlagLabel('overlay_login_prompt')).toBe('遮挡：登录提示')
    expect(qualityFlagLabel('overlay_embedded_popup')).toBe('遮挡：内嵌弹窗')
    expect(qualityFlagLabel('overlay_new_kind')).toBe('遮挡：new_kind')
    expect(qualityFlagLabel('brand_new_flag')).toBe('brand_new_flag')
  })

  it('身份状态不区分大小写，未知值原样显示', () => {
    expect(identityLabel('verified')).toBe(identityLabel('VERIFIED'))
    expect(identityLabel('UNCONFIRMED')).toBe(identityLabel('unconfirmed'))
    expect(identityLabel('something')).toBe('something')
    expect(identityLabel(null)).toBe('—')
  })

  it('T160 主播优先级映射为高/中/低，底层仍沿用 0/1/2', () => {
    expect(priorityLabel(0)).toBe('高')
    expect(priorityLabel(1)).toBe('中')
    expect(priorityLabel(2)).toBe('低')
    expect(priorityLabel('0')).toBe('高')
    expect(priorityLabel('1')).toBe('中')
    expect(priorityLabel('2')).toBe('低')
    expect(priorityLabel(null)).toBe('—')
  })
})
