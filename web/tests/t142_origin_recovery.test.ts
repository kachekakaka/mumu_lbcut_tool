import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'
import { flushPromises, mount } from '@vue/test-utils'
import ElementPlus, { ElMessage, ElMessageBox } from 'element-plus'
import TaskDetail from '../src/components/TaskDetail.vue'
import { api } from '../src/api'
import { connection } from '../src/poller'

function mockOriginDetail() {
  return {
    target_id: 't1',
    session_key: 'room:7990001',
    nickname: '主播测试',
    target_raw: 'https://live.douyin.com/990001',
    room_id: '7990001',
    started_at: 1798128000,
    updated_at: 1798130000,
    ended_at: 1798130000,
    active: false,
    overall_status: 'finished_with_warnings' as const,
    has_issue: true,
    issue_summary: '原始流存在失败分卷',
    can_stop: false,
    simulator: null,
    origin: {
      state: 'finished',
      actual_label: '原画',
      actual_resolution: '1080x1920',
      reconnect_count: 0,
      estimated_gap_sec: 0,
      hls_missing_segments: 0,
      published_volumes: 1,
      pending_volumes: 0,
      failed_volumes: 1,
      cleanup_warning_volumes: 0,
      cleanup_retry_volumes: 0,
      permanent_error: { code: 'media_invalid', detail: '音视频时钟复位不一致' },
      last_error: null,
      directory: 'E:\\rec\\主播测试\\2026-12-25_0000_7990001',
      updated_at: 1798130000,
    },
    companion: null,
    focus_job_id: null,
    simulator_jobs: [],
    origin_detail: {
      state: 'finished',
      target_min_tier: 1,
      target_max_tier: 5,
      actual_tier: 5,
      actual_label: '原画',
      actual_resolution: '1080x1920',
      reconnect_count: 0,
      estimated_gap_sec: 0,
      hls_missing_segments: 0,
      disk_stopped: false,
      permanent_error: { code: 'media_invalid', detail: '音视频时钟复位不一致' },
      last_error: null,
      directory: 'E:\\rec\\主播测试\\2026-12-25_0000_7990001',
      started_at: 1798128000,
      updated_at: 1798130000,
      published_volumes: 1,
      pending_volumes: 0,
      failed_volumes: 1,
      cleanup_warning_volumes: 0,
      cleanup_retry_volumes: 0,
      volumes: [
        {
          volume_index: 2,
          file_name: '002.mp4',
          state: 'failed',
          duration_sec: null,
          size_bytes: null,
          has_audio: null,
          actual_label: '原画',
          sources_cleaned: false,
          cleanup_warning: false,
          io_attempts: 0,
          retry_at: null,
          error: { code: 'media_invalid', detail: '音视频时钟复位不一致' },
          published_at: null,
          can_retry: true,
          can_cleanup: true,
        },
      ],
      failed_segments: [
        {
          run_seq: 1,
          part_seq: 3,
          protocol: 'flv',
          file_name: 'r0001_p0003.flv',
          size_bytes: 1048576,
          state: 'failed',
          error: { code: 'probe_failed', detail: '探测超时' },
          started_at: 1798129000,
          ended_at: 1798129500,
          can_retry: true,
          can_cleanup: true,
        },
      ],
    },
    companion_detail: null,
  }
}

describe('T142 TaskDetail 失败原始流手动重试与本机清理源段交互', () => {
  const origLocation = window.location

  beforeEach(() => {
    connection.ok = true
    connection.system = {
      scheduler_running: true,
      service_state: 'running',
      discovered_instance_count: 1,
      mumu_mode: 'ready',
      mumu_status_detail: undefined,
      last_tick_at: 100,
      server_time: 100,
      upload_retry_available: false,
      companion_credential_state: 'unconfigured',
      service_version: '0.2.0',
      api_version: 1,
      statistics_timezone: 'Asia/Shanghai',
      frontend_available: true,
    }
    vi.spyOn(api, 'taskDetail').mockResolvedValue(mockOriginDetail() as any)
    vi.spyOn(ElMessage, 'success').mockImplementation(() => ({}) as any)
    vi.spyOn(ElMessage, 'error').mockImplementation(() => ({}) as any)
  })

  afterEach(() => {
    Object.defineProperty(window, 'location', { value: origLocation, configurable: true })
    vi.restoreAllMocks()
  })

  it('录制机本机 127.0.0.1:8000 同时展示重试合卷与清理源段，清理前弹出二次确认', async () => {
    Object.defineProperty(window, 'location', {
      value: { ...origLocation, origin: 'http://127.0.0.1:8000' },
      configurable: true,
    })
    const confirmSpy = vi.spyOn(ElMessageBox, 'confirm').mockResolvedValue('confirm' as any)
    const retryVolSpy = vi.spyOn(api, 'retryOriginVolume').mockResolvedValue({ retried: true, volume_index: 2 })
    const cleanVolSpy = vi.spyOn(api, 'cleanupOriginVolumeSources').mockResolvedValue({ cleaned: true, already_cleaned: false, removed_files: 1, volume_index: 2 })

    const wrapper = mount(TaskDetail, {
      props: { targetId: 't1', sessionKey: 'room:7990001' },
      global: { plugins: [ElementPlus], stubs: { RouterLink: true } },
    })
    await flushPromises()

    const retryBtns = wrapper.findAll('button').filter((b) => b.text().trim() === '重试合卷')
    const cleanBtns = wrapper.findAll('button').filter((b) => b.text().trim() === '清理源段')
    expect(retryBtns.length).toBe(2) // 失败分卷 + 未分卷失败源段
    expect(cleanBtns.length).toBe(2)

    await retryBtns[0].trigger('click')
    await flushPromises()
    expect(retryVolSpy).toHaveBeenCalledWith('t1', 'room:7990001', 2)

    await cleanBtns[0].trigger('click')
    await flushPromises()
    expect(confirmSpy).toHaveBeenCalledTimes(1)
    expect(cleanVolSpy).toHaveBeenCalledWith('t1', 'room:7990001', 2)
    wrapper.unmount()
  })

  it('局域网来源展示重试合卷但隐藏本机清理源段按钮', async () => {
    Object.defineProperty(window, 'location', {
      value: { ...origLocation, origin: 'http://192.168.1.50:8000' },
      configurable: true,
    })

    const wrapper = mount(TaskDetail, {
      props: { targetId: 't1', sessionKey: 'room:7990001' },
      global: { plugins: [ElementPlus], stubs: { RouterLink: true } },
    })
    await flushPromises()

    const retryBtns = wrapper.findAll('button').filter((b) => b.text().trim() === '重试合卷')
    const cleanBtns = wrapper.findAll('button').filter((b) => b.text().trim() === '清理源段')
    expect(retryBtns.length).toBe(2)
    expect(cleanBtns.length).toBe(0)
    wrapper.unmount()
  })
})
