import type { QualityFlag } from './types'

export const CONSOLE_ORIGIN = 'http://127.0.0.1:8000'
export const PLATFORM_ORIGIN = 'http://127.0.0.1:8765'
export const onLocalConsole = () => window.location.origin === CONSOLE_ORIGIN

export type MediaSource = 'simulator' | 'origin_stream' | 'both'

export interface SimulatorVolumeTarget {
  asset_kind: 'simulator'
  target_id: string
  session_key: string
  volume_index: number
  file_name?: string
  file_path?: string | null
}

export interface OriginVolumeTarget {
  asset_kind: 'origin_stream'
  target_id: string
  session_key: string
  volume_index: number
  file_name?: string
  file_path?: string | null
}

export type UploadAssetTarget = SimulatorVolumeTarget | OriginVolumeTarget

export const isOriginVolumeTarget = (row: UploadAssetTarget): row is OriginVolumeTarget =>
  row.asset_kind === 'origin_stream'

export const isSimulatorVolumeTarget = (row: UploadAssetTarget): row is SimulatorVolumeTarget =>
  row.asset_kind === 'simulator'

export const simulatorVolumeKey = (row: { target_id?: string; session_key?: string; volume_index?: number }) =>
  `${row.target_id ?? ''}|${row.session_key ?? ''}|${row.volume_index ?? 0}`

export const originVolumeKey = simulatorVolumeKey

export interface UploadAccount {
  id: string
  remote_user_id: string
  display_name: string
}

export interface Parameters {
  title: string
  description: string
  tags: string[]
  category_id?: number
  copyright: 1 | 2
  source: string
  publish_mode: 'public' | 'self_only'
}

export interface UploadContext {
  deployment: string
  accounts: UploadAccount[]
  filename: string
  duration_sec: number | null
  quality_flags: QualityFlag[]
  saved_offline_tail: boolean
  defaults: Parameters
  account_id?: string | null
}

export interface Preview {
  ticket: string
  expires_at: string
  work: Pick<Parameters, 'title' | 'description' | 'tags'>
  video: string
  options: Pick<Parameters, 'category_id' | 'copyright' | 'source' | 'publish_mode'>
  account: UploadAccount
  quality_flags: QualityFlag[]
  warnings: string[]
  media_url: string
}

export interface Arrangement {
  id: string
  work_id: string
  task_id: string | null
  asset_kind?: 'simulator' | 'origin_stream'
  job_id?: string
  segment_index?: number
  target_id?: string
  session_key?: string
  volume_index?: number
  automatic: boolean
  rejected: boolean
  can_continue: boolean
  can_revise: boolean
  observed: string | null
  problem: string | null
}

export async function request<T>(path: string, body?: unknown, timeout = 45000): Promise<T> {
  if (!onLocalConsole()) throw new Error('请在录制机打开 http://127.0.0.1:8000')
  const response = await fetch('/api/uploads' + path, {
    method: body === undefined ? 'GET' : 'POST',
    headers: body === undefined ? undefined : { 'Content-Type': 'application/json' },
    body: body === undefined ? undefined : JSON.stringify(body),
    signal: AbortSignal.timeout(timeout),
    cache: 'no-store',
  })
  const data = await response.json()
  if (!response.ok) throw new Error(data.message || '本机投稿服务暂不可用')
  return data as T
}

const base = '/segment-uploads'
export const segmentUploads = {
  confirm(ticket: string, quality: boolean) {
    return request<Arrangement>(base + '/confirm/' + encodeURIComponent(ticket), { quality_confirmed: quality })
  },
  detail(id: string) { return request<Arrangement>(base + '/' + encodeURIComponent(id)) },
  resume(id: string) { return request<Arrangement>(base + '/' + encodeURIComponent(id) + '/continue', {}) },
}

const simBase = '/simulator-volumes'
const simPartPath = (row: Pick<SimulatorVolumeTarget, 'target_id' | 'session_key' | 'volume_index'>) =>
  '/' + encodeURIComponent(row.target_id) + '/' + encodeURIComponent(row.session_key) + '/' + row.volume_index
export const simulatorVolumeUploads = {
  list(rows: Pick<SimulatorVolumeTarget, 'target_id' | 'session_key' | 'volume_index'>[]) {
    const query = new URLSearchParams()
    for (const row of rows) query.append('keys', simulatorVolumeKey(row))
    return request<{items: Arrangement[]}>(simBase + '?' + query)
  },
  context(row: Pick<SimulatorVolumeTarget, 'target_id' | 'session_key' | 'volume_index'>, revise?: string) {
    return request<UploadContext>(simBase + '/context' + simPartPath(row) + (revise ? '?revise=' + encodeURIComponent(revise) : ''))
  },
  preview(row: Pick<SimulatorVolumeTarget, 'target_id' | 'session_key' | 'volume_index'>, deployment: string, account: UploadAccount, parameters: Parameters, revise?: string) {
    return request<Preview>(simBase + '/preview' + simPartPath(row), {
      deployment, account_id: account.id, remote_user_id: account.remote_user_id, parameters, revise,
    }, 180000)
  },
  confirm: segmentUploads.confirm,
  detail: segmentUploads.detail,
  resume: segmentUploads.resume,
}

const originBase = '/origin-volumes'
const originPartPath = (row: Pick<OriginVolumeTarget, 'target_id' | 'session_key' | 'volume_index'>) =>
  '/' + encodeURIComponent(row.target_id) + '/' + encodeURIComponent(row.session_key) + '/' + row.volume_index
export const originVolumeUploads = {
  list(rows: Pick<OriginVolumeTarget, 'target_id' | 'session_key' | 'volume_index'>[]) {
    const query = new URLSearchParams()
    for (const row of rows) query.append('keys', originVolumeKey(row))
    return request<{items: Arrangement[]}>(originBase + '?' + query)
  },
  context(row: Pick<OriginVolumeTarget, 'target_id' | 'session_key' | 'volume_index'>, revise?: string) {
    return request<UploadContext>(originBase + '/context' + originPartPath(row) + (revise ? '?revise=' + encodeURIComponent(revise) : ''))
  },
  preview(row: Pick<OriginVolumeTarget, 'target_id' | 'session_key' | 'volume_index'>, deployment: string, account: UploadAccount, parameters: Parameters, revise?: string) {
    return request<Preview>(originBase + '/preview' + originPartPath(row), {
      deployment, account_id: account.id, remote_user_id: account.remote_user_id, parameters, revise,
    }, 180000)
  },
  confirm: segmentUploads.confirm,
  detail: segmentUploads.detail,
  resume: segmentUploads.resume,
}

export function arrangementStatus(record: Arrangement) {
  if (record.task_id) return record.observed === 'UNCERTAIN' ? '平台待核验' : '平台已受理'
  if (record.problem) return '待核对'
  return record.automatic ? '整场待交付' : '待交付'
}
