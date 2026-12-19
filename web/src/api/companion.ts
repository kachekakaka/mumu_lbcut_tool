import { onLocalConsole } from './segmentUploads'

export interface CompanionCredentialStatus {
  mode: 'inline' | 'import_yaml' | 'external_yaml' | null
  state: 'unconfigured' | 'valid' | 'invalid'
  collector_uid: string | null
  nickname: string | null
  source_path: string | null
  verified_at: number | null
  last_error: string | null
}

export interface CompanionSettingsResponse {
  thousand_interval_sec: number
  audience34_interval_sec: number
  http_min_interval_sec: number
  merge_grace_sec: number
  save_raw_archive?: boolean
  credential: CompanionCredentialStatus
}

export interface CompanionConfigInput {
  thousand_interval_sec: number
  audience34_interval_sec: number
  http_min_interval_sec: number
  merge_grace_sec: number
  save_raw_archive: boolean
}

export type CredentialUpdateInput =
  | { mode: 'inline'; cookie: string }
  | { mode: 'import_yaml'; path: string }
  | { mode: 'external_yaml'; path: string }

export async function localCompanionRequest<T>(
  method: 'GET' | 'PUT' | 'POST' | 'DELETE',
  path: string,
  body?: unknown,
  timeout = 20000,
): Promise<T> {
  if (!onLocalConsole()) throw new Error('仅录制机本机（http://127.0.0.1:8000）可配置网页采集凭据与伴随采集参数')
  const headers: Record<string, string> = { Accept: 'application/json' }
  if (body !== undefined) headers['Content-Type'] = 'application/json'
  const response = await fetch('/api/local/companion' + path, {
    method,
    headers,
    body: body === undefined ? undefined : JSON.stringify(body),
    signal: AbortSignal.timeout(timeout),
    cache: 'no-store',
  })
  const data = await response.json()
  if (!response.ok) throw new Error(data.message || '本机伴随采集设置请求失败')
  return data as T
}

export const companionApi = {
  getSettings: () => localCompanionRequest<CompanionSettingsResponse>('GET', '/settings'),
  saveSettings: (payload: CompanionConfigInput) =>
    localCompanionRequest<CompanionSettingsResponse>('PUT', '/settings', payload),
  saveCredential: (payload: CredentialUpdateInput) =>
    localCompanionRequest<{ credential: CompanionCredentialStatus }>('POST', '/credential', payload),
  verifyCredential: () =>
    localCompanionRequest<{ credential: CompanionCredentialStatus }>('POST', '/credential/verify'),
  deleteCredential: () =>
    localCompanionRequest<{ credential: CompanionCredentialStatus }>('DELETE', '/credential'),
}
