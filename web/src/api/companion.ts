import { onLocalConsole } from './segmentUploads'

export interface CompanionItems {
  chat: boolean
  member: boolean
  gift: boolean
  social: boolean
  fansclub: boolean
  pk: boolean
  rank_thousand: boolean
  rank_34: boolean
  rank_30: boolean
  like_visitors: boolean
}

export type CompanionItemKey = keyof CompanionItems

export const DEFAULT_COMPANION_ITEMS: CompanionItems = {
  chat: true,
  member: true,
  gift: true,
  social: true,
  fansclub: true,
  pk: true,
  rank_thousand: true,
  rank_34: true,
  rank_30: true,
  like_visitors: true,
}

export interface CompanionItemMeta {
  key: CompanionItemKey
  label: string
  group: 'chat' | 'rank' | 'visitor'
  needsLogin: boolean
  hint: string
}

export const COMPANION_ITEM_META: CompanionItemMeta[] = [
  { key: 'chat', label: '弹幕（含表情）', group: 'chat', needsLogin: false, hint: '公屏文字与表情弹幕，支持纯游客' },
  { key: 'member', label: '进场通知', group: 'chat', needsLogin: false, hint: '观众进入直播间，支持纯游客' },
  { key: 'gift', label: '礼物与千钻里程碑', group: 'chat', needsLogin: true, hint: '标准礼物、轻量礼物与千钻达标，需登录凭据' },
  { key: 'social', label: '关注 / 分享', group: 'chat', needsLogin: false, hint: '关注与分享互动，支持纯游客' },
  { key: 'fansclub', label: '粉丝团通知', group: 'chat', needsLogin: false, hint: '粉丝团加入与升级，支持纯游客' },
  { key: 'pk', label: 'PK 战局（含贡献榜）', group: 'chat', needsLogin: false, hint: '记录 2～9+ 人 PK 里程碑、比分与贡献榜；纯游客可采集，配本机凭据可自动补全终局百人榜' },
  { key: 'rank_thousand', label: '千钻排行', group: 'rank', needsLogin: true, hint: '千钻榜快照，需登录凭据' },
  { key: 'rank_34', label: '34 榜单', group: 'rank', needsLogin: false, hint: '始终纯游客拉取（含下播终版补拉）' },
  { key: 'rank_30', label: '30 在线榜', group: 'rank', needsLogin: false, hint: '始终纯游客拉取、不取分值（仅在播期）' },
  { key: 'like_visitors', label: '点赞游客提取', group: 'visitor', needsLogin: false, hint: '仅提取点赞发送者入游客库与年库，不写入公屏消息' },
]

export function cloneCompanionItems(items?: Partial<CompanionItems> | null): CompanionItems {
  return {
    ...DEFAULT_COMPANION_ITEMS,
    ...(items ?? {}),
  }
}

export function companionItemsAnyEnabled(items: CompanionItems): boolean {
  return Object.values(items).some(Boolean)
}

export function companionItemsNeedLogin(items: CompanionItems): boolean {
  return Boolean(items.gift || items.rank_thousand)
}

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
  audience30_interval_sec?: number
  http_min_interval_sec: number
  merge_grace_sec: number
  save_raw_archive?: boolean
  default_items?: CompanionItems
  credential: CompanionCredentialStatus
}

export interface CompanionConfigInput {
  thousand_interval_sec: number
  audience34_interval_sec: number
  audience30_interval_sec: number
  http_min_interval_sec: number
  merge_grace_sec: number
  save_raw_archive: boolean
  default_items: CompanionItems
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
