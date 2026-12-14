import type { CompanionEventType, GiftSummary, RankDiffStatus, RoomUserInfo, SegmentRef } from '../api/rooms'

export const DEFAULT_MESSAGE_TYPES: CompanionEventType[] = [
  'chat',
  'emoji_chat',
  'gift',
  'light_gift',
  'social',
  'fansclub',
]

export const ALL_MESSAGE_TYPES: CompanionEventType[] = [
  'chat',
  'emoji_chat',
  'gift',
  'light_gift',
  'social',
  'fansclub',
  'member',
]

const EVENT_LABELS: Record<CompanionEventType, string> = {
  chat: '聊天',
  emoji_chat: '表情',
  gift: '礼物',
  light_gift: '轻量礼物',
  member: '进场',
  social: '关注/分享',
  fansclub: '粉丝团',
}

const EVENT_TAG_TYPES: Record<CompanionEventType, 'primary' | 'success' | 'warning' | 'danger' | 'info'> = {
  chat: 'primary',
  emoji_chat: 'info',
  gift: 'warning',
  light_gift: 'warning',
  member: 'info',
  social: 'success',
  fansclub: 'danger',
}

const pad = (n: number) => String(n).padStart(2, '0')

export function eventTypeLabel(type: CompanionEventType | string | null | undefined): string {
  if (!type) return '—'
  return EVENT_LABELS[type as CompanionEventType] ?? type
}

export function eventTypeTag(type: CompanionEventType | string | null | undefined): 'primary' | 'success' | 'warning' | 'danger' | 'info' {
  if (!type) return 'info'
  return EVENT_TAG_TYPES[type as CompanionEventType] ?? 'info'
}

export function fmtShortMinute(sec: number | null | undefined): string {
  if (typeof sec !== 'number' || !Number.isFinite(sec)) return '—'
  const d = new Date(sec * 1000)
  return `${pad(d.getHours())}:${pad(d.getMinutes())}`
}

export function fmtNumber(value: number | null | undefined): string {
  if (typeof value !== 'number' || !Number.isFinite(value)) return '—'
  return value.toLocaleString('zh-CN')
}

export function fmtSegmentOffset(ref: SegmentRef | null | undefined): string {
  if (!ref?.file_name || !Number.isFinite(ref.offset_sec) || ref.offset_sec < 0) return ''
  const sec = Math.floor(ref.offset_sec)
  const h = Math.floor(sec / 3600)
  const m = Math.floor((sec % 3600) / 60)
  const s = sec % 60
  const clock = h > 0 ? `${h}:${pad(m)}:${pad(s)}` : `${pad(m)}:${pad(s)}`
  return `${ref.file_name} · 约${clock}`
}

export function fmtUserDisplay(user: RoomUserInfo | null | undefined): string {
  if (!user) return '未知观众'
  if (user.mystery_man === 2) return '神秘人'
  if (user.nickname) return user.nickname
  if (user.desensitized_nickname) return user.desensitized_nickname
  const uid = user.uid?.trim()
  if (uid && !['0', '-1', '111111'].includes(uid)) return `UID:${uid}`
  return '未知观众'
}

export function fmtGiftSummary(giftName: string | null | undefined, summary: GiftSummary | null | undefined): string {
  const name = giftName || '礼物'
  if (!summary) return name
  const parts: string[] = [`${name} ×${summary.effective_count}`]
  if (summary.estimated_diamonds !== null && summary.estimated_diamonds !== undefined) {
    parts.push(`（约 ${fmtNumber(summary.estimated_diamonds)} 钻）`)
  }
  const hints: string[] = []
  if (summary.is_light_gift) hints.push('轻量礼物·无发送者')
  if (!summary.combo_finalized) hints.push('未收结束帧')
  if (summary.frame_count > 1) hints.push(`折叠 ${summary.frame_count} 帧`)
  if (hints.length > 0) parts.push(` [${hints.join('，')}]`)
  return parts.join('')
}

export function fmtRankDiff(entry: {
  diff_status: RankDiffStatus
  rank_delta: number | null
  score_changed: boolean
  score_delta: number | null
}): string {
  const scoreHint =
    entry.score_delta !== null && entry.score_delta !== 0
      ? ` (${entry.score_delta > 0 ? '+' : ''}${fmtNumber(entry.score_delta)})`
      : entry.score_changed
        ? ' (分值变动)'
        : ''
  if (entry.diff_status === 'initial') return '初始'
  if (entry.diff_status === 'new') return '新上榜'
  if (entry.diff_status === 'up') return `↑${entry.rank_delta ?? ''}${scoreHint}`
  if (entry.diff_status === 'down') return `↓${Math.abs(entry.rank_delta ?? 0)}${scoreHint}`
  return scoreHint ? `名次不变${scoreHint}` : '—'
}

const RANK_DIFF_META: Record<RankDiffStatus, { tag: 'primary' | 'success' | 'warning' | 'danger' | 'info'; rowClass: string }> = {
  initial: { tag: 'info', rowClass: '' },
  new: { tag: 'warning', rowClass: 'rank-row-new' },
  up: { tag: 'success', rowClass: 'rank-row-up' },
  down: { tag: 'danger', rowClass: 'rank-row-down' },
  same: { tag: 'info', rowClass: '' },
}

export function rankDiffTagType(status: RankDiffStatus): 'primary' | 'success' | 'warning' | 'danger' | 'info' {
  return RANK_DIFF_META[status]?.tag ?? 'info'
}

export function rankDiffRowClass(status: RankDiffStatus): string {
  return RANK_DIFF_META[status]?.rowClass ?? ''
}
