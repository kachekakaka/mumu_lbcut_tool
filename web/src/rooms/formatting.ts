import type { CompanionEventType, GiftSummary, PkContributorScope, RankDiffStatus, RoomUserInfo, SegmentRef } from '../api/rooms'

export const DEFAULT_MESSAGE_TYPES: CompanionEventType[] = [
  'chat',
  'emoji_chat',
  'gift',
  'light_gift',
  'social',
  'fansclub',
  'thousand_milestone',
  'pk',
]

export const ALL_MESSAGE_TYPES: CompanionEventType[] = [
  'chat',
  'emoji_chat',
  'gift',
  'light_gift',
  'social',
  'fansclub',
  'thousand_milestone',
  'pk',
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
  thousand_milestone: '千钻达标',
  pk: 'PK',
}

const EVENT_TAG_TYPES: Record<CompanionEventType, 'primary' | 'success' | 'warning' | 'danger' | 'info'> = {
  chat: 'primary',
  emoji_chat: 'info',
  gift: 'warning',
  light_gift: 'warning',
  member: 'info',
  social: 'success',
  fansclub: 'danger',
  thousand_milestone: 'warning',
  pk: 'danger',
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
  const label = ref.media_source === 'origin_stream' ? ref.file_name.replace(/\.mp4$/i, '') : ref.file_name
  return `${label} · 约${clock}`
}

export function fmtUserDisplay(user: Partial<RoomUserInfo> | null | undefined): string {
  if (!user) return '未知观众'
  const name = user.nickname?.trim()
  const display = user.display_name?.trim() || (user.mystery_man === 2 ? '神秘人' : (user.is_anonymous ? '匿名用户' : ''))
  if (display) {
    const isPlaceholder = Boolean(user.placeholder_privacy || user.id_placeholder)
    const masked = isPlaceholder
      || /[*＊]{2,}|^[*＊]+$|^匿名用户$|^神秘人(?:[一二三四五六七]阶|[0-9]+)?$/.test(display)
      || (/^dou[0-9]+$/.test(display) && (user.hidden || user.rank_hidden || user.mystery_man === 2 || user.is_anonymous))
    const hiddenMask = Boolean(user.hidden && !user.rank_hidden)
    return name && name !== display && (masked || user.mystery_man === 2 || user.is_anonymous || hiddenMask)
      ? `${display}（${name}）` : display
  }
  const uid = user.uid?.trim()
  return name || user.desensitized_nickname?.trim() ||
    (uid && /^[0-9]+$/.test(uid) && !/^0+$|^111111$/.test(uid) ? `UID:${uid}` : '未知观众')
}

export type PrivacyBadgeKind = '神秘人' | '榜隐'

export function rankPrivacyBadge(
  row: Partial<Pick<RoomUserInfo, 'mystery_man' | 'placeholder_privacy' | 'id_placeholder' | 'is_anonymous' | 'rank_hidden' | 'hidden'>> | null | undefined,
): PrivacyBadgeKind | null {
  if (!row) return null
  if (row.mystery_man === 2 || row.placeholder_privacy === true) return '神秘人'
  if (row.is_anonymous === true) return null
  if (row.id_placeholder === true) return '神秘人'
  if (row.rank_hidden === true || (row.rank_hidden == null && row.hidden === true)) return '榜隐'
  return null
}

export function privacyBadgeClass(badge: PrivacyBadgeKind | null): string {
  if (badge === '神秘人') return 'privacy-badge privacy-badge-mystery'
  if (badge === '榜隐') return 'privacy-badge privacy-badge-hidden'
  return ''
}

export function fmtLevels(user?: Partial<RoomUserInfo> | null): string {
  const fan = user?.fans_club_level
  const pay = user?.pay_grade_level
  return [fan && fan > 0 ? `团 ${fan}` : '', pay && pay > 0 ? `荣耀 ${pay}` : ''].filter(Boolean).join(' · ')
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

function isValidAccountId(value: string | null | undefined): value is string {
  const text = value?.trim()
  return Boolean(text && !/^0+$|^-1$|^111111$|^[*＊]+$/.test(text))
}

export function stableHistoryKey(
  user?: (Partial<RoomUserInfo> & { user_key?: string | null }) | null,
  fallbackUserKey?: string | null,
): string | null {
  if (isValidAccountId(user?.uid)) return `uid:${user.uid.trim()}`
  if (isValidAccountId(user?.sec_uid)) return `sec:${user.sec_uid.trim()}`
  const key = fallbackUserKey ?? user?.user_key
  if (key && (key.startsWith('uid:') || key.startsWith('sec:')) && isValidAccountId(key.slice(4))) {
    return `${key.slice(0, 4)}${key.slice(4).trim()}`
  }
  return null
}

const PK_SCOPE_LABELS: Record<string, string> = {
  full_top100: '百人完整榜',
  ws_top20: '实时榜（前20）',
  anchor_map: '对侧简榜',
  finish_top3: '结算简榜（前3）',
  guest_top3: '游客概览（前3）',
}

const PK_PHASE_LABELS: Record<string, string> = {
  running: '进行中',
  punish: '惩罚中',
  ended: '已结束',
}

const PK_UNAVAILABLE_REASONS: Record<string, string> = {
  no_credential: '未配置或已失效本机网页凭据，已平滑展示实时前 20 榜',
  credential_invalid: '未配置或已失效本机网页凭据，已平滑展示实时前 20 榜',
  rate_limited: '终局处于抖音限流冷却，已保留实时前 20 榜',
  timeout: '终局完整榜拉取超时，已保留实时前 20 榜',
}

export function pkScopeLabel(scope: PkContributorScope | string | null | undefined): string {
  return (scope && PK_SCOPE_LABELS[scope]) || '贡献榜'
}

export function pkPhaseLabel(phase: string | null | undefined): string {
  return (phase && PK_PHASE_LABELS[phase]) || '已结束'
}

export function pkUnavailableReasonText(reason: string | null | undefined): string {
  if (!reason) return '未获取终局百人完整榜，已展示实时前 20 榜'
  return PK_UNAVAILABLE_REASONS[reason] || '终局完整榜拉取未成功，已保留实时前 20 榜'
}
