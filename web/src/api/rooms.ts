import { request, type Query } from './client'
import { localCompanionRequest, type CompanionItems } from './companion'
import type { OpenFolderResponse, Page, Reason } from './types'

export type CompanionEventType = 'chat' | 'emoji_chat' | 'gift' | 'light_gift' | 'member' | 'social' | 'fansclub' | 'thousand_milestone' | 'pk'
export type VisitorScope = 'room' | 'all' | 'pk_external'
export type PkContributorScope = 'full_top100' | 'ws_top20' | 'anchor_map' | 'finish_top3' | 'guest_top3'

export interface PkAnchorItem {
  anchor_id: string
  sec_anchor_id?: string | null
  nickname: string | null
  room_id?: string | null
  team_id: number | null
  team_score?: string | null
  value: string | null
  display: string | null
  quality?: string | null
  battle_rank: number | null
  relative_text?: string | null
  is_host: boolean
}

export interface PkContributorUser extends Partial<RoomUserInfo> {
  uid: string | null
  sec_uid: string | null
  nickname: string | null
  position: number | null
  value: string | null
  is_anonymous: boolean
  user_key: string | null
}

export interface PkContributorGroup {
  anchor_id: string
  source_scope: PkContributorScope
  total_uv: number | null
  relative_score?: string | null
  observed_at_ms?: number | null
  full_ranklist_status?: string | null
  full_ranklist_reason?: string | null
  users: PkContributorUser[]
}

export interface PkScoreChange {
  timestamp_ms: number
  received_at: number
  kind: string | null
  scores: {
    anchor_id: string
    nickname: string | null
    value: string | null
    display: string | null
    delta: number | null
    battle_rank: number | null
  }[]
  recent_helpers: {
    anchor_id: string
    uid: string | null
    sec_uid: string | null
    nickname: string | null
    value: string | null
    delta: number | null
    is_anonymous: boolean
    user_key: string | null
  }[]
  segment_ref: SegmentRef | null
  position_unavailable_reason: string | null
}

export interface PkBattleBrief {
  index?: number
  battle_id: string
  channel_id: string | null
  mode_label: string
  is_team_mode: boolean
  phase: 'running' | 'punish' | 'ended'
  state: string
  anchor_count: number
  start_time_ms: number | null
  end_time_ms: number | null
  punish_start_ms: number | null
  duration_seconds: number | null
  punish_duration_seconds: number | null
  full_ranklist_status: string | null
  full_ranklist_reason: string | null
  first_received_at: number | null
  last_received_at: number | null
  start_segment_ref: SegmentRef | null
  end_segment_ref: SegmentRef | null
  anchors: PkAnchorItem[]
}

export interface PkBattleDetail extends PkBattleBrief {
  season_hint?: string | null
  pk_value_unit_type?: string | null
  anchor_relative_score?: string | null
  contributer_total_uv?: number | null
  contributors_by_anchor: Record<string, PkContributorGroup>
  score_changes: PkScoreChange[]
}

export interface PkSummary {
  battle_count: number
  active_battle: PkBattleBrief | null
}

export interface RoomPkResponse {
  battle_count: number
  battles: PkBattleBrief[]
  selected_battle: PkBattleDetail | null
  host_anchor_id: string | null
  can_manual_fetch: boolean
  generated_at: number
}

export interface PkRanklistFetchResponse {
  ok: boolean
  battle_id: string
  anchor_id: string
  total_uv: number | null
  user_count: number
  fetched_at: number
  pk?: RoomPkResponse
}

export interface RoomListItem {
  target_id: string
  room_id: string
  nickname: string | null
  web_rid: string | null
  is_live: boolean
  finalizing: boolean
  pending_segments?: number
  pending_reason?: string | null
  state: string
  started_at: number | null
  ended_at: number | null
  updated_at: number
  message_count: number
  thousand_updated_at: number | null
  thousand_changes: number
  audience34_updated_at: number | null
  audience34_changes: number
  gap_count: number
  segment_count: number
  has_directory: boolean
  last_error: Reason | null
}

export interface RoomBucket {
  bucket_start: number
  chat_count: number
  gift_count: number
  gift_diamonds: number
  member_count: number
  other_count: number
  peak_room_members: number | null
}

export interface RoomSegmentSpan {
  segment_kind: 'normal' | 'aborted' | 'review'
  position_unavailable_reason: string | null
  notes?: string[]
  session_index: number | null
  file_name: string
  started_at: number | null
  ended_at: number | null
  duration_sec: number | null
}

export interface RoomOriginVolumeSpan {
  media_source: 'origin_stream'
  volume_index: number
  file_name: string
  started_at: number | null
  ended_at: number | null
  duration_sec: number | null
}

export interface RoomGapSpan {
  started_at: number | null
  ended_at: number | null
  duration_sec: number
  reason: string
}

export interface RoomHighlight {
  bucket_start: number
  bucket_sec: number
  kind: 'gift' | 'chat'
  chat_count: number
  gift_count: number
  gift_diamonds: number
}

export interface TopGifter extends Partial<RoomUserInfo> {
  rank: number
  user_key: string | null
  nickname: string | null
  estimated_diamonds: number
  gift_count: number
  top_gift_name: string
}

export interface RoomSummaryResponse {
  room: {
    target_id: string
    room_id: string
    nickname: string | null
    web_rid: string | null
    is_live: boolean
    finalizing: boolean
    pending_segments?: number
    pending_reason?: string | null
    state: string
    directory_ready: boolean
    started_at: number | null
    ended_at: number | null
    duration_sec: number | null
    data_updated_at: number
    thousand_changes: number
    audience34_changes: number
    audience30_changes?: number
    audience30_updated_at?: number | null
    like_visitor_count?: number
    channel_mode?: string | null
    effective_items?: CompanionItems | null
    last_error: Reason | null
    index_incomplete?: boolean
    has_partial_line_skipped: boolean
  }
  metrics: {
    chat_count: number
    emoji_chat_count: number
    total_chat_count: number
    standard_gift_groups: number
    light_gift_count: number
    standard_gift_diamonds: number
    light_gift_diamonds: number
    estimated_total_diamonds: number
    gift_sender_count: number
    member_events: number
    unique_member_users: number
    social_count: number
    fansclub_count: number
    thousand_count: number
    thousand_supplement_count?: number
    thousand_online_count: number
    audience34_count: number
    audience30_count?: number
    like_visitor_count?: number
    gap_count: number
    gap_total_sec: number
    total_messages: number
    effective_messages: number | null
  }
  type_counts: Record<CompanionEventType, number>
  pk_summary?: PkSummary
  bucket_sec: 60 | 300
  buckets: RoomBucket[]
  highlights?: RoomHighlight[]
  top_gifters?: TopGifter[]
  segments: RoomSegmentSpan[]
  origin_volumes?: RoomOriginVolumeSpan[]
  gaps: RoomGapSpan[]
  generated_at: number
}

export interface RoomUserInfo {
  display_name?: string | null
  hidden?: boolean | null
  rank_hidden?: boolean | null
  is_anonymous?: boolean | null
  placeholder_privacy?: boolean | null
  id_placeholder?: boolean
  fans_club_level?: number | null
  pay_grade_level?: number | null
  uid: string | null
  sec_uid: string | null
  webcast_uid: string | null
  nickname: string | null
  desensitized_nickname: string | null
  mystery_man: number | null
}

export interface GiftSummary {
  effective_count: number
  diamond_unit: number | null
  estimated_diamonds: number | null
  combo_finalized: boolean
  frame_count: number
  is_light_gift: boolean
}

export interface SegmentRef {
  media_source?: 'simulator' | 'origin_stream'
  segment_kind: RoomSegmentSpan['segment_kind'] | 'origin_stream'
  session_index: number | null
  volume_index?: number | null
  file_name: string
  offset_sec: number
}

export interface RoomMessageItem {
  seq: number
  event_type: CompanionEventType
  message_id: string | null
  received_at: number | null
  received_at_bj: string | null
  platform_time: number | null
  platform_time_unit: string | null
  sender: RoomUserInfo | null
  user_key: string | null
  recipient: RoomUserInfo | null
  content: string | null
  detail: Record<string, unknown>
  gift_summary: GiftSummary | null
  segment_ref: SegmentRef | null
  position_unavailable_reason?: string | null
}

export interface RoomMessagesResponse {
  items: RoomMessageItem[]
  total: number
  limit: number
  offset: number
  collapse_gifts: boolean
  order: 'asc' | 'desc'
  user_type_counts?: Record<CompanionEventType, number>
  generated_at: number
}

export type RankSource = 'thousand' | 'audience34' | 'audience30'
export type RankDiffStatus = 'initial' | 'new' | 'up' | 'down' | 'same'

export interface RankTimelineItem {
  change_seq: number
  observed_at: number | null
  observed_at_bj: string | null
  capture_phase: string
  entry_count: number
  added_count: number
  moved_count: number
}

export interface RankEntry extends Partial<RoomUserInfo> {
  rank: string | null
  uid: string | null
  sec_uid: string | null
  webcast_uid: string | null
  nickname: string | null
  hidden: boolean
  rank_hidden?: boolean
  is_anonymous?: boolean
  mystery_man?: number | null
  score: string | null
  exactly_score: string | null
  score_description: string | null
  gap_description: string | null
  online?: boolean | null
  user_key: string | null
  diff_status: RankDiffStatus
  prev_rank: string | null
  rank_delta: number | null
  score_changed: boolean
  score_delta: number | null
  online_changed?: boolean
}

export interface RankSnapshot {
  change_seq: number
  observed_at: number | null
  observed_at_bj: string | null
  capture_phase: string
  groups?: { index: number; online: boolean | null; count: number }[]
  platform_total?: string | null
  has_more?: boolean | null
  entries: RankEntry[]
}

export interface VisitorActivity {
  gift_diamonds: number
  gift_count: number
  thousand_rank: number | null
  thousand_milestone?: boolean
  audience34_rank: number | null
  chat_count: number
  last_active_at: number | null
  is_active: boolean
}

export type VisitorSortMode = 'weight' | 'recent' | 'default'

export interface Visitor extends Partial<RoomUserInfo> {
  user_key: string | null
  activity?: VisitorActivity
}

export interface RoomVisitorsResponse {
  items: Visitor[]
  available: boolean
  sealed: boolean
  total: number
  room_total?: number
  active_total?: number
  sort?: VisitorSortMode
  active_only?: boolean
  limit: number
  offset: number
}

export interface VisitorCardResponse {
  user: Partial<RoomUserInfo> & { user_key?: string | null }
  user_key: string
  activity: VisitorActivity
  in_visitor_archive: boolean
  generated_at?: number
}

export interface MilestoneEntry extends Visitor {
  supplement_source: 'ws_milestone'
  milestone_no: string
  rank: null
  score: null
  online: null
}

export interface RoomRanksResponse {
  supplements?: MilestoneEntry[]
  supplement_pending?: boolean
  source: RankSource
  latest_checked_at: number | null
  latest_changed_at: number | null
  timeline: RankTimelineItem[]
  snapshot: RankSnapshot | null
  generated_at: number
}

export interface CrossSessionVisitor {
  uid: string | null
  sec_uid: string | null
  user_key: string | null
  latest_nickname: string | null
  latest_display_name: string | null
  aliases: string[]
  pay_grade_level: number | null
  first_seen_at: number
  last_seen_at: number
  session_count: number
  external_pk_count?: number
  years: number[]
}

export interface CrossSessionVisitorsResponse {
  items: CrossSessionVisitor[]
  total: number
  limit: number
  offset: number
  scope?: VisitorScope
  available_years: number[]
}

export interface VisitorAppearance {
  appearance_kind?: 'room' | 'pk_external'
  target_id: string
  room_id: string
  anchor_uid: string | null
  anchor_nickname: string | null
  started_at: number
  session_started_at?: number
  observed_at?: number
  year: number
  display_name: string | null
  nickname: string | null
  fans_club_level: number | null
  pay_grade_level: number | null
  hidden: boolean | null
  mystery_man: number | null
  user_key: string | null
  battle_id?: string | null
  peer_anchor_id?: string | null
  peer_anchor_nickname?: string | null
  peer_room_id?: string | null
  mode_label?: string | null
  score_value?: number | null
  rank_position?: number | null
}

export interface VisitorAppearancesResponse {
  profile: CrossSessionVisitor | null
  items: VisitorAppearance[]
  total: number
  limit: number
  offset: number
  scope?: VisitorScope
  available_years: number[]
}

const enc = (value: string) => encodeURIComponent(value)
const get = <T>(path: string, query?: Query, signal?: AbortSignal, timeoutMs = 15000) =>
  request<T>('GET', path, { query, signal, timeoutMs }).then((r) => r.data)

export const roomsApi = {
  list: (query?: Query) => get<Page<RoomListItem>>('/api/companion/rooms', query),
  summary: (targetId: string, roomId: string, bucketSec: 60 | 300 = 60) =>
    get<RoomSummaryResponse>(`/api/companion/rooms/${enc(targetId)}/${enc(roomId)}/summary`, { bucket_sec: bucketSec }, undefined, 30000),
  messages: (targetId: string, roomId: string, query?: Query) =>
    get<RoomMessagesResponse>(`/api/companion/rooms/${enc(targetId)}/${enc(roomId)}/messages`, query, undefined, 20000),
  visitors: (
    targetId: string,
    roomId: string,
    offset: number,
    signal: AbortSignal,
    opts?: { sort?: VisitorSortMode; active_only?: boolean },
  ) =>
    get<RoomVisitorsResponse>(
      `/api/companion/rooms/${enc(targetId)}/${enc(roomId)}/visitors`,
      {
        limit: 50,
        offset,
        sort: opts?.sort ?? 'weight',
        active_only: opts?.active_only ? true : undefined,
      },
      signal,
      30000,
    ),
  visitorCard: (targetId: string, roomId: string, userKey: string, signal?: AbortSignal) =>
    get<VisitorCardResponse>(
      `/api/companion/rooms/${enc(targetId)}/${enc(roomId)}/visitor-card`,
      { user_key: userKey },
      signal,
      20000,
    ),
  ranks: (targetId: string, roomId: string, source: RankSource, changeSeq?: number) =>
    get<RoomRanksResponse>(
      `/api/companion/rooms/${enc(targetId)}/${enc(roomId)}/ranks/${source}`,
      changeSeq !== undefined ? { change_seq: changeSeq } : undefined,
      undefined,
      20000,
    ),
  pk: (targetId: string, roomId: string, battleId?: string) =>
    get<RoomPkResponse>(
      `/api/companion/rooms/${enc(targetId)}/${enc(roomId)}/pk`,
      battleId ? { battle_id: battleId } : undefined,
      undefined,
      30000,
    ),
  fetchPkRanklist: (
    targetId: string,
    roomId: string,
    payload: { battle_id: string; anchor_id: string; sec_anchor_id?: string | null; channel_id?: string | null },
  ) =>
    localCompanionRequest<PkRanklistFetchResponse>(
      'POST',
      `/rooms/${enc(targetId)}/${enc(roomId)}/pk/ranklist`,
      payload,
    ),
  openFolder: (targetId: string, roomId: string) =>
    localCompanionRequest<OpenFolderResponse>('POST', `/rooms/${enc(targetId)}/${enc(roomId)}/open-folder`),
  searchVisitors: (query: { q: string; target_id?: string; year?: number; scope?: VisitorScope; limit?: number; offset?: number }) =>
    get<CrossSessionVisitorsResponse>('/api/companion/visitors/search', query, undefined, 30000),
  visitorAppearances: (query: {
    uid?: string
    sec_uid?: string
    user_key?: string
    target_id?: string
    year?: number
    scope?: VisitorScope
    limit?: number
    offset?: number
  }) => get<VisitorAppearancesResponse>('/api/companion/visitors/appearances', query, undefined, 30000),
}
