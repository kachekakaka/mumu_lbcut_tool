// 字段与枚举以后端方案第 6 节为唯一契约；状态类字段保持 string，未知值由界面原样显示。

import type { CompanionItems } from './companion'

export interface Page<T> {
  items: T[]
  total: number
  limit: number
  offset: number
  generated_at: number
}

export interface SystemInfo {
  scheduler_running: boolean
  discovered_instance_count: number | null
  mumu_mode?: 'ready' | 'bypass_only'
  mumu_status_detail?: string
  query_pool_throttled?: boolean
  query_pool_stuck_count?: number
  service_state: string
  last_tick_at: number | null
  server_time: number
  upload_retry_available?: boolean
  companion_credential_state?: 'unconfigured' | 'valid' | 'invalid'
  service_version: string
  api_version: number
  statistics_timezone: string
  frontend_available: boolean
}

export interface Reason {
  code: string
  detail: string | null
}

export interface Alert {
  type: string
  object_type: string
  target_id: string | null
  session_key?: string | null
  job_id: string | null
  segment_index: number | null
  nickname: string | null
  target_raw: string | null
  reason: Reason | null
  attempts: number | null
  retry_at: number | null
  timestamp: number
}

export interface Overview {
  instance_counts: Record<string, number>
  job_counts: Record<string, number>
  recording_count: number
  pending_count: number
  today_finished_segments: number
  statistics_timezone: string
  generated_at: number
  mumu_mode?: 'ready' | 'bypass_only'
  mumu_status_detail?: string
  query_pool_throttled?: boolean
  query_pool_stuck_count?: number
  companion_credential_state?: 'unconfigured' | 'valid' | 'invalid'
  alerts: Page<Alert>
}

export type CaptureResolution = '720p' | '1080p'
export type CaptureQuality = CaptureResolution

export interface IdleShutdownSettings {
  enabled: boolean
  start_hour: number
  end_hour: number
  idle_minutes: number
  local_editable: boolean
  isolated_test_disabled: boolean
}

export interface CaptureQualitySettings {
  default_resolution: CaptureResolution
  default_bitrate: string
  default_max_fps: number
  resolution_presets: Record<CaptureResolution, number>
  bitrate_presets: string[]
  fps_presets: number[]
}

export interface CaptureQualityUpdate {
  default_resolution: CaptureResolution
  default_bitrate: string
  default_max_fps: number
}

export interface TargetCaptureOverridePatch {
  simulator_resolution_override?: CaptureResolution | null
  simulator_bitrate_override?: string | null
  simulator_fps_override?: number | null
}

export interface Instance {
  vmindex: number
  name: string
  status: string
  enabled: boolean
  douyin_logged_in?: boolean
  login_expired_at?: number | null
  login_expired_reason?: Reason | null
  job_id: string | null
  reason: Reason | null
  updated_at: number
  target_id: string | null
  nickname: string | null
}

export interface Target {
  id: string
  raw: string
  nickname: string | null
  created_at: number
  updated_at: number
  trusted_status: string
  observed_status: string
  observed_at: number | null
  confirmed_at: number | null
  auto_record: boolean
  simulator_enabled?: boolean
  priority?: number
  bound_vmindex?: number | null
  bound_instance_name?: string | null
  bound_instance_status?: string | null
  simulator_resolution_override?: CaptureResolution | null
  effective_simulator_resolution?: CaptureResolution
  simulator_bitrate_override?: string | null
  effective_simulator_bitrate?: string
  simulator_fps_override?: number | null
  effective_simulator_fps?: number
  companion_enabled?: boolean
  companion_state?: string | null
  companion_items_override?: CompanionItems | null
  effective_companion_items?: CompanionItems
  companion_needs_login?: boolean
  origin_stream_enabled?: boolean
  origin_stream_min_tier?: number
  origin_stream_max_tier?: number
  origin_stream?: {
    state: string
    actual_label: string | null
    actual_resolution: string | null
    volume_count: number
    reconnect_count: number
    estimated_gap_sec: number
  } | null
  room_id: string | null
  anchor_uid: string | null
  session_key: string | null
  recording_intent: boolean
  suppressed: boolean
  needs_fix_reason: Reason | null
  note: string | null
  attempts: number
  retry_at: number
  is_retrying: boolean
  last_failure_reason: Reason | null
  active_job_id: string | null
  active_job_status: string | null
  active_job_vmindex?: number | null
  active_job_error_reason?: Reason | null
}

export interface Job {
  window_check_pending?: boolean
  wait_reason?: string | null
  wait_sec?: number
  wait_detail?: string | null
  id: string
  target_id: string
  nickname: string | null
  target_raw: string | null
  vmindex: number | null
  status: string
  created_at: number
  started_at: number | null
  recording_started_at: number | null
  ended_at: number | null
  exit_code: number | null
  stop_reason: Reason | null
  error_reason: Reason | null
  recovery_context: {
    trigger: Reason | null
    last_failure: Reason | null
    outcome: 'recovering' | 'recovered' | 'failed' | 'cancelled'
    gap_sec?: number | null
    gap_estimated?: boolean
  } | null
  elapsed_sec: number | null
  fps: number | null
  room_identity_status: string | null
  room_identity_checked_at: number | null
  room_identity_confirmed_at: number | null
  room_identity_age_sec: number | null
  room_identity_stale: boolean | null
  room_identity_reason: string | null
  heartbeat_at: number | null
  finished_segment_count: number
  aborted_segment_count: number
  reconcile_requested: boolean
  archive_problem?: string | null
}

export interface JobEvent {
  review_directory?: string | null
  event_id: string | null
  event: string
  timestamp: number | null
  received_at: number
  action: string | null
  reason: Reason | null
  phase: string | null
  attempt: number | null
}

export interface CompanionSummary {
  enabled: boolean
  state: string
  room_id: string | null
  message_count: number
  thousand_updated_at: number | null
  thousand_changes: number
  audience34_updated_at: number | null
  audience34_changes: number
  gap_count: number
  directory: string | null
  last_error: Reason | null
}

export interface JobDetail extends Job {
  session_key?: string | null
  automatic_retry?: { due: number; alert: boolean } | null
  account_expired?: boolean
  instance_wait?: { requested: number; acquired: number | null; first_media: number | null; seconds: number | null }
  posting_decision?: string | null
  file_progress?: { pending: number; oldest: number | null; work_bytes: number | null; free_bytes: number | null; cleanup: number }
  recent_events: JobEvent[]
  diagnostics?: DiagnosticSnapshot | null
  companion?: CompanionSummary | null
}

export interface DiagnosticSnapshot {
  enabled: boolean
  revision: number
  problem: string
  dropped: Record<string, number>
}
export interface DiagnosticState extends DiagnosticSnapshot { run_id: string }

export interface QualityFlag {
  triggered_at?: number | null
  position_kind?: 'media' | 'start' | 'trigger' | 'continued' | 'unknown'
  offset_sec?: number | null
  flag: string | null
  suspected_start_time: number | null
  source_job_id?: string | null
  source_segment_index?: number | null
}

export interface MediaProblem {
  kind?: string
  stage: string
  code?: number | null
  detail: string
  at?: number
  reap?: { exited: boolean; errors: string[] } | null
}
export interface SegmentVerification {
  has_audio?: boolean | null
  bounds?: Record<string, number[]> | null
  warnings?: string[]
  audio_action?: string | null
  preserve_reason?: string | null
  needs_attention?: boolean
  identity_resolved?: boolean
  session_eligible?: boolean
  single_eligible?: boolean
  recheck_reason?: string | null
  state: string
  label: string
  origin: string
  source: string
  version: number
  actions: ('recheck' | 'mark-review')[]
  attempt: number
  attempted_at?: number | null
  next_at?: number | null
  unavailable?: string | null
  detail?: string | null
  original_reason?: string | null
  first?: MediaProblem | null
  latest?: MediaProblem | null
  cleanup?: MediaProblem | null
  previous_cleanup?: MediaProblem | null
  trace: { stage: string; elapsed: number; limit: number }[]
}

export interface Segment {
  verification?: SegmentVerification | null
  interruption_reason?: Reason | null
  playable_duration_sec?: number | null
  playback_state?: 'verified' | 'pending' | 'failed' | 'changed' | 'missing' | 'conflict' | null
  playback_error?: string | null
  retry_failure?: Reason | null
  resumed_index?: number | null
  file_hint?: string | null
  job_id: string
  target_id: string
  nickname: string | null
  target_raw: string | null
  segment_index: number
  status: string
  file_path: string | null
  duration_sec: number | null
  file_size_mb: number | null
  is_final: boolean
  saved_offline_tail: boolean
  reason: Reason | null
  created_at: number
  started_at: number | null
  ended_at: number | null
  updated_at: number
  quality_flags: QualityFlag[]
}

export interface SegmentGroup {
  job_id: string
  status: string
  started_at: number | null
  target_id: string
  nickname: string | null
  target_raw: string | null
  segment_count?: number
  finished_count?: number
  aborted_count?: number
  has_quality_flags?: boolean
  segments: Segment[]
}

export interface TaskSimulatorSummary {
  latest_job: Job
  attempt_count: number
  finished_segment_count: number
  aborted_segment_count: number
  has_archive_problem?: boolean
  has_failed_attempt?: boolean
  account_expired?: boolean
  merge_state?: string | null
  merge_due_at?: number | null
  staged_segment_count?: number
  staged_review_count?: number
  published_volumes?: number
  pending_volumes?: number
  review_volumes?: number
  degraded_volumes?: number
  cleanup_warning_volumes?: number
}

export interface SimulatorVolumeSource {
  job_id: string
  segment_index: number
  status: string
  started_at: number | null
  ended_at: number | null
  duration_sec: number | null
  media_offset: number
  is_standard_mp4?: boolean
  preserve_reason?: string | null
  audio_action?: string | null
  warnings?: string[]
  reason?: string | null
}

export interface SimulatorVolume {
  volume_index: number
  batch_seq: number
  kind: 'normal' | 'aborted' | 'review' | string
  state: string
  file_name: string
  file_path: string
  size_bytes: number | null
  duration_sec: number | null
  has_audio: boolean | null
  contains_interrupted: boolean
  degraded_from_merge: boolean
  source_count: number
  sources_cleaned: boolean
  io_attempts: number
  retry_at: number | null
  error_code: string | null
  error_detail: string | null
  error: Reason | null
  published_at: number | null
  cleanup_warning: boolean
  quality_flags: QualityFlag[]
  source_segments: SimulatorVolumeSource[]
  can_upload: boolean
  can_play: boolean
  can_recheck: boolean
  recheck_job_id?: string | null
  recheck_segment_index?: number | null
  recheck_version?: number | null
  recheck_reason?: string | null
}

export interface SimulatorVolumeGroup {
  target_id: string
  session_key: string
  room_id: string | null
  nickname: string | null
  target_raw: string | null
  started_at: number | null
  updated_at: number
  merge_state: string
  merge_due_at?: number | null
  job_ids: string[]
  latest_job_id?: string | null
  latest_job_status?: string | null
  volume_count: number
  published_count: number
  review_count: number
  degraded_count: number
  pending_volume_count: number
  staged_count: number
  staged_review_count: number
  active_segment_count: number
  has_quality_flags: boolean
  volumes: SimulatorVolume[]
  staged_segments: Segment[]
}

export interface TaskOriginSummary {
  state: string
  actual_label: string | null
  actual_resolution: string | null
  reconnect_count: number
  estimated_gap_sec: number
  hls_missing_segments: number
  published_volumes: number
  pending_volumes: number
  failed_volumes: number
  cleanup_warning_volumes: number
  cleanup_retry_volumes: number
  permanent_error: Reason | null
  last_error: Reason | null
  directory: string | null
  updated_at: number
}

export interface TaskCompanionSummary {
  state: string
  room_id: string | null
  message_count: number
  thousand_updated_at: number | null
  thousand_changes: number
  audience34_updated_at: number | null
  audience34_changes: number
  gap_count: number
  last_error: Reason | null
  directory: string | null
  updated_at: number
}

export interface SessionTask {
  target_id: string
  session_key: string
  nickname: string | null
  target_raw: string | null
  room_id: string | null
  started_at: number
  updated_at: number
  ended_at: number | null
  active: boolean
  overall_status: string
  has_issue: boolean
  issue_summary: string | null
  can_stop: boolean
  simulator: TaskSimulatorSummary | null
  origin: TaskOriginSummary | null
  companion: TaskCompanionSummary | null
}

export interface OriginVolume {
  volume_index: number
  state: string
  file_name: string
  file_path: string
  size_bytes: number | null
  duration_sec: number | null
  has_audio: boolean | null
  actual_label: string | null
  source_count: number
  sources_cleaned: boolean
  io_attempts: number
  retry_at: number | null
  error_code: string | null
  error_detail: string | null
  error: Reason | null
  published_at: number | null
  cleanup_warning: boolean
  can_retry?: boolean
  can_cleanup?: boolean
}

export interface OriginFailedSegment {
  run_seq: number
  part_seq: number
  protocol: string
  file_name: string
  size_bytes: number
  state: string
  error: Reason | null
  can_retry: boolean
  can_cleanup: boolean
}

export interface OriginVolumeGroup {
  target_id: string
  session_key: string
  room_id: string | null
  nickname: string | null
  target_raw: string | null
  started_at: number | null
  updated_at: number
  session_state: string
  actual_label: string | null
  actual_resolution: string | null
  directory: string | null
  volume_count: number
  published_count: number
  failed_count: number
  volumes: OriginVolume[]
}

export interface TaskOriginDetail extends TaskOriginSummary {
  target_min_tier: number
  target_max_tier: number
  actual_tier: number | null
  disk_stopped: boolean
  volumes: OriginVolume[]
  failed_segments?: OriginFailedSegment[]
}

export interface TaskCompanionDetail extends TaskCompanionSummary {
  enabled: boolean
  channel_mode?: string | null
  effective_items?: CompanionItems | null
}

export interface SessionTaskDetail extends SessionTask {
  focus_job_id?: string | null
  simulator_jobs: Job[]
  simulator_volumes?: SimulatorVolume[]
  origin_detail: TaskOriginDetail | null
  companion_detail: TaskCompanionDetail | null
}

export interface OpenOriginFolderResponse {
  status: 'succeeded'
  folder_path: string
  revealed: boolean
}

export interface JobLog {
  job_id: string
  available: boolean
  text: string
  returned_lines: number
  truncated: boolean
  reason: string | null
}

export interface Receipt {
  command_id: string
  status: string
}

export interface Command {
  id: string
  request_id: string
  kind: string
  subject: string
  status: string
  result: Record<string, any> | null
  error_code: string | null
  message: string | null
  created_at: number
  started_at: number | null
  finished_at: number | null
}

export interface OpenFolderResponse {
  /** 仅表示文件管理器启动请求已发出，不保证桌面已展示。 */
  status: 'succeeded'
  file_path: string
  folder_path: string
  /** true 为文件定位请求，false 为父目录打开请求；不是桌面选中回执。 */
  revealed: boolean
}
