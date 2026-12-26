import { request, type Query } from './client'
import type { CompanionItems } from './companion'
import type { DiagnosticState } from './types'
import { newRequestId } from '../ids'
import type { CaptureQualitySettings, CaptureQualityUpdate, Command, IdleShutdownSettings, Instance, Job, JobDetail, JobLog, OpenFolderResponse, OpenOriginFolderResponse, OriginVolumeGroup, Overview, Page, Receipt, Segment, SegmentGroup, SessionTask, SessionTaskDetail, SimulatorVolumeGroup, SystemInfo, Target, TargetCaptureOverridePatch } from './types'

const get = <T>(path: string, query?: Query) => request<T>('GET', path, { query }).then((r) => r.data)
const id = (value: string) => encodeURIComponent(value)

function write(method: string, path: string, requestId: string, body?: unknown) {
  return request<Receipt>(method, path, { body, headers: { 'Idempotency-Key': requestId }, timeoutMs: 15000 }).then((r) => r.data)
}

export const api = {
  system: () => get<SystemInfo>('/api/system'),
  overview: (q: Query) => get<Overview>('/api/overview', q),
  instances: (q: Query) => get<Page<Instance>>('/api/instances', q),
  idleShutdown: () => get<IdleShutdownSettings>('/api/instances/idle-shutdown'),
  saveIdleShutdown: (body: { enabled: boolean; start_hour: number; end_hour: number; idle_minutes: number }) =>
    request<IdleShutdownSettings>('PUT', '/api/local/instances/idle-shutdown', { body }).then((r) => r.data),
  captureQuality: () => get<CaptureQualitySettings>('/api/simulator/capture-quality'),
  saveCaptureQuality: (body: CaptureQualityUpdate) =>
    request<CaptureQualitySettings>('PUT', '/api/simulator/capture-quality', {
      body,
    }).then((r) => r.data),
  targets: (q: Query) => get<Page<Target>>('/api/targets', q),
  setOrigin: (targetId: string, body: { enabled: boolean; min_tier: number; max_tier: number }) =>
    request<typeof body>('POST', '/api/origin-stream/settings/' + id(targetId), { body }).then(r => r.data),
  jobs: (q: Query) => get<Page<Job>>('/api/jobs', q),
  job: (jobId: string) => get<JobDetail>(`/api/jobs/${id(jobId)}`),
  tasks: (q: Query) => get<Page<SessionTask>>('/api/tasks', q),
  taskDetail: (q: { target_id?: string; session_key?: string; job_id?: string }) =>
    get<SessionTaskDetail>('/api/tasks/detail', q),
  openOriginFolder: (targetId: string, sessionKey: string) =>
    request<OpenOriginFolderResponse>('POST', '/api/tasks/origin-folder', {
      body: { target_id: targetId, session_key: sessionKey },
      timeoutMs: 10000,
    }).then((r) => r.data),
  retryOriginVolume: (targetId: string, sessionKey: string, volumeIndex: number) =>
    request<{ retried: boolean; volume_index: number }>('POST', '/api/origin-stream/volumes/retry', {
      body: { target_id: targetId, session_key: sessionKey, volume_index: volumeIndex },
      timeoutMs: 15000,
    }).then((r) => r.data),
  cleanupOriginVolumeSources: (targetId: string, sessionKey: string, volumeIndex: number) =>
    request<{ cleaned: boolean; already_cleaned: boolean; removed_files: number; volume_index: number }>(
      'POST',
      '/api/local/origin-stream/volumes/cleanup-sources',
      {
        body: { target_id: targetId, session_key: sessionKey, volume_index: volumeIndex },
        timeoutMs: 15000,
      },
    ).then((r) => r.data),
  retryOriginSegment: (targetId: string, sessionKey: string, runSeq: number, partSeq: number) =>
    request<{ retried: boolean; run_seq: number; part_seq: number }>('POST', '/api/origin-stream/segments/retry', {
      body: { target_id: targetId, session_key: sessionKey, run_seq: runSeq, part_seq: partSeq },
      timeoutMs: 15000,
    }).then((r) => r.data),
  cleanupOriginSegment: (targetId: string, sessionKey: string, runSeq: number, partSeq: number) =>
    request<{ cleaned: boolean; already_cleaned: boolean; removed_files: number; run_seq: number; part_seq: number }>(
      'POST',
      '/api/local/origin-stream/segments/cleanup',
      {
        body: { target_id: targetId, session_key: sessionKey, run_seq: runSeq, part_seq: partSeq },
        timeoutMs: 15000,
      },
    ).then((r) => r.data),
  diagnostics: (jobId: string) => get<DiagnosticState>(`/api/jobs/${id(jobId)}/diagnostics`),
  setDiagnostics: (jobId: string, state: DiagnosticState, enabled: boolean) =>
    request<DiagnosticState>('PUT', `/api/jobs/${id(jobId)}/diagnostics`, {
      body: { enabled, run_id: state.run_id, revision: state.revision + 1, request_id: newRequestId() },
    }).then(r => r.data),
  jobLog: (jobId: string, lines: number) => get<JobLog>(`/api/jobs/${id(jobId)}/log`, { lines }),
  segments: (q: Query) => get<Page<Segment>>('/api/segments', q),
  segmentGroups: (q: Query) => get<Page<SegmentGroup>>('/api/segment-groups', q),
  simulatorVolumes: (q: Query) => get<Page<SimulatorVolumeGroup>>('/api/simulator-volumes', q),
  openSimulatorVolumeFolder: (targetId: string, sessionKey: string, volumeIndex: number) =>
    request<OpenFolderResponse>('POST', `/api/simulator-volumes/${id(targetId)}/${id(sessionKey)}/${volumeIndex}/open-folder`, { timeoutMs: 10000 }).then((r) => r.data),
  recheckSimulatorVolume: (targetId: string, sessionKey: string, volumeIndex: number, version: number | null, requestId: string) =>
    write('POST', `/api/simulator-volumes/${id(targetId)}/${id(sessionKey)}/${volumeIndex}/recheck`, requestId, version === null ? {} : { version }),
  originVolumes: (q: Query) => get<Page<OriginVolumeGroup>>('/api/origin-volumes', q),
  openOriginVolumeFolder: (targetId: string, sessionKey: string, volumeIndex: number) =>
    request<OpenFolderResponse>('POST', `/api/origin-volumes/${id(targetId)}/${id(sessionKey)}/${volumeIndex}/open-folder`, { timeoutMs: 10000 }).then((r) => r.data),
  command: (commandId: string, signal?: AbortSignal) =>
    request<Command>('GET', `/api/commands/${id(commandId)}`, { signal }).then((r) => r.data),

  addTargets: (targets: string[], manualOnly: boolean, requestId: string) =>
    write('POST', '/api/targets', requestId, { targets, manual_only: manualOnly, allow_unconfirmed_identity: false }),
  removeTarget: (targetId: string, requestId: string) => write('DELETE', `/api/targets/${id(targetId)}`, requestId),
  setAutoRecord: (targetId: string, autoRecord: boolean, requestId: string) =>
    write('PATCH', `/api/targets/${id(targetId)}`, requestId, { auto_record: autoRecord }),
  setSimulatorEnabled: (targetId: string, simulatorEnabled: boolean, requestId: string) =>
    write('PATCH', `/api/targets/${id(targetId)}`, requestId, { simulator_enabled: simulatorEnabled }),
  setPriority: (targetId: string, priority: number, requestId: string) =>
    write('PATCH', `/api/targets/${id(targetId)}`, requestId, { priority }),
  setBoundVmindex: (targetId: string, boundVmindex: number | null, interruptCurrent: boolean, requestId: string) =>
    write('PATCH', `/api/targets/${id(targetId)}`, requestId, {
      bound_vmindex: boundVmindex,
      ...(interruptCurrent ? { interrupt_current: true } : {}),
    }),
  setSimulatorCaptureSettings: (targetId: string, patch: TargetCaptureOverridePatch, requestId: string) =>
    write('PATCH', `/api/targets/${id(targetId)}`, requestId, patch),
  setCompanionEnabled: (targetId: string, companionEnabled: boolean, requestId: string) =>
    write('PATCH', `/api/targets/${id(targetId)}`, requestId, { companion_enabled: companionEnabled }),
  setCompanionItems: (targetId: string, override: CompanionItems | null, requestId: string) =>
    write('PATCH', `/api/targets/${id(targetId)}`, requestId, { companion_items_override: override }),
  setInstanceEnabled: (vmindex: number, enabled: boolean, requestId: string) =>
    write('PATCH', `/api/instances/${vmindex}`, requestId, { enabled }),
  setInstanceLoggedIn: (vmindex: number, douyinLoggedIn: boolean, requestId: string) =>
    write('PATCH', `/api/instances/${vmindex}`, requestId, { douyin_logged_in: douyinLoggedIn }),
  record: (targetId: string, requestId: string) => write('POST', `/api/targets/${id(targetId)}/record`, requestId, {}),
  stopTarget: (targetId: string, sessionKey: string, requestId: string) =>
    write('POST', `/api/targets/${id(targetId)}/stop`, requestId, { session_key: sessionKey }),
  stopJob: (jobId: string, requestId: string) => write('POST', `/api/jobs/${id(jobId)}/stop`, requestId, {}),
  retryArchive: (jobId: string, requestId: string) => write('POST', '/api/reconcile', requestId, { job_id: jobId }),
  segmentOperation: (jobId: string, index: number, action: 'recheck' | 'mark-review', version: number, requestId: string) =>
    write('POST', `/api/segments/${id(jobId)}/${index}/${action}`, requestId, { version }),
  openSegmentFolder: (jobId: string, segmentIndex: number) =>
    request<OpenFolderResponse>('POST', `/api/segments/${id(jobId)}/${segmentIndex}/open-folder`, { timeoutMs: 10000 }).then((r) => r.data),
  segmentPath: (jobId: string, segmentIndex: number) =>
    request<{file_path: string}>('GET', `/api/segments/${id(jobId)}/${segmentIndex}/file`).then(r => r.data.file_path),
}
