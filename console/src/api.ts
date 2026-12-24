export type OperatorProfile = { id: string; kind: 'operator'; roles: string[] }
export type PgEndpoint = { host: string; port: number; database: string; username: string }
export type HttpEndpoint = { scheme: string; host: string; port: number; base_path: string }
export type SqliteEndpoint = { path: string }
export type KeyValueEndpoint = { host: string; port: number }
export type ElasticsearchEndpoint = { host: string; port: number; username?: string | null }
export type Connection = { id: string; name: string; kind: string; endpoint: PgEndpoint | HttpEndpoint | SqliteEndpoint | KeyValueEndpoint | ElasticsearchEndpoint; revoked: boolean; test_target: boolean; restricted: boolean; tags: string[]; notes: string; structure_allowed: boolean; calls: number; calls_only: boolean }
export type PgTemplate = { table: string; columns: string[]; aliases?: Record<string, string>; parameters: { name: string; column: string; kind: string; min?: number | null; max?: number | null; max_length?: number | null }[]; limit: number; max_runtime_seconds?: number; transform_version?: number; transform?: Record<string, unknown> }
export type HttpTemplate = { method: 'get' | 'post'; path: string; headers: Record<string, string>; parameters: { name: string; kind: string; max_length?: number | null }[]; response_fields: string[]; max_request_bytes: number; max_response_bytes: number; timeout_ms: number; effect: 'read' | 'external_write'; send_idempotency_key: boolean }
export type SqlServerTemplate = { table: string; columns: { name: string; kind: string }[]; parameters: { name: string; column: string; kind: string; max_length?: number | null }[]; limit: number; timeout_ms: number }
export type MongoTemplate = { collection: string; columns: { name: string; kind: string }[]; parameters: { name: string; field: string; kind: string; max_length?: number | null }[]; limit: number; timeout_ms: number; count_by?: { source_field: string; count_field: string; scan_limit: number } | null }
export type KeyValueTemplate = { command: 'get' | 'mget'; key_prefix: string; max_keys: number; max_value_bytes: number; timeout_ms: number }
export type ElasticsearchTemplate = { index: string; fields: { name: string; kind: string }[]; parameters: { name: string; field: string; kind: string; max_length?: number | null }[]; from: number; size: number; timeout_ms: number; terms?: { field: string; key_field: string; count_field: string; size: number; shard_size: number } | null }
export type Template = PgTemplate | HttpTemplate | SqlServerTemplate | MongoTemplate | KeyValueTemplate | ElasticsearchTemplate
export type Operation = { id: string; connection_id: string; name: string; current_revision: number; template: Template }
export type Policy = { rules: unknown[]; result?: Record<string, unknown> }
export type PolicyView = { version: number; policy: Policy }
export type RiskReport = { version: number; capacity: string; scope: string; effect: string; level: string; classified: boolean; reasons: string[]; limitations: string[] }
export type RevisionView = { operation_id: string; connection_id: string; destination: Connection['endpoint']; revision: number; author_id: string | null; created_at: string; template: Template; risk: RiskReport; changed_fields: string[] }
export type SimulationVerdict = { id: string; operation_id: string; revision: number; test_connection_id: string; policy_version: number; outcome: string; inspected_rows: number; sampled_limit: number; predicted_effect: string; risk: RiskReport; unknowns: string[] }
export type RequestView = { id: string; correlation_id: string; connection_id: string; connection_name: string; session_id: string; agent_id: string; agent_name: string; operation_id: string; operation_name: string; revision: number; purpose: string; state: string; decision: string; policy_version: number; created_at: string; deadline_epoch: number; parameters: Record<string, unknown> | null; command: boolean ; agent_risk: string | null; agent_risk_reason: string | null; source: string | null; call: { name: string; title: string; params: Record<string, unknown> } | null; batch: Batch | null }
export type RequestDetail = RequestView & { endpoint: Connection['endpoint']; protected_parameters: string[]; rule_class: string; risk_hint: string; risk: RiskReport; decision_valid_until_epoch: number; agent_approval: Record<string, unknown> | null; comment: string | null; failure: string | null; duration_ms: number | null; pattern_id: string | null }
/** One message or call per row of a result, approved once (crates/heimdall-service/src/batch.rs). */
export type Batch = {
  count: number; first: number; destination: string; template: Record<string, unknown>; preview: Record<string, unknown>[]; answered: number
  source: { request_id: string; connection: string; executed_at: string | null; rows: number }
  checks: { duplicates: number; empty_rows: number; empty_columns: string[]; agent_said_low: boolean; sent_before: string | null }
  outcome: { total: number; confirmed: number; failed: number; uncertain: number; not_sent: number; stopped: string | null; resume_from_row: number | null } | null
}
export type BatchItem = { row: number; command: Record<string, unknown>; status?: string; detail?: string; result?: unknown }
export type BatchPage = { total: number; matching: number; page: number; items: BatchItem[] }
export type Slot = { type: 'integer' | 'number' | 'date' | 'datetime' | 'uuid' | 'text' | 'one_of'; min?: number; max?: number; max_length?: number; values?: string[]; max_items?: number }
export type Pattern = { type: 'template'; command: Record<string, unknown>; slots: Record<string, Slot> } | { type: 'single_table_select'; tables: string[]; max_rows: number; database?: string }
/** A family of commands an agent asked to run without approval each time (crates/heimdall-service/src/patterns.rs). */
export type PatternView = { id: string; connection_id: string; connection_name: string; connection_kind: string; agent_id: string; agent_name: string; state: string; pattern: Pattern; examples: Record<string, unknown>[]; reason: string; agent_risk: string; agent_risk_reason: string; reads_only: boolean; comment: string | null; created_at: string; decided_at: string | null; expires_epoch: number | null; uses: number; last_used_at: string | null }
export type ProgressEvent = { sequence: number; id: string; kind: string; occurred_at: string; outcome: string | null }
export type ResultPage = { version: number; rows: Record<string, unknown>[]; schema: { name: string; value_kind: string }[]; coverage: { kind: string; partial: boolean; truncated: boolean; units: string; emitted_rows: number; stored_rows: number }; next_cursor: string | null; budget: { tokenizer: string; tokens: number; estimated: boolean; bytes: number } }
export type DispatchStatus = { suspended: boolean; generation: number; cancel_requested: number; cancelled_before_dispatch: number }
export type MetricsReport = { samples: { name: string; count: number; p95_ms: number; max_ms: number }[]; wal_bytes: number; sample_limit: number }

/** Public sign-in state: lockout and the optional erase-after-failures threshold. */
export type SignInState = { password_set: boolean; retry_after: number | null; failed_attempts: number; wipe_after: number | null; hint: string | null }

export const signInState = () => fetch('/v1/console/auth', { cache: 'no-store' }).then(response => response.json() as Promise<SignInState>)

export class ApiFailure extends Error {
  status: number
  code: string

  constructor(status: number, code: string) {
    super(code)
    this.status = status
    this.code = code
  }
}

export async function api<T>(token: string, path: string, options: RequestInit = {}): Promise<T> {
  const response = await fetch(path, {
    ...options,
    cache: 'no-store',
    headers: {
      Authorization: `Bearer ${token}`,
      ...(options.body ? { 'Content-Type': 'application/json' } : {}),
      ...options.headers,
    },
  })
  if (!response.ok) {
    const error = await response.json().catch(() => ({})) as { code?: string }
    throw new ApiFailure(response.status, error.code ?? 'unavailable')
  }
  if (response.status === 204 || response.status === 202) return undefined as T
  return response.json() as Promise<T>
}

export const post = <T>(token: string, path: string, body?: unknown) =>
  api<T>(token, path, { method: 'POST', ...(body === undefined ? {} : { body: JSON.stringify(body) }) })

export function requestQuery(filters: { state?: string; connection_id?: string; agent_id?: string; session_id?: string }) {
  const params = new URLSearchParams()
  for (const [key, value] of Object.entries(filters)) if (value) params.set(key, value)
  return `/v1/console/requests${params.size ? `?${params.toString()}` : ''}`
}

export async function followProgress(token: string, id: string, after: number, onEvent: (event: ProgressEvent) => void, signal: AbortSignal) {
  const response = await fetch(`/v1/requests/${encodeURIComponent(id)}/stream?after=${after}`, { headers: { Authorization: `Bearer ${token}` }, cache: 'no-store', signal })
  if (!response.ok || !response.body) throw new ApiFailure(response.status, 'unavailable')
  const reader = response.body.getReader()
  const decoder = new TextDecoder()
  let buffer = ''
  while (!signal.aborted) {
    const { done, value } = await reader.read()
    if (done) return
    buffer += decoder.decode(value, { stream: true })
    let end: number
    while ((end = buffer.indexOf('\n\n')) >= 0) {
      const frame = buffer.slice(0, end)
      buffer = buffer.slice(end + 2)
      const data = frame.split('\n').filter(line => line.startsWith('data:')).map(line => line.slice(5).trim()).join('\n')
      if (data) {
        try { onEvent(JSON.parse(data) as ProgressEvent) } catch { /* heartbeat or malformed frame */ }
      }
    }
  }
}

export type VariableView = { name: string; created_at: string }
export type IdentityRecord = { id: string; kind: string; display_name: string; roles: string[] }
export type IssuedToken = { id: string; identity_id: string; token: string }
