/**
 * API connections (HTTP, GraphQL, SOAP, gRPC): one address and one way of signing calls in the
 * form, split into the endpoint each kind stores. Mirrors crates/heimdall-connectors/src/api.
 */
import { api, post, type Connection, type Slot } from './api'
import { confirmAction } from './confirm'
import { t } from './i18n'

export const isApi = (kind: string) => ['http', 'graphql', 'soap', 'grpc'].includes(kind)

export type AuthType = 'none' | 'bearer' | 'api_key' | 'basic' | 'oauth2' | 'aws' | 'ws_security'
export type Auth = { type: AuthType; [field: string]: string | boolean | undefined }
/** What the form holds. `loose` accepts any certificate, which only gRPC allows. `legacy` is an HTTP
 *  connection from before 1.1, whose token was optional: it stays so until the sign-in changes. */
export type ApiDraft = { url: string; auth: Auth; headers: string; loose: boolean; legacy?: boolean }

export type Param = { name: string; in: 'path' | 'query' | 'header' | 'body' | 'field'; required?: boolean; schema?: Record<string, unknown>; description?: string; value?: unknown }
export type Call = { name: string; title: string; group: string; description: string; reads: boolean; params: Param[]; template: Record<string, unknown> }
export type Mode = 'ask' | 'allow' | 'block'
export type CallView = Call & { mode: Mode; limits: Record<string, Slot>; uses: number; last_used_at: string | null }
export type CallList = { calls: CallView[]; calls_only: boolean; source: string | null }
export type Found = { title: string; calls: Call[]; address: string | null; auth: Auth | null; secret: string | null; schema: string | null; source: string | null; notes: string[] }
export type Comparison = { new: string[]; changed: string[]; same: string[]; removed: string[] }
export type ImportAnswer = { error?: string; found?: Found; comparison?: Comparison }

export const authNames: Record<AuthType, string> = {
  none: t('No sign-in'), bearer: t('Bearer token'), api_key: t('API key'), basic: t('User and password'),
  oauth2: t('OAuth 2.0 (client credentials)'), aws: t('AWS signature'), ws_security: t('WS-Security (user in the envelope)'),
}
export const authTypes: Record<string, AuthType[]> = {
  http: ['none', 'api_key', 'bearer', 'basic', 'oauth2', 'aws'],
  graphql: ['none', 'api_key', 'bearer', 'basic', 'oauth2', 'aws'],
  soap: ['none', 'basic', 'ws_security', 'api_key', 'bearer', 'oauth2'],
  grpc: ['none', 'bearer', 'api_key', 'basic', 'oauth2'],
}
/** What the vault keeps for each one; none when nothing is needed. */
export const secretNames: Partial<Record<AuthType, string>> = {
  bearer: t('Token'), api_key: t('API key'), basic: t('Password'), oauth2: t('Client secret'), aws: t('Secret access key'), ws_security: t('Password'),
}
export const blankAuth = (type: AuthType): Auth => type === 'api_key' ? { type, name: 'X-API-Key', in: 'header', prefix: '' }
  : type === 'basic' ? { type, username: '' }
    : type === 'oauth2' ? { type, token_url: '', client_id: '', scope: '', audience: '', credentials_in_body: false }
      : type === 'aws' ? { type, access_key_id: '', region: 'us-east-1', service: 'execute-api' }
        : type === 'ws_security' ? { type, username: '', digest: false } : { type }

const examples: Record<string, string> = { http: 'https://api.example.com/v1', graphql: 'https://api.example.com/graphql', soap: 'https://example.com/service.asmx', grpc: 'https://grpc.example.com' }
export const example = (kind: string) => examples[kind]

const local = (host: string) => /^(localhost|\[?::1\]?|\d+(\.\d+){3}|[^.]+)$/.test(host)

/** The address somebody typed or pasted; `null` until it makes sense. */
export function parseUrl(text: string): URL | null {
  const raw = text.trim()
  if (!raw) return null
  const full = /^grpcs:\/\//.test(raw) ? raw.replace('grpcs', 'https') : /^grpc:\/\//.test(raw) ? raw.replace('grpc', 'http')
    : raw.includes('://') ? raw : `${local(raw.split(/[/?]/)[0].replace(/:\d+$/, '')) ? 'http' : 'https'}://${raw}`
  try {
    const url = new URL(full)
    return ['http:', 'https:'].includes(url.protocol) && url.hostname ? url : null
  } catch { return null }
}

const clean = (auth: Auth) => Object.fromEntries(Object.entries(auth).filter(([, value]) => value !== '' && value !== undefined))

export function headerLines(text: string): Record<string, string> | null {
  const lines = text.split('\n').map(line => line.trim()).filter(Boolean).map(line => { const at = line.indexOf(':'); return [line.slice(0, at).trim(), line.slice(at + 1).trim()] })
  return lines.length ? Object.fromEntries(lines) : null
}

/** The endpoint as the gateway stores it, or `null` while the address is incomplete. */
export function endpointFrom(kind: string, draft: ApiDraft) {
  const url = parseUrl(draft.url)
  if (!url) return null
  const secure = url.protocol === 'https:'
  const base = { host: url.hostname.replace(/^\[|\]$/g, ''), port: Number(url.port) || (secure ? 443 : 80), auth: draft.legacy ? null : clean(draft.auth), headers: headerLines(draft.headers) }
  if (kind === 'http') return { ...base, scheme: secure ? 'https' : 'http', base_path: url.pathname }
  if (kind === 'grpc') return { ...base, tls: secure ? (draft.loose ? 'require' : 'verify') : null }
  return { ...base, https: secure, path: url.pathname }
}

export function addressOf(kind: string, endpoint: Connection['endpoint']) {
  const value = endpoint as Record<string, unknown>
  const secure = kind === 'http' ? value.scheme === 'https' : kind === 'grpc' ? Boolean(value.tls) : value.https === true
  const host = String(value.host).includes(':') ? `[${value.host}]` : value.host
  const port = value.port === (secure ? 443 : 80) ? '' : `:${value.port}`
  const path = kind === 'grpc' ? '' : String(value.base_path ?? value.path ?? '')
  return `${secure ? 'https' : 'http'}://${host}${port}${path === '/' ? '' : path}`
}

/** A saved connection back in the form, including the ones from before 1.1. */
export function draftOf(kind: string, endpoint: Connection['endpoint']): ApiDraft {
  const value = endpoint as Record<string, unknown>
  const saved = value.auth as Auth | undefined
  const auth: Auth = saved ? { ...blankAuth(saved.type), ...saved }
    : kind === 'http' || value.bearer === true ? { type: 'bearer' }
      : value.username ? { type: 'basic', username: String(value.username) } : { type: 'none' }
  const headers = Object.entries((value.headers ?? {}) as Record<string, string>).map(([name, text]) => `${name}: ${text}`).join('\n')
  return { url: addressOf(kind, endpoint), auth, headers, loose: value.tls === 'require', legacy: !saved && kind === 'http' }
}

/** Method and path, operation, or service method: what tells one call from another. */
export const target = (call: Call) => {
  const { method, path, field, action, element } = call.template as Record<string, string | undefined>
  return path ? `${method} ${path}` : field ? `${call.group} ${field}` : method ?? action ?? element ?? ''
}

export type Source = { url?: string; text?: string; files?: [string, string][] }

/**
 * What a documentation fills in the form. An address typed by hand on another server stays, since
 * documentation often names production while the operator wants staging: that one is only offered.
 */
export function applyFound(draft: ApiDraft, found: Found): { draft: ApiDraft; other: string } {
  const typed = parseUrl(draft.url)
  const theirs = found.address ? parseUrl(found.address) : null
  const take = theirs && (!typed || typed.origin === theirs.origin || typed.href === parseUrl(found.source ?? '')?.href)
  const auth = found.auth && draft.auth.type === 'none' ? { ...blankAuth(found.auth.type), ...found.auth } as Auth : draft.auth
  return { draft: { ...draft, url: take ? found.address! : draft.url, auth }, other: theirs && !take ? found.address! : '' }
}

export const importCalls = (token: string, body: { kind: string; endpoint?: unknown; password?: string; connection_id?: string; source: Source }) =>
  post<ImportAnswer>(token, '/v1/connections/import', body)

export const saveCalls = (token: string, id: string, body: { calls: Call[]; remove?: string[]; source?: string | null; schema?: string | null }) =>
  api<CallList>(token, `/v1/connections/${id}/calls`, { method: 'PUT', body: JSON.stringify(body) })

export const limitText = (limits: Record<string, Slot>) => Object.entries(limits).map(([path, slot]) => slot.type === 'one_of' ? t('{name}: {values}', { name: path, values: (slot.values ?? []).join(', ') })
  : slot.min !== undefined && slot.max !== undefined ? t('{name} from {min} to {max}', { name: path, min: slot.min, max: slot.max })
    : slot.max !== undefined ? t('{name} up to {max}', { name: path, max: slot.max }) : t('{name} from {min} up', { name: path, min: slot.min ?? 0 })).join(' · ')

/** What "always" means for a call: it covers every value and every agent, so it is said first. */
export const confirmAlways = (row: { call: { name: string; title: string } | null; connection_name: string }) => confirmAction({
  tone: 'caution', title: t('Always allow this call?'), action: t('Always allow'),
  body: t('It will run with any values, for every agent that can use this connection. To set limits, open Connections, then Calls.'),
  target: { name: row.call?.title || row.call?.name || '', detail: row.connection_name },
})
