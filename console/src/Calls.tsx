import { useEffect, useRef, useState, type ReactNode } from 'react'
import { api, post, type Connection, type Slot } from './api'
import { authNames, authTypes, blankAuth, example, importCalls, limitText, saveCalls, secretNames, target, type ApiDraft, type AuthType, type Call, type CallList, type CallView, type Comparison, type Found, type ImportAnswer, type Mode, type Source } from './apis'
import { confirmAction } from './confirm'
import { commandText } from './commands'
import { relative } from './format'
import { CommandView, Parameters } from './ui'
import { t } from './i18n'

/** Places to read calls from besides the address: a pasted text or files. */
function OtherSources({ kind, busy, read }: { kind: string; busy: boolean; read: (source: Source) => void }) {
  const [pasting, setPasting] = useState(false)
  const [text, setText] = useState('')
  const file = useRef<HTMLInputElement>(null)
  const choose = async (files: FileList | null) => {
    if (files?.length) read({ files: await Promise.all([...files].map(async item => [item.webkitRelativePath || item.name, await item.text()] as [string, string])) })
    if (file.current) file.current.value = ''
  }
  const hint = {
    http: 'curl https://api.example.com/v1/orders -H "X-Api-Key: …"\n\nGET /orders/{id}\nGET /orders?status={status} # List orders',
    graphql: 'query GetOrder($id: ID!) { order(id: $id) { id total } }', soap: '<wsdl:definitions …>', grpc: 'syntax = "proto3";\nservice Orders { rpc GetOrder(…) returns (…); }',
  }[kind]
  return <div className="other-sources">
    <span className="muted">{t('or')}</span>
    <button type="button" className="button ghost small" onClick={() => file.current?.click()} disabled={busy}>{kind === 'http' ? t('Choose a file (OpenAPI or Postman)') : kind === 'grpc' ? t('Choose .proto files') : kind === 'soap' ? t('Choose WSDL and XSD files') : t('Choose a file')}</button>
    <button type="button" className="button ghost small" onClick={() => setPasting(!pasting)}>{kind === 'http' ? t('Paste a cURL or write the calls') : t('Paste the text')}</button>
    <input ref={file} hidden type="file" multiple={kind !== 'http' && kind !== 'graphql'} onChange={event => void choose(event.target.files)} />
    {pasting && <div className="paste-box"><textarea className="code" rows={6} spellCheck={false} aria-label={t('Documentation text')} placeholder={hint} value={text} onChange={event => setText(event.target.value)} />
      <button type="button" className="button small" disabled={busy || !text.trim()} onClick={() => read({ text })}>{busy ? t('Reading…') : t('Read calls')}</button></div>}
  </div>
}

const matches = (call: Call, search: string) => search.toLowerCase().split(/\s+/).every(word => `${call.name} ${call.title} ${call.group} ${target(call)}`.toLowerCase().includes(word))
const grouped = <T extends Call>(calls: T[]) => { const groups = new Map<string, T[]>(); calls.forEach(call => groups.set(call.group, [...groups.get(call.group) ?? [], call])); return [...groups] }

/** The calls a documentation has, to choose from. */
export function CallPicker({ found, chosen, setChosen, comparison }: { found: Found; chosen: Set<string>; setChosen: (next: Set<string>) => void; comparison?: Comparison }) {
  const [search, setSearch] = useState('')
  const shown = found.calls.filter(call => matches(call, search))
  const all = shown.length > 0 && shown.every(call => chosen.has(call.name))
  const toggle = (names: string[], on: boolean) => { const next = new Set(chosen); names.forEach(name => on ? next.add(name) : next.delete(name)); setChosen(next) }
  const status = (name: string) => comparison?.new.includes(name) ? <span className="pill pill-allow">{t('new')}</span> : comparison?.changed.includes(name) ? <span className="pill pill-wait">{t('changed')}</span> : null
  return <div className="call-picker">
    <div className="call-picker-head"><strong>{found.title ? t('{title}: {count} calls found', { title: found.title, count: found.calls.length }) : t('{count} calls found', { count: found.calls.length })}</strong><span className="muted">{t('{count} chosen', { count: chosen.size })}</span></div>
    {found.calls.length > 8 && <input type="search" className="search" placeholder={t('Search calls')} aria-label={t('Search calls')} value={search} onChange={event => setSearch(event.target.value)} />}
    <label className="check"><input type="checkbox" checked={all} onChange={event => toggle(shown.map(call => call.name), event.target.checked)} />{search ? t('All the ones shown') : t('All calls')}</label>
    <div className="call-picker-list">{grouped(shown).map(([group, calls]) => <section key={group}>{group && <h4>{group}</h4>}{calls.map(call => <label key={call.name} className="check"><input type="checkbox" checked={chosen.has(call.name)} onChange={event => toggle([call.name], event.target.checked)} /><span>{call.title || call.name} {status(call.name)}<small><code>{target(call)}</code></small></span></label>)}</section>)}</div>
    {found.notes.length > 0 && <ul className="notes">{found.notes.map((note, index) => <li key={index}>{note}</li>)}</ul>}
  </div>
}

/** Address, documentation and sign-in of an API connection. */
export function ApiFields({ kind, draft, change, secret, setSecret, secretHint, secretOptional, reading, read, error, children }: { kind: string; draft: ApiDraft; change: (draft: ApiDraft) => void; secret: string; setSecret: (secret: string) => void; secretHint: string; secretOptional: boolean; reading: boolean; read?: (source: Source) => void; error: string; children?: ReactNode }) {
  const { auth } = draft
  const set = (field: string, value: string | boolean) => change({ ...draft, auth: { ...auth, [field]: value } })
  const line = (field: string, title: string, extra: { optional?: boolean; hint?: string; placeholder?: string; wide?: boolean } = {}) => <label className={`field ${extra.wide ? 'span-2' : ''}`}><span>{title}{extra.optional && <em> {t('optional')}</em>}</span><input required={!extra.optional} placeholder={extra.placeholder} value={String(auth[field] ?? '')} onChange={event => set(field, event.target.value)} />{extra.hint && <small>{extra.hint}</small>}</label>
  const box = (field: string, title: string) => <label className="check span-2"><input type="checkbox" checked={auth[field] === true} onChange={event => set(field, event.target.checked)} /><span>{title}</span></label>
  const docs = { http: t('Paste the address of the API or of its documentation (OpenAPI, Swagger).'), graphql: t('The address that receives the queries. Heimdall reads the calls from the API itself.'), soap: t('The address of the service or of its WSDL.'), grpc: t('Heimdall asks the server for its methods (reflection). Without that, choose the .proto files.') }[kind]
  return <>
    <div className="field"><label htmlFor="api-url">{t('Address')}</label>
      <div className="input-row"><input id="api-url" required placeholder={example(kind)} value={draft.url} onChange={event => change({ ...draft, url: event.target.value })} />{read && <button type="button" className="button" disabled={reading || !draft.url.trim()} onClick={() => read({ url: draft.url.trim() })}>{reading ? t('Reading…') : t('Read calls')}</button>}</div>
      {read && <small>{docs}</small>}
    </div>
    {read && <OtherSources kind={kind} busy={reading} read={read} />}
    {error && <div role="alert" className="test-fail"><strong>{t('Could not read the calls')}</strong><pre>{error}</pre></div>}
    {children}
    <div className="grid-2">
      <label className="field span-2"><span>{t('Sign-in')}</span><select value={auth.type} onChange={event => { change({ ...draft, legacy: false, auth: blankAuth(event.target.value as AuthType) }); setSecret('') }}>{authTypes[kind].map(type => <option key={type} value={type}>{authNames[type]}</option>)}</select></label>
      {auth.type === 'api_key' && <>
        {line('name', kind === 'grpc' ? t('Metadata name') : t('Name'), { placeholder: 'X-API-Key' })}
        {kind !== 'grpc' && <label className="field"><span>{t('Goes in')}</span><select value={String(auth.in)} onChange={event => set('in', event.target.value)}><option value="header">{t('a header')}</option><option value="query">{t('the address (?name=key)')}</option></select></label>}
      </>}
      {(auth.type === 'basic' || auth.type === 'ws_security') && line('username', t('User'))}
      {auth.type === 'oauth2' && <>{line('token_url', t('Token address'), { placeholder: 'https://login.example.com/oauth/token', wide: true })}{line('client_id', 'Client ID')}</>}
      {auth.type === 'aws' && <>{line('access_key_id', 'Access key ID')}{line('region', t('Region'))}{line('service', t('Service'), { hint: t('execute-api for API Gateway, appsync, es…') })}</>}
      {secretNames[auth.type] && <label className="field"><span>{secretNames[auth.type]}{secretOptional && <em> {t('optional')}</em>}</span><input required={!secretOptional} type="password" autoComplete="new-password" placeholder={secretOptional ? '••••••••' : undefined} value={secret} onChange={event => setSecret(event.target.value)} /><small>{secretHint}</small></label>}
      {auth.type === 'oauth2' && line('scope', t('Scope'), { optional: true })}
    </div>
    <details className="advanced"><summary>{t('Advanced options')}</summary><div className="grid-2">
      {auth.type === 'api_key' && line('prefix', t('Text before the key'), { optional: true, hint: t('For example: Token, for “Authorization: Token abc”.') })}
      {auth.type === 'oauth2' && <>{line('audience', t('Audience'), { optional: true })}{box('credentials_in_body', t('Send the client ID and secret in the body instead of a Basic header'))}</>}
      {auth.type === 'ws_security' && box('digest', t('Send the password as a digest (PasswordDigest)'))}
      {kind === 'grpc' && <label className="check span-2"><input type="checkbox" checked={draft.loose} onChange={event => change({ ...draft, loose: event.target.checked })} /><span>{t('Accept any TLS certificate')}<small>{t('For servers with a certificate of their own.')}</small></span></label>}
      <label className="field span-2"><span>{kind === 'grpc' ? t('Metadata sent with every call') : t('Headers sent with every call')}<em> {t('optional')}</em></span><textarea className="code" rows={2} spellCheck={false} placeholder="X-Tenant: 42" value={draft.headers} onChange={event => change({ ...draft, headers: event.target.value })} /><small>{t('One per line. Agents can see these; the secret goes in the sign-in above.')}</small></label>
    </div></details>
  </>
}

// --- The list of a saved connection ------------------------------------------------------------

const modeNames: Record<Mode, string> = { ask: t('Ask'), allow: t('Always allow'), block: t('Block') }

/** What may be limited: the parameters, and the plain fields of a JSON body. */
function limitable(call: Call) {
  const plain = (schema: Record<string, unknown> | undefined) => !['object', 'array'].includes(String(schema?.type ?? 'string'))
  return call.params.flatMap(param => {
    if (plain(param.schema)) return [{ path: param.name, type: String(param.schema?.type ?? '') }]
    const fields = (param.schema?.properties ?? {}) as Record<string, Record<string, unknown>>
    return Object.entries(fields).filter(([, schema]) => plain(schema)).map(([name, schema]) => ({ path: `${param.name}.${name}`, type: String(schema.type ?? '') }))
  })
}

type Limit = { path: string; kind: 'range' | 'values'; min: string; max: string; values: string }
const toLimit = ([path, slot]: [string, Slot]): Limit => slot.type === 'one_of' ? { path, kind: 'values', min: '', max: '', values: (slot.values ?? []).join(', ') } : { path, kind: 'range', min: String(slot.min ?? ''), max: String(slot.max ?? ''), values: '' }
const toSlot = (limit: Limit): Slot => limit.kind === 'values' ? { type: 'one_of', values: limit.values.split(',').map(value => value.trim()).filter(Boolean) }
  : { type: 'number', ...(limit.min !== '' && { min: Number(limit.min) }), ...(limit.max !== '' && { max: Number(limit.max) }) }
function Limits({ call, save, busy }: { call: CallView; save: (limits: Record<string, Slot>) => void; busy: boolean }) {
  const [rows, setRows] = useState<Limit[]>(() => Object.entries(call.limits).map(toLimit))
  const options = limitable(call)
  const edit = (index: number, change: Partial<Limit>) => setRows(rows.map((row, at) => at === index ? { ...row, ...change } : row))
  const free = options.filter(option => !rows.some(row => row.path === option.path))
  if (!options.length) return null
  return <form className="limits" onSubmit={event => { event.preventDefault(); save(Object.fromEntries(rows.map(row => [row.path, toSlot(row)]))) }}>
    <p className="muted">{t('Runs without asking only inside these limits. Outside them, or when the agent leaves the value out, it asks you.')}</p>
    {rows.map((row, index) => <div key={row.path} className="limit">
      <code>{row.path}</code>
      <select aria-label={t('Kind of limit')} value={row.kind} onChange={event => edit(index, { kind: event.target.value as Limit['kind'] })}><option value="range">{t('number between')}</option><option value="values">{t('one of these')}</option></select>
      {row.kind === 'range' ? <><input type="number" step="1" aria-label={t('Minimum')} placeholder={t('minimum')} value={row.min} onChange={event => edit(index, { min: event.target.value })} /><input type="number" step="1" required={row.min === ''} aria-label={t('Maximum')} placeholder={t('maximum')} value={row.max} onChange={event => edit(index, { max: event.target.value })} /></>
        : <input required className="wide" aria-label={t('Values, separated by commas')} placeholder={t('Values, separated by commas')} value={row.values} onChange={event => edit(index, { values: event.target.value })} />}
      <button type="button" className="button ghost small" onClick={() => setRows(rows.filter((_, at) => at !== index))}>{t('Remove')}</button>
    </div>)}
    <div className="actions">
      {free.length > 0 && <select aria-label={t('Limit a parameter')} value="" onChange={event => { const option = options.find(item => item.path === event.target.value); if (option) setRows([...rows, { path: option.path, kind: option.type === 'integer' || option.type === 'number' ? 'range' : 'values', min: '', max: '', values: '' }]) }}><option value="">{t('Limit a parameter…')}</option>{free.map(option => <option key={option.path}>{option.path}</option>)}</select>}
      {rows.length > 0 && <button className="button small primary" disabled={busy}>{t('Save limits')}</button>}
    </div>
  </form>
}

function CallRow({ call, admin, busy, mode, remove }: { call: CallView; admin: boolean; busy: boolean; mode: (mode: Mode, limits?: Record<string, Slot>) => void; remove: () => void }) {
  const [open, setOpen] = useState(false)
  const [limiting, setLimiting] = useState(false)
  const limited = Object.keys(call.limits).length > 0
  // Choosing limits only opens the editor: the call keeps asking until they are saved.
  const choose = (next: string) => { setLimiting(next === 'limits'); if (next === 'limits') setOpen(true); else mode(next as Mode) }
  return <li className={`call mode-${call.mode}`}>
    <div className="call-head">
      <button type="button" className="call-name" aria-expanded={open} onClick={() => setOpen(!open)}><strong>{call.title || call.name}</strong><code>{target(call)}</code>{limited && <small>{limitText(call.limits)}</small>}</button>
      <select aria-label={t('Permission of {name}', { name: call.title || call.name })} disabled={!admin || busy} value={limiting || limited ? 'limits' : call.mode} onChange={event => choose(event.target.value)}><option value="ask">{modeNames.ask}</option><option value="allow">{modeNames.allow}</option>{limitable(call).length > 0 && <option value="limits">{t('Allow within limits')}</option>}<option value="block">{modeNames.block}</option></select>
    </div>
    {open && <div className="call-body">
      {call.description && call.description !== call.title && <p>{call.description}</p>}
      <p className="muted">{t('The agent calls it')} <code>{call.name}</code> · {call.uses ? t('ran without asking {count} times, last {time}', { count: call.uses, time: relative(call.last_used_at ?? '') }) : t('never ran without asking')}</p>
      {call.params.length > 0 && <dl className="params">{call.params.map(param => <div key={param.name}><dt>{param.name}{param.required && ' *'}</dt><dd>{[param.schema?.type, Array.isArray(param.schema?.enum) && (param.schema.enum as unknown[]).slice(0, 12).join(' | '), param.description].filter(Boolean).join(' · ') || t('any value')}</dd></div>)}</dl>}
      {admin && (limiting || limited) && <Limits key={JSON.stringify(call.limits)} call={call} busy={busy} save={limits => { setLimiting(false); mode('allow', limits) }} />}
      {admin && <div className="actions"><button type="button" className="button ghost small" disabled={busy} onClick={remove}>{t('Remove from the list')}</button></div>}
    </div>}
  </li>
}

/** Groups start open only when the list is short enough to read. */
const OPEN = 40

export function Calls({ token, admin, connection, notify, changed }: { token: string; admin: boolean; connection: Connection; notify: (message: string) => void; changed: (record: Connection) => void }) {
  const [list, setList] = useState<CallList | null>(null)
  const [search, setSearch] = useState('')
  const [only, setOnly] = useState<Mode | ''>('')
  const [busy, setBusy] = useState(false)
  const [adding, setAdding] = useState(false)
  const [url, setUrl] = useState('')
  const [reading, setReading] = useState(false)
  const [error, setError] = useState('')
  const [answer, setAnswer] = useState<ImportAnswer | null>(null)
  const [chosen, setChosen] = useState<Set<string>>(new Set())
  const [drop, setDrop] = useState(false)

  useEffect(() => { api<CallList>(token, `/v1/connections/${connection.id}/calls`).then(found => { setList(found); setUrl(found.source ?? ''); setAdding(!found.calls.length) }).catch(() => setList({ calls: [], calls_only: false, source: null })) }, [connection.id, token])
  const show = (next: CallList) => { setList(next); if (next.calls.length !== connection.calls) changed({ ...connection, calls: next.calls.length }) }
  const work = async (action: () => Promise<string>, failure: string) => { setBusy(true); try { notify(await action()) } catch { notify(failure) } finally { setBusy(false) } }

  const setMode = async (calls: CallView[], mode: Mode, limits: Record<string, Slot> = {}) => {
    const writes = calls.filter(call => !call.reads)
    if (mode === 'allow' && !Object.keys(limits).length && (calls.length > 1 || writes.length) && !await confirmAction({
      tone: 'caution', title: calls.length > 1 ? t('Allow {count} calls without asking?', { count: calls.length }) : t('Allow this call without asking?'),
      body: calls.length === 1 ? t('It can change data. It will run with any values, for every agent that can use this connection.') : writes.length ? t('{count} of them can change data. They will run with any values, for every agent that can use this connection.', { count: writes.length }) : t('They will run with any values, for every agent that can use this connection.'),
      action: t('Always allow'), target: calls.length === 1 ? { name: calls[0].title || calls[0].name, detail: target(calls[0]) } : undefined,
    })) return
    await work(async () => { show(await post<CallList>(token, `/v1/connections/${connection.id}/calls/mode`, { names: calls.map(call => call.name), mode, limits })); return t('Permission saved.') }, t('Could not save.'))
  }
  const remove = async (call: CallView) => {
    if (!await confirmAction({ tone: 'caution', title: t('Remove this call from the list?'), body: t('Agents can no longer use it by name. Its permission goes too.'), action: t('Remove'), target: { name: call.title || call.name, detail: target(call) } })) return
    await work(async () => { show(await saveCalls(token, connection.id, { calls: [], remove: [call.name] })); return t('Call removed.') }, t('Could not save.'))
  }
  const read = async (source: Source) => {
    setReading(true); setError(''); setAnswer(null); setDrop(false)
    try {
      const found = await importCalls(token, { kind: connection.kind, connection_id: connection.id, source })
      if (found.found) { setAnswer(found); setChosen(new Set([...found.comparison?.new ?? [], ...found.comparison?.changed ?? []])) } else setError(found.error ?? '')
    } catch { setError(t('The gateway could not read the documentation.')) }
    finally { setReading(false) }
  }
  const save = () => work(async () => {
    const { found, comparison } = answer!
    // Pasted calls add to the list; only a whole documentation can say that one is gone.
    show(await saveCalls(token, connection.id, { calls: found!.calls.filter(call => chosen.has(call.name)), remove: drop ? comparison!.removed : [], source: found!.source, schema: found!.schema }))
    setAnswer(null); setAdding(false)
    return t('Calls saved. New and changed ones ask for your approval.')
  }, t('Could not save the calls.'))

  if (!list) return <p className="muted">{t('Loading…')}</p>
  const shown = list.calls.filter(call => (!only || call.mode === only) && matches(call, search))
  const count = (mode: Mode) => list.calls.filter(call => call.mode === mode).length
  const removed = answer?.comparison?.removed ?? []
  const fresh = answer?.found?.calls.filter(call => !answer.comparison?.same.includes(call.name)) ?? []
  return <div className="calls">
    <p className="muted">{t('The agent finds a call here by name and sends only the values. Heimdall writes the request and signs it: the agent never sees the key. Permissions here apply to every agent that can use this connection.')}</p>
    {list.calls.length > 0 && <>
      <label className="outside"><span>{t('Calls outside this list')}</span><select disabled={!admin || busy} value={list.calls_only ? 'block' : 'ask'} onChange={event => { const block = event.target.value === 'block'; void work(async () => { changed(await post<Connection>(token, `/v1/connections/${connection.id}/settings`, { calls_only: block })); setList({ ...list, calls_only: block }); return block ? t('Agents can only use the calls of this list.') : t('Calls outside the list ask for your approval.') }, t('Could not save.')) }}><option value="ask">{t('Ask')}</option><option value="block">{t('Block')}</option></select></label>
      <div className="call-tools">
        <input className="search" type="search" placeholder={t('Search calls')} aria-label={t('Search calls')} value={search} onChange={event => setSearch(event.target.value)} />
        <select aria-label={t('Filter by permission')} value={only} onChange={event => setOnly(event.target.value as Mode | '')}><option value="">{t('All ({count})', { count: list.calls.length })}</option>{(Object.keys(modeNames) as Mode[]).map(id => <option key={id} value={id}>{modeNames[id]} ({count(id)})</option>)}</select>
        {admin && shown.length > 1 && <select aria-label={t('Change the ones shown')} disabled={busy} value="" onChange={event => void setMode(shown, event.target.value as Mode)}><option value="">{t('Change the {count} shown…', { count: shown.length })}</option>{(Object.keys(modeNames) as Mode[]).map(id => <option key={id} value={id}>{modeNames[id]}</option>)}</select>}
      </div>
      {shown.length ? grouped(shown).map(([group, calls]) => <details key={group} className="call-group" open={shown.length <= OPEN || undefined}><summary>{group || t('Calls')} <span className="muted">{calls.length}</span></summary><ul>{calls.map(call => <CallRow key={call.name} call={call} admin={admin} busy={busy} mode={(mode, limits) => void setMode([call], mode, limits)} remove={() => void remove(call)} />)}</ul></details>) : <p className="muted">{t('No call matches.')}</p>}
    </>}
    {admin && (adding ? <section className="editor form">
      <h3>{list.calls.length ? t('Update or add calls') : t('Add the calls of this API')}</h3>
      <div className="field"><label htmlFor="docs-url">{t('Address of the documentation')}</label><div className="input-row"><input id="docs-url" placeholder={connection.kind === 'grpc' || connection.kind === 'graphql' ? t('Empty: ask the API itself') : t('Empty: look for it at the API address')} value={url} onChange={event => setUrl(event.target.value)} /><button type="button" className="button" disabled={reading} onClick={() => void read({ url: url.trim() || undefined })}>{reading ? t('Reading…') : t('Read calls')}</button></div></div>
      <OtherSources kind={connection.kind} busy={reading} read={source => void read(source)} />
      {error && <div role="alert" className="test-fail"><strong>{t('Could not read the calls')}</strong><pre>{error}</pre></div>}
      {answer?.found && answer.comparison && <>
        {list.calls.length > 0 && <p className="comparison">{t('{new} new, {changed} changed, {same} the same, {removed} no longer there', { new: answer.comparison.new.length, changed: answer.comparison.changed.length, same: answer.comparison.same.length, removed: removed.length })}</p>}
        {(!list.calls.length || fresh.length > 0) && <CallPicker found={list.calls.length ? { ...answer.found, calls: fresh } : answer.found} chosen={chosen} setChosen={setChosen} comparison={list.calls.length ? answer.comparison : undefined} />}
        {answer.found.source && removed.length > 0 && <label className="check"><input type="checkbox" checked={drop} onChange={event => setDrop(event.target.checked)} /><span>{t('Remove the {count} that are no longer in the documentation', { count: removed.length })}<small>{removed.slice(0, 8).join(', ')}{removed.length > 8 && '…'}</small></span></label>}
      </>}
      <div className="actions">{answer?.found && (fresh.length > 0 || removed.length > 0) && <button type="button" className="button primary" disabled={busy || (!chosen.size && !drop)} onClick={() => void save()}>{t('Save calls')}</button>}{list.calls.length > 0 && <button type="button" className="button ghost" onClick={() => { setAdding(false); setAnswer(null); setError('') }}>{t('Cancel')}</button>}</div>
    </section> : <div className="actions"><button className="button" onClick={() => setAdding(true)}>{t('Update or add calls')}</button></div>)}
  </div>
}

/** A call waiting for approval: the values the agent sent, and what really goes out. */
export function CallDetails({ call, command }: { call: { name: string; params: Record<string, unknown> }; command: Record<string, unknown> | null }) {
  return <div className="call-details">
    <Parameters values={call.params} />
    <small>{t('What is really sent')}</small>
    <CommandView value={commandText(command)} />
  </div>
}
