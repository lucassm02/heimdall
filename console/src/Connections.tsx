import { useEffect, useState, type FormEvent } from 'react'
import { api, post, type Connection, type IdentityRecord, type PatternView, type VariableView } from './api'
import { connectorName, connectors, type ConnectorSpec, type FieldSpec } from './connectors'
import { CommandRules } from './commands'
import { applyFound, blankAuth, draftOf, endpointFrom, importCalls, isApi, saveCalls, secretNames, type ApiDraft, type Found, type Source } from './apis'
import { ApiFields, CallPicker, Calls } from './Calls'
import { ActivePatterns } from './Patterns'
import { destination } from './format'
import { t } from './i18n'
import { confirmAction } from './confirm'
import { Empty, Modal } from './ui'

const parseTags = (text: string) => [...new Set(text.split(',').map(tag => tag.trim().toLowerCase()).filter(Boolean))]

type Props = { token: string; admin: boolean; canDecide: boolean; patterns: PatternView[]; refresh: () => void; connections: Connection[]; setConnections: (update: (current: Connection[]) => Connection[]) => void; notify: (message: string) => void; creating: boolean; setCreating: (value: boolean) => void }

export function Connections({ token, admin, canDecide, patterns, refresh, connections, setConnections, notify, creating, setCreating }: Props) {
  const [openId, setOpenId] = useState<string | null>(null)
  const [editing, setEditing] = useState<Connection | null>(null)
  const [copying, setCopying] = useState<Connection | null>(null)
  const [filter, setFilter] = useState('')
  const active = connections.filter(item => !item.revoked)
  const opened = connections.find(item => item.id === openId)
  const allTags = [...new Set(active.flatMap(item => item.tags))].sort()
  const shown = active.filter(item => !filter || item.tags.includes(filter))
  const services = [...new Set(shown.map(item => item.kind))].sort((a, b) => connectorName(a).localeCompare(connectorName(b)))
  const replace = (record: Connection) => setConnections(current => current.map(item => item.id === record.id ? record : item))
  return <section className="page" aria-labelledby="connections-title">
    <header className="page-head">
      <div><h1 id="connections-title">{t('Connections')}</h1><p className="lede">{t('Passwords and variables stay in the vault. The agent sees only names and addresses.')}</p></div>
      {admin && <button className="button primary" onClick={() => setCreating(true)}>{t('New connection')}</button>}
    </header>
    {allTags.length > 0 && <div className="toolbar"><div className="tabs" role="tablist" aria-label={t('Filter by tag')}>
      <button role="tab" aria-selected={!filter} className={`tab ${!filter ? 'active' : ''}`} onClick={() => setFilter('')}>{t('All')}</button>
      {allTags.map(tag => <button key={tag} role="tab" aria-selected={filter === tag} className={`tab ${filter === tag ? 'active' : ''}`} onClick={() => setFilter(tag)}>{tag}</button>)}
    </div></div>}
    {active.length ? services.map(kind => <section key={kind} className="service">
      <h2 className="service-name">{connectorName(kind)}</h2>
      <ul className="rows">{shown.filter(item => item.kind === kind).sort((a, b) => a.name.localeCompare(b.name)).map(item => <li key={item.id}><button className="row" onClick={() => setOpenId(item.id)}>
        <span className="row-what"><strong>{item.name}</strong><span className="muted">{destination(item.endpoint)}</span></span>
        <span className="tags">{item.calls > 0 && <span className="tag">{item.calls === 1 ? t('1 call') : t('{count} calls', { count: item.calls })}</span>}{item.restricted && <span className="tag">{t('restricted')}</span>}{item.tags.map(tag => <span key={tag} className="tag">{tag}</span>)}</span>
      </button></li>)}</ul>
    </section>) : <Empty title={t('No connections yet')}><p>{t('Add a database, API or queue so the agent can ask to run commands on it.')}</p>{admin && <button className="button primary" onClick={() => setCreating(true)}>{t('New connection')}</button>}</Empty>}
    {creating && <CreateConnection token={token} notify={notify} close={() => setCreating(false)} created={record => { setConnections(current => [...current, record]); setCreating(false); setOpenId(record.id); notify(t('Connection created: {name}', { name: record.name })) }} />}
    {opened && <ConnectionPanel token={token} admin={admin} canDecide={canDecide} patterns={patterns} refresh={refresh} connection={opened} close={() => setOpenId(null)} notify={notify} changed={replace} edit={() => setEditing(opened)} duplicate={() => { setOpenId(null); setCopying(opened) }} revoked={() => { replace({ ...opened, revoked: true }); setOpenId(null) }} />}
    {editing && <CreateConnection token={token} notify={notify} editing={editing} close={() => setEditing(null)} created={record => { replace(record); setEditing(null); notify(t('Connection saved: {name}', { name: record.name })) }} />}
    {copying && <CreateConnection token={token} notify={notify} copying={copying} close={() => setCopying(null)} created={record => { setConnections(current => [...current, record]); setCopying(null); setOpenId(record.id); notify(t('Connection created: {name}', { name: record.name })) }} />}
  </section>
}

type TestResult = { ok: boolean; error?: string }

function TestOutcome({ result }: { result: TestResult | null }) {
  if (!result) return null
  return result.ok
    ? <p role="status" className="test-ok">{t('Connected. The target answered.')}</p>
    : <div role="alert" className="test-fail"><strong>{t('Could not connect')}</strong>{result.error && <pre>{result.error}</pre>}</div>
}

/** A saved endpoint value as the form holds it; empty optional fields come back as null. */
const formValue = (endpoint: Connection['endpoint'], field: FieldSpec) => {
  const value = (endpoint as Record<string, unknown>)[field.key]
  return typeof value === 'string' || typeof value === 'number' || typeof value === 'boolean' ? value : field.optional ? '' : field.value
}

/**
 * Creates a connection. With `editing` it changes one in place, and with `copying` it starts
 * from another one; either way a blank secret keeps (or copies) the one in the vault.
 */
export function CreateConnection({ token, close, created, editing, copying, notify }: { token: string; notify: (message: string) => void; close: () => void; created: (record: Connection) => void; editing?: Connection; copying?: Connection }) {
  const base = editing ?? copying
  const [spec, setSpec] = useState<ConnectorSpec | null>(() => base ? connectors.find(item => item.kind === base.kind) ?? null : null)
  const [values, setValues] = useState<Record<string, string | number | boolean>>(() => base && spec ? Object.fromEntries(spec.fields.map(field => [field.key, formValue(base.endpoint, field)])) : {})
  const [name, setName] = useState(editing?.name ?? (copying ? t('{name} (copy)', { name: copying.name }) : ''))
  const [tags, setTags] = useState(copying?.tags.join(', ') ?? '')
  const [secret, setSecret] = useState('')
  const [search, setSearch] = useState('')
  const [reading, setReading] = useState(false)
  const [shownKey, setShownKey] = useState('')
  const [error, setError] = useState('')
  const [busy, setBusy] = useState(false)
  const [testing, setTesting] = useState(false)
  const [tested, setTested] = useState<TestResult | null>(null)
  const [draft, setDraft] = useState<ApiDraft>(() => base && isApi(base.kind) ? draftOf(base.kind, base.endpoint) : { url: '', auth: blankAuth('none'), headers: '', loose: false })
  const [found, setFound] = useState<Found | null>(null)
  const [other, setOther] = useState('')
  const [chosen, setChosen] = useState<Set<string>>(new Set())
  const [readError, setReadError] = useState('')
  const pick = (item: ConnectorSpec) => { setSpec(item); setFound(null); setReadError(''); setOther(''); setValues(Object.fromEntries(item.fields.map(field => [field.key, field.value]))); setError(''); setTested(null) }
  const endpoint = (item: ConnectorSpec) => isApi(item.kind) ? endpointFrom(item.kind, draft) : Object.fromEntries(item.fields.map(field => {
    const value = values[field.key]
    return [field.key, field.type === 'number' ? Number(value) : field.optional && value === '' && field.key !== 'database' ? null : value]
  }))
  const change = (key: string, value: string | boolean) => { setValues({ ...values, [key]: value }); setTested(null) }
  const submit = async (event: FormEvent) => {
    event.preventDefault()
    if (!spec) return
    if (isApi(spec.kind) && !endpoint(spec)) { setError(t('This address is not valid. Example: {example}', { example: 'https://api.example.com/v1' })); return }
    setBusy(true); setError('')
    try {
      const record = editing
        ? await post<Connection>(token, `/v1/connections/${editing.id}/edit`, { name: name.trim(), endpoint: endpoint(spec), password: secret })
        : await post<Connection>(token, '/v1/connections', { kind: spec.kind, name: name.trim(), endpoint: endpoint(spec), password: secret, tags: parseTags(tags), ...(copying && !secret && (!isApi(spec.kind) || secretNames[draft.auth.type]) && { copy_secret_from: copying.id }) })
      const calls = found?.calls.filter(call => chosen.has(call.name)) ?? []
      // The connection exists by now: a list that fails to save is reported there, not here.
      if (calls.length) await saveCalls(token, record.id, { calls, source: found!.source, schema: found!.schema }).then(list => { record.calls = list.calls.length }).catch(() => notify(t('The connection was created, but its calls were not saved. Add them in Connections, under Calls.')))
      else if (copying?.calls) await post<{ calls: unknown[] }>(token, `/v1/connections/${record.id}/calls/copy`, { from: copying.id }).then(() => { record.calls = copying.calls }).catch(() => notify(t('The connection was created, but its calls were not saved. Add them in Connections, under Calls.')))
      created(record)
    }
    catch { setError(editing && !secret ? t('The gateway refused the change. If the connection now signs in, type its password.') : t('The gateway refused the connection. Check the address, the port and the required fields.')) }
    finally { setBusy(false) }
  }
  const test = async (form: HTMLFormElement | null) => {
    if (!spec || !form?.reportValidity()) return
    if (!endpoint(spec)) { setTested({ ok: false, error: t('This address is not valid. Example: {example}', { example: 'https://api.example.com/v1' }) }); return }
    setTesting(true); setTested(null)
    try { setTested(await post<TestResult>(token, '/v1/connections/test', { kind: spec.kind, endpoint: endpoint(spec), password: secret, ...(base && { connection_id: base.id }) })) }
    catch { setTested({ ok: false, error: t('The gateway could not run the test.') }) }
    finally { setTesting(false) }
  }
  const read = async (source: Source) => {
    setReading(true); setReadError(''); setFound(null); setOther('')
    try {
      const answer = await importCalls(token, { kind: spec!.kind, endpoint: endpointFrom(spec!.kind, draft) ?? undefined, password: secret, source })
      if (!answer.found) { setReadError(answer.error ?? ''); return }
      const filled = applyFound(draft, answer.found)
      setDraft(filled.draft); setOther(filled.other); setFound(answer.found); setTested(null)
      setChosen(new Set(answer.found.calls.map(call => call.name)))
      if (answer.found.secret && !secret) setSecret(answer.found.secret)
      if (!name && answer.found.title) setName(answer.found.title.slice(0, 100))
    } catch { setReadError(t('The gateway could not read the documentation.')) }
    finally { setReading(false) }
  }
  const readKey = async () => {
    setReading(true); setError('')
    try {
      const answer = await post<{ host_key?: string; error?: string }>(token, '/v1/connections/host-key', { host: values.host, port: Number(values.port) })
      if (answer.host_key) { const [type, print] = answer.host_key.split(' '); change('host_key_sha256', print); setShownKey(type) }
      else setError(answer.error ?? t('The server did not show its key.'))
    } catch { setError(t('The server did not show its key.')) }
    finally { setReading(false) }
  }
  const input = (field: FieldSpec) => field.type === 'checkbox'
    ? <label key={field.key} className="check span-2"><input type="checkbox" checked={Boolean(values[field.key])} onChange={event => change(field.key, event.target.checked)} /><span>{field.label}{field.hint && <small>{field.hint}</small>}</span></label>
    : field.type === 'select'
      ? <label key={field.key} className="field"><span>{field.label}</span><select value={String(values[field.key])} onChange={event => change(field.key, event.target.value)}>{field.options?.map((option, index) => <option key={option} value={option}>{field.labels?.[index] ?? option}</option>)}</select>{field.hint && <small>{field.hint}</small>}</label>
      : field.key === 'host_key_sha256'
        ? <div key={field.key} className="field span-2"><label htmlFor="host-key">{field.label}</label>
          <div className="input-row"><input id="host-key" required className="code" placeholder="SHA256:…" value={String(values[field.key] ?? '')} onChange={event => { change(field.key, event.target.value); setShownKey('') }} /><button type="button" className="button" disabled={reading || !values.host} onClick={() => void readKey()}>{reading ? t('Reading…') : t('Read from server')}</button></div>
          {shownKey && <small className="key-shown">{t('The server at {host} shows this {type} key. Compare it before saving.', { host: String(values.host), type: shownKey })}</small>}
          {field.hint && <small>{field.hint}</small>}</div>
      : <label key={field.key} className={`field ${field.key === 'path' || field.key === 'host_key_sha256' ? 'span-2' : ''}`}><span>{field.label}{field.optional && <em> {t('optional')}</em>}</span><input required={!field.optional} type={field.type === 'number' ? 'number' : 'text'} value={String(values[field.key] ?? '')} onChange={event => change(field.key, event.target.value)} />{field.hint && <small>{field.hint}</small>}</label>
  const services = connectors.filter(item => `${item.name} ${item.group} ${item.kind}`.toLowerCase().includes(search.trim().toLowerCase()))
  const groups = [...new Set(services.map(item => item.group))]
  // A secret already in the vault only fits the sign-in it was saved for.
  const kept = Boolean(base && isApi(base.kind) && (draft.legacy || draftOf(base.kind, base.endpoint).auth.type === draft.auth.type))
  const advanced = spec?.fields.filter(field => field.advanced) ?? []
  return <Modal title={editing ? t('Edit {name}', { name: editing.name }) : copying ? t('Duplicate {name}', { name: copying.name }) : spec ? t('New {name} connection', { name: spec.name }) : t('New connection')} onClose={close}>
    {!spec ? <div className="modal-body">
      <input className="picker-search" placeholder={t('Search services')} aria-label={t('Search services')} value={search} onChange={event => setSearch(event.target.value)} onKeyDown={event => { if (event.key === 'Enter' && services[0]) pick(services[0]) }} />
      {groups.map(group => <section key={group} className="picker-group"><h3>{group}</h3>{services.filter(item => item.group === group).map(item => <button key={item.kind} className="pick" onClick={() => pick(item)}>{item.name}<span>{item.summary}</span></button>)}</section>)}
      {!services.length && <p className="muted">{t('No service with that name.')}</p>}
    </div> : <form className="modal-body form" onSubmit={submit}>
      <div className="grid-2">
        <label className={`field ${editing ? 'span-2' : ''}`}><span>{t('Name')}</span><input required maxLength={100} value={name} placeholder={t('Production ERP')} onChange={event => setName(event.target.value)} /><small>{t('This is how the agent sees the connection.')}</small></label>
        {!editing && <label className="field"><span>Tags <em> {t('optional')}</em></span><input value={tags} placeholder={t('dev, staging, production')} onChange={event => setTags(event.target.value)} /><small>{t('Separate with commas.')}</small></label>}
      </div>
      {isApi(spec.kind) ? <ApiFields kind={spec.kind} draft={draft} change={next => { setDraft(next); setTested(null) }} secret={secret} setSecret={value => { setSecret(value); setTested(null) }}
        secretHint={kept ? editing ? t('Leave blank to keep the one in the vault.') : t('Leave blank to copy the one from {name}.', { name: base!.name }) : t('Goes to the vault and is not shown again.')} secretOptional={kept} reading={reading} read={base ? undefined : source => void read(source)} error={readError}>
        {other && <p className="notice">{t('The documentation says the address is {address}. The one you typed was kept.', { address: other })} <button type="button" className="button small" onClick={() => { setDraft({ ...draft, url: other }); setOther(''); setTested(null) }}>{t('Use that one')}</button></p>}
        {found && <CallPicker found={found} chosen={chosen} setChosen={setChosen} />}
        {found && <p className="hint">{t('Every call starts asking for your approval. You choose which ones run without asking in the connection, under Calls.')}</p>}
        {copying && copying.calls > 0 && <p className="hint">{t('The {count} calls of {name} are copied, and all start asking for your approval.', { count: copying.calls, name: copying.name })}</p>}
      </ApiFields> : <div className="grid-2">{spec.fields.filter(field => !field.advanced).map(input)}
        {spec.secret && (() => {
          const alternative = spec.secret.when && values[spec.secret.when.key] === spec.secret.when.value ? spec.secret.when : null
          const typed = (event: { target: { value: string } }) => { setSecret(event.target.value); setTested(null) }
          return <label className={`field ${alternative?.multiline ? 'span-2' : ''}`}><span>{alternative?.label ?? spec.secret.label}{(spec.secret.optional || base) && <em> {t('optional')}</em>}</span>
            {alternative?.multiline
              ? <textarea className="code" required={!base} rows={6} spellCheck={false} autoComplete="off" value={secret} onChange={typed} />
              : <input required={!spec.secret.optional && !base} type="password" autoComplete="new-password" placeholder={base ? '••••••••' : undefined} value={secret} onChange={typed} />}
            <small>{editing ? t('Leave blank to keep the one in the vault.') : copying ? t('Leave blank to copy the one from {name}.', { name: copying.name }) : t('Goes to the vault and is not shown again.')}</small></label>
        })()}
      </div>}
      {advanced.length > 0 && <details className="advanced"><summary>{t('Advanced options')}</summary><div className="grid-2">{advanced.map(input)}</div></details>}
      <TestOutcome result={tested} />
      {error && <p role="alert" className="form-error">{error}</p>}
      <footer className="modal-foot"><button type="button" className="button ghost" onClick={() => base ? close() : setSpec(null)}>{base ? t('Cancel') : t('Back')}</button><button type="button" className="button" disabled={testing} onClick={event => void test(event.currentTarget.form)}>{testing ? t('Testing…') : t('Test connection')}</button><button className="button primary" disabled={busy}>{busy ? (editing ? t('Saving…') : t('Creating…')) : editing ? t('Save changes') : t('Create connection')}</button></footer>
    </form>}
  </Modal>
}

type PanelProps = { token: string; admin: boolean; canDecide: boolean; patterns: PatternView[]; refresh: () => void; connection: Connection; close: () => void; notify: (message: string) => void; changed: (record: Connection) => void; edit: () => void; duplicate: () => void; revoked: () => void }
type Tab = 'calls' | 'commands' | 'notes' | 'variables' | 'access'

function ConnectionPanel({ token, admin, canDecide, patterns, refresh, connection, close, notify, changed, edit, duplicate, revoked }: PanelProps) {
  const [tab, setTab] = useState<Tab>(isApi(connection.kind) ? 'calls' : 'commands')
  const [variables, setVariables] = useState<VariableView[]>([])
  const [variable, setVariable] = useState({ name: '', value: '' })
  const [clients, setClients] = useState<IdentityRecord[]>([])
  const [grant, setGrant] = useState({ identity: '', role: 'execute' })
  const [tags, setTags] = useState(connection.tags.join(', '))
  const [notes, setNotes] = useState(connection.notes)
  const [busy, setBusy] = useState(false)
  const [tested, setTested] = useState<TestResult | null>(null)

  const load = async () => {
    setVariables(await api<VariableView[]>(token, `/v1/connections/${connection.id}/variables`))
  }
  useEffect(() => { void load().catch(() => notify(t('Could not load the connection.'))) }, [connection.id]) // eslint-disable-line react-hooks/exhaustive-deps
  useEffect(() => { if (admin && tab === 'access') api<IdentityRecord[]>(token, '/v1/identities').then(setClients).catch(() => setClients([])) }, [admin, tab, token])

  const run = async (work: () => Promise<string>, failure: string) => {
    setBusy(true)
    try { notify(await work()) } catch { notify(failure) } finally { setBusy(false) }
  }
  const testSaved = async () => {
    setBusy(true); setTested(null)
    try { setTested(await post<TestResult>(token, `/v1/connections/${connection.id}/test`)) }
    catch { setTested({ ok: false, error: t('The gateway could not run the test.') }) }
    finally { setBusy(false) }
  }
  const settings = (body: { tags?: string[]; restricted?: boolean; notes?: string; structure_allowed?: boolean }, message: string) => run(async () => { changed(await post<Connection>(token, `/v1/connections/${connection.id}/settings`, body)); return message }, t('Could not save.'))
  const saveVariable = (event: FormEvent) => { event.preventDefault(); void run(async () => {
    await post(token, `/v1/connections/${connection.id}/variables`, variable); setVariable({ name: '', value: '' }); await load()
    return t('Variable saved: {name}', { name: variable.name })
  }, t('Use letters, numbers and _ in the name, starting with a letter.')) }
  const removeVariable = async (name: string) => {
    if (!await confirmAction({ title: t('Delete the variable {name}?', { name }), body: t('Requests that use it will fail.'), action: t('Delete variable') })) return
    void run(async () => {
      await api(token, `/v1/connections/${connection.id}/variables/${encodeURIComponent(name)}`, { method: 'DELETE' }); await load(); return t('Variable deleted: {name}', { name })
    }, t('Could not delete the variable.'))
  }
  // What leaves the vault: kinds without a credential (SQLite) only lose their variables.
  const credential = isApi(connection.kind) ? Boolean(secretNames[draftOf(connection.kind, connection.endpoint).auth.type]) : connectors.some(spec => spec.kind === connection.kind && spec.secret)
  const count = variables.length
  const vault = credential
    ? [{ text: count ? t('The credential and {count} variables are revoked from the vault.', { count }) : t('The credential is revoked from the vault.') }]
    : count ? [{ text: t('The {count} variables are revoked from the vault.', { count }) }] : []
  const remove = async () => {
    const confirmed = await confirmAction({
      title: t('Remove connection'), body: t('This cannot be undone.'), action: t('Remove connection'), typed: connection.name,
      target: { name: connection.name, detail: `${connectorName(connection.kind)} · ${destination(connection.endpoint)}`, tags: connection.tags },
      effects: [
        ...vault,
        { text: t('Agents stop seeing the connection, and waiting requests can no longer run.') },
        { kept: true, text: t('Request history and results stay available for audit.') },
      ],
    })
    if (confirmed) void run(async () => { await post(token, `/v1/connections/${connection.id}/revoke`); revoked(); return t('Connection removed: {name}', { name: connection.name }) }, t('Could not remove the connection.'))
  }

  const tabs: [Tab, string][] = [...(isApi(connection.kind) ? [['calls', t('Calls')] as [Tab, string]] : []), ['commands', t('Commands')], ['notes', t('Notes')], ['variables', t('Variables')], ['access', t('Access')]]
  return <div className="scrim" onMouseDown={close}>
    <aside className="drawer drawer-wide" role="dialog" aria-modal="true" aria-label={connection.name} onMouseDown={event => event.stopPropagation()}>
      <header className="drawer-head"><div>
        <p className="muted">{connectorName(connection.kind)}</p><h2>{connection.name}</h2><p className="muted">{destination(connection.endpoint)}</p>
        {admin ? <input className="tag-input" aria-label={t('Connection tags')} placeholder={t('Tags (dev, staging, production…)')} value={tags} onChange={event => setTags(event.target.value)} onBlur={() => { const next = parseTags(tags); setTags(next.join(', ')); if (next.join() !== connection.tags.join()) void settings({ tags: next }, t('Tags saved.')) }} onKeyDown={event => { if (event.key === 'Enter') (event.target as HTMLInputElement).blur() }} />
          : connection.tags.length > 0 && <p className="tags">{connection.tags.map(tag => <span key={tag} className="tag">{tag}</span>)}</p>}
      </div><div className="drawer-tools">{admin && <><button className="button small" onClick={duplicate}>{t('Duplicate')}</button><button className="button small" onClick={edit}>{t('Edit')}</button></>}<button className="close" onClick={close} aria-label={t('Close')}>×</button></div></header>
      <div className="tabs tabs-inline" role="tablist">{tabs.map(([id, title]) => <button key={id} role="tab" aria-selected={tab === id} className={`tab ${tab === id ? 'active' : ''}`} onClick={() => setTab(id)}>{title}</button>)}</div>
      <div className="drawer-body">
        {tab === 'calls' && <Calls token={token} admin={admin} connection={connection} notify={notify} changed={changed} />}
        {tab === 'commands' && <CommandRules token={token} admin={admin} connection={connection} notify={notify} structure={allowed => void settings({ structure_allowed: allowed }, allowed ? t('Structure lookups run without asking on this connection from now on.') : t('Structure lookups ask for your approval again.'))}>
          <ActivePatterns token={token} items={patterns.filter(item => item.connection_id === connection.id)} canDecide={canDecide} changed={refresh} notify={notify} />
        </CommandRules>}
        {tab === 'notes' && <form className="form" onSubmit={event => { event.preventDefault(); void settings({ notes: notes.trim() }, t('Notes saved.')) }}>
          <label className="field"><span>{t('Notes for the agent')}</span><textarea rows={7} maxLength={1000} disabled={!admin} placeholder={t('For example: use NOLOCK; the Phoenix tables are on this server too; amounts are in cents.')} value={notes} onChange={event => setNotes(event.target.value)} /><small>{t('Every agent that can use this connection reads this before writing a command. Do not put passwords here.')}</small></label>
          {admin && <div className="actions"><button className="button primary" disabled={busy || notes.trim() === connection.notes}>{t('Save notes')}</button></div>}
        </form>}
        {tab === 'variables' && <>
          <p className="muted">{t('Credentials and sensitive values for this connection. The agent sees only the name and uses one by passing {example} in any field of a command (a header, for example); the value goes straight to the run.', { example: '{"$var": "NAME"}' })}</p>
          {variables.length > 0 ? <ul className="rows">{variables.map(item => <li key={item.name} className="row"><span className="row-what"><strong><code>{item.name}</code></strong><span className="muted">{t('value hidden')}</span></span>{admin && <button className="button ghost small" onClick={() => void removeVariable(item.name)}>{t('Delete')}</button>}</li>)}</ul> : <p className="muted">{t('No variables.')}</p>}
          {admin && <form className="form" onSubmit={saveVariable}>
            <div className="grid-2">
              <label className="field"><span>{t('Name')}</span><input required pattern="[A-Za-z_][A-Za-z0-9_]{0,63}" placeholder="API_KEY" value={variable.name} onChange={event => setVariable({ ...variable, name: event.target.value })} /></label>
              <label className="field"><span>{t('Value')}</span><input required type="password" autoComplete="new-password" value={variable.value} onChange={event => setVariable({ ...variable, value: event.target.value })} /><small>{t('Saving with an existing name replaces the value.')}</small></label>
            </div>
            <div className="actions"><button className="button primary" disabled={busy}>{t('Save variable')}</button></div>
          </form>}
        </>}
        {tab === 'access' && <>
          <label className="check"><input type="checkbox" disabled={!admin || busy} checked={connection.restricted} onChange={event => void settings({ restricted: event.target.checked }, event.target.checked ? t('Connection restricted.') : t('Connection open to every token.'))} />{t('Restricted: only the tokens chosen below can use it')}</label>
          <p className="muted">{connection.restricted ? t('Other tokens do not see this connection.') : t('Open: any access token can ask for runs here. You still approve according to the policy.')}</p>
          {admin && connection.restricted && <form className="form" onSubmit={event => { event.preventDefault(); void run(async () => { await post(token, `/v1/connections/${connection.id}/grants`, { identity_id: grant.identity, role: grant.role }); setGrant({ ...grant, identity: '' }); return t('Access granted.') }, t('Could not grant access.')) }}>
            <div className="grid-2">
              <label className="field"><span>Token</span><select required value={grant.identity} onChange={event => setGrant({ ...grant, identity: event.target.value })}><option value="">{t('Choose')}</option>{clients.map(client => <option key={client.id} value={client.id}>{client.display_name}</option>)}</select></label>
              <label className="field"><span>{t('Role')}</span><select value={grant.role} onChange={event => setGrant({ ...grant, role: event.target.value })}><option value="execute">{t('Ask for runs')}</option><option value="approve">{t('Approve requests')}</option></select></label>
            </div>
            <div className="actions"><button className="button primary" disabled={busy}>{t('Grant access')}</button></div>
          </form>}
          <section className="detail-section"><h3>{t('Test the connection')}</h3><p className="muted">{t('The isolated worker tries to reach the target with the credential from the vault.')}</p>
            <button className="button" disabled={busy} onClick={() => void testSaved()}>{busy ? t('Testing…') : t('Test now')}</button><TestOutcome result={tested} /></section>
          {admin && <section className="detail-section danger-zone"><h3>{t('Remove connection')}</h3><p className="muted">{credential ? t('Revokes the credential and the variables. The history stays auditable.') : t('Revokes the variables. The history stays auditable.')}</p>
            <button className="button danger" disabled={busy} onClick={() => void remove()}>{t('Remove connection')}</button></section>}
        </>}
      </div>
    </aside>
  </div>
}


