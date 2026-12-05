import { useEffect, useState, type FormEvent } from 'react'
import { api, post, type Connection, type IdentityRecord, type VariableView } from './api'
import { connectorName, connectors, type ConnectorSpec, type FieldSpec } from './connectors'
import { CommandRules } from './commands'
import { destination } from './format'
import { Empty, Modal } from './ui'

const parseTags = (text: string) => [...new Set(text.split(',').map(tag => tag.trim().toLowerCase()).filter(Boolean))]

type Props = { token: string; admin: boolean; connections: Connection[]; setConnections: (update: (current: Connection[]) => Connection[]) => void; notify: (message: string) => void; creating: boolean; setCreating: (value: boolean) => void }

export function Connections({ token, admin, connections, setConnections, notify, creating, setCreating }: Props) {
  const [openId, setOpenId] = useState<string | null>(null)
  const [filter, setFilter] = useState('')
  const active = connections.filter(item => !item.revoked)
  const opened = connections.find(item => item.id === openId)
  const allTags = [...new Set(active.flatMap(item => item.tags))].sort()
  const shown = active.filter(item => !filter || item.tags.includes(filter))
  const services = [...new Set(shown.map(item => item.kind))].sort((a, b) => connectorName(a).localeCompare(connectorName(b)))
  const replace = (record: Connection) => setConnections(current => current.map(item => item.id === record.id ? record : item))
  return <section className="page" aria-labelledby="connections-title">
    <header className="page-head">
      <div><h1 id="connections-title">Conexões</h1><p className="lede">Senhas e variáveis ficam no cofre. O agente vê só nomes e endereços.</p></div>
      {admin && <button className="button primary" onClick={() => setCreating(true)}>Nova conexão</button>}
    </header>
    {allTags.length > 0 && <div className="toolbar"><div className="tabs" role="tablist" aria-label="Filtrar por tag">
      <button role="tab" aria-selected={!filter} className={`tab ${!filter ? 'active' : ''}`} onClick={() => setFilter('')}>Todas</button>
      {allTags.map(tag => <button key={tag} role="tab" aria-selected={filter === tag} className={`tab ${filter === tag ? 'active' : ''}`} onClick={() => setFilter(tag)}>{tag}</button>)}
    </div></div>}
    {active.length ? services.map(kind => <section key={kind} className="service">
      <h2 className="service-name">{connectorName(kind)}</h2>
      <ul className="rows">{shown.filter(item => item.kind === kind).sort((a, b) => a.name.localeCompare(b.name)).map(item => <li key={item.id}><button className="row" onClick={() => setOpenId(item.id)}>
        <span className="row-what"><strong>{item.name}</strong><span className="muted">{destination(item.endpoint)}</span></span>
        <span className="tags">{item.restricted && <span className="tag">restrita</span>}{item.tags.map(tag => <span key={tag} className="tag">{tag}</span>)}</span>
      </button></li>)}</ul>
    </section>) : <Empty title="Nenhuma conexão ainda"><p>Cadastre um banco, API ou fila para o agente poder pedir consultas.</p>{admin && <button className="button primary" onClick={() => setCreating(true)}>Nova conexão</button>}</Empty>}
    {creating && <CreateConnection token={token} close={() => setCreating(false)} created={record => { setConnections(current => [...current, record]); setCreating(false); setOpenId(record.id); notify(`Conexão criada: ${record.name}`) }} />}
    {opened && <ConnectionPanel token={token} admin={admin} connection={opened} close={() => setOpenId(null)} notify={notify} changed={replace} revoked={() => { replace({ ...opened, revoked: true }); setOpenId(null) }} />}
  </section>
}

type TestResult = { ok: boolean; error?: string }

function TestOutcome({ result }: { result: TestResult | null }) {
  if (!result) return null
  return result.ok
    ? <p role="status" className="test-ok">Conectou. O destino respondeu.</p>
    : <div role="alert" className="test-fail"><strong>Não conectou</strong>{result.error && <pre>{result.error}</pre>}</div>
}

export function CreateConnection({ token, close, created }: { token: string; close: () => void; created: (record: Connection) => void }) {
  const [spec, setSpec] = useState<ConnectorSpec | null>(null)
  const [values, setValues] = useState<Record<string, string | number | boolean>>({})
  const [name, setName] = useState('')
  const [tags, setTags] = useState('')
  const [secret, setSecret] = useState('')
  const [search, setSearch] = useState('')
  const [error, setError] = useState('')
  const [busy, setBusy] = useState(false)
  const [testing, setTesting] = useState(false)
  const [tested, setTested] = useState<TestResult | null>(null)
  const pick = (item: ConnectorSpec) => { setSpec(item); setValues(Object.fromEntries(item.fields.map(field => [field.key, field.value]))); setError(''); setTested(null) }
  const endpoint = (item: ConnectorSpec) => Object.fromEntries(item.fields.map(field => {
    const value = values[field.key]
    return [field.key, field.type === 'number' ? Number(value) : field.optional && value === '' ? null : value]
  }))
  const change = (key: string, value: string | boolean) => { setValues({ ...values, [key]: value }); setTested(null) }
  const submit = async (event: FormEvent) => {
    event.preventDefault()
    if (!spec) return
    setBusy(true); setError('')
    try { created(await post<Connection>(token, '/v1/connections', { kind: spec.kind, name: name.trim(), endpoint: endpoint(spec), password: secret, tags: parseTags(tags) })) }
    catch { setError('O gateway recusou a conexão. Confira o endereço, a porta e os campos obrigatórios.') }
    finally { setBusy(false) }
  }
  const test = async (form: HTMLFormElement | null) => {
    if (!spec || !form?.reportValidity()) return
    setTesting(true); setTested(null)
    try { setTested(await post<TestResult>(token, '/v1/connections/test', { kind: spec.kind, endpoint: endpoint(spec), password: secret })) }
    catch { setTested({ ok: false, error: 'O gateway não conseguiu rodar o teste.' }) }
    finally { setTesting(false) }
  }
  const input = (field: FieldSpec) => field.type === 'checkbox'
    ? <label key={field.key} className="check span-2"><input type="checkbox" checked={Boolean(values[field.key])} onChange={event => change(field.key, event.target.checked)} /><span>{field.label}{field.hint && <small>{field.hint}</small>}</span></label>
    : field.type === 'select'
      ? <label key={field.key} className="field"><span>{field.label}</span><select value={String(values[field.key])} onChange={event => change(field.key, event.target.value)}>{field.options?.map((option, index) => <option key={option} value={option}>{field.labels?.[index] ?? option}</option>)}</select>{field.hint && <small>{field.hint}</small>}</label>
      : <label key={field.key} className={`field ${field.key === 'path' || field.key === 'host_key_sha256' ? 'span-2' : ''}`}><span>{field.label}{field.optional && <em> opcional</em>}</span><input required={!field.optional} type={field.type === 'number' ? 'number' : 'text'} value={String(values[field.key] ?? '')} onChange={event => change(field.key, event.target.value)} />{field.hint && <small>{field.hint}</small>}</label>
  const found = connectors.filter(item => `${item.name} ${item.group} ${item.kind}`.toLowerCase().includes(search.trim().toLowerCase()))
  const groups = [...new Set(found.map(item => item.group))]
  const advanced = spec?.fields.filter(field => field.advanced) ?? []
  return <Modal title={spec ? `Nova conexão ${spec.name}` : 'Nova conexão'} onClose={close}>
    {!spec ? <div className="modal-body">
      <input className="picker-search" placeholder="Buscar serviço" aria-label="Buscar serviço" value={search} onChange={event => setSearch(event.target.value)} onKeyDown={event => { if (event.key === 'Enter' && found[0]) pick(found[0]) }} />
      {groups.map(group => <section key={group} className="picker-group"><h3>{group}</h3>{found.filter(item => item.group === group).map(item => <button key={item.kind} className="pick" onClick={() => pick(item)}>{item.name}<span>{item.summary}</span></button>)}</section>)}
      {!found.length && <p className="muted">Nenhum serviço com esse nome.</p>}
    </div> : <form className="modal-body form" onSubmit={submit}>
      <div className="grid-2">
        <label className="field"><span>Nome</span><input required maxLength={100} value={name} placeholder="ERP produção" onChange={event => setName(event.target.value)} /><small>É assim que o agente vê a conexão.</small></label>
        <label className="field"><span>Tags<em> opcional</em></span><input value={tags} placeholder="dev, staging, produção" onChange={event => setTags(event.target.value)} /><small>Separe por vírgula.</small></label>
      </div>
      <div className="grid-2">{spec.fields.filter(field => !field.advanced).map(input)}
        {spec.secret && <label className="field"><span>{spec.secret.label}{spec.secret.optional && <em> opcional</em>}</span><input required={!spec.secret.optional} type="password" autoComplete="new-password" value={secret} onChange={event => { setSecret(event.target.value); setTested(null) }} /><small>Vai para o cofre e não é exibida de novo.</small></label>}
      </div>
      {advanced.length > 0 && <details className="advanced"><summary>Opções avançadas</summary><div className="grid-2">{advanced.map(input)}</div></details>}
      <TestOutcome result={tested} />
      {error && <p role="alert" className="form-error">{error}</p>}
      <footer className="modal-foot"><button type="button" className="button ghost" onClick={() => setSpec(null)}>Voltar</button><button type="button" className="button" disabled={testing} onClick={event => void test(event.currentTarget.form)}>{testing ? 'Testando…' : 'Testar conexão'}</button><button className="button primary" disabled={busy}>{busy ? 'Criando…' : 'Criar conexão'}</button></footer>
    </form>}
  </Modal>
}

type PanelProps = { token: string; admin: boolean; connection: Connection; close: () => void; notify: (message: string) => void; changed: (record: Connection) => void; revoked: () => void }
type Tab = 'commands' | 'variables' | 'access'

function ConnectionPanel({ token, admin, connection, close, notify, changed, revoked }: PanelProps) {
  const [tab, setTab] = useState<Tab>('commands')
  const [variables, setVariables] = useState<VariableView[]>([])
  const [variable, setVariable] = useState({ name: '', value: '' })
  const [clients, setClients] = useState<IdentityRecord[]>([])
  const [grant, setGrant] = useState({ identity: '', role: 'execute' })
  const [tags, setTags] = useState(connection.tags.join(', '))
  const [busy, setBusy] = useState(false)
  const [tested, setTested] = useState<TestResult | null>(null)

  const load = async () => {
    setVariables(await api<VariableView[]>(token, `/v1/connections/${connection.id}/variables`))
  }
  useEffect(() => { void load().catch(() => notify('Não foi possível carregar a conexão.')) }, [connection.id]) // eslint-disable-line react-hooks/exhaustive-deps
  useEffect(() => { if (admin && tab === 'access') api<IdentityRecord[]>(token, '/v1/identities').then(setClients).catch(() => setClients([])) }, [admin, tab, token])

  const run = async (work: () => Promise<string>, failure: string) => {
    setBusy(true)
    try { notify(await work()) } catch { notify(failure) } finally { setBusy(false) }
  }
  const testSaved = async () => {
    setBusy(true); setTested(null)
    try { setTested(await post<TestResult>(token, `/v1/connections/${connection.id}/test`)) }
    catch { setTested({ ok: false, error: 'O gateway não conseguiu rodar o teste.' }) }
    finally { setBusy(false) }
  }
  const settings = (body: { tags?: string[]; restricted?: boolean }, message: string) => run(async () => { changed(await post<Connection>(token, `/v1/connections/${connection.id}/settings`, body)); return message }, 'Não foi possível salvar.')
  const saveVariable = (event: FormEvent) => { event.preventDefault(); void run(async () => {
    await post(token, `/v1/connections/${connection.id}/variables`, variable); setVariable({ name: '', value: '' }); await load()
    return `Variável salva: ${variable.name}`
  }, 'Use letras, números e _ no nome (começando por letra).') }
  const removeVariable = (name: string) => { if (window.confirm(`Apagar a variável ${name}? Pedidos que a usam vão falhar.`)) void run(async () => {
    await api(token, `/v1/connections/${connection.id}/variables/${encodeURIComponent(name)}`, { method: 'DELETE' }); await load(); return `Variável apagada: ${name}`
  }, 'Não foi possível apagar a variável.') }

  const tabs: [Tab, string][] = [['commands', 'Comandos'], ['variables', 'Variáveis'], ['access', 'Acesso']]
  return <div className="scrim" onMouseDown={close}>
    <aside className="drawer drawer-wide" role="dialog" aria-modal="true" aria-label={connection.name} onMouseDown={event => event.stopPropagation()}>
      <header className="drawer-head"><div>
        <p className="muted">{connectorName(connection.kind)}</p><h2>{connection.name}</h2><p className="muted">{destination(connection.endpoint)}</p>
        {admin ? <input className="tag-input" aria-label="Tags da conexão" placeholder="Tags (dev, staging, produção…)" value={tags} onChange={event => setTags(event.target.value)} onBlur={() => { const next = parseTags(tags); setTags(next.join(', ')); if (next.join() !== connection.tags.join()) void settings({ tags: next }, 'Tags salvas.') }} onKeyDown={event => { if (event.key === 'Enter') (event.target as HTMLInputElement).blur() }} />
          : connection.tags.length > 0 && <p className="tags">{connection.tags.map(tag => <span key={tag} className="tag">{tag}</span>)}</p>}
      </div><button className="close" onClick={close} aria-label="Fechar">×</button></header>
      <div className="tabs tabs-inline" role="tablist">{tabs.map(([id, title]) => <button key={id} role="tab" aria-selected={tab === id} className={`tab ${tab === id ? 'active' : ''}`} onClick={() => setTab(id)}>{title}</button>)}</div>
      <div className="drawer-body">
        {tab === 'commands' && <CommandRules token={token} admin={admin} connection={connection} notify={notify} />}
        {tab === 'variables' && <>
          <p className="muted">Credenciais e valores sensíveis desta conexão. O agente vê só o nome e os usa passando <code>{'{"$var": "NOME"}'}</code> em qualquer campo de um comando (num cabeçalho, por exemplo); o valor vai direto para a execução.</p>
          {variables.length > 0 ? <ul className="rows">{variables.map(item => <li key={item.name} className="row"><span className="row-what"><strong><code>{item.name}</code></strong><span className="muted">valor oculto</span></span>{admin && <button className="button ghost small" onClick={() => removeVariable(item.name)}>Apagar</button>}</li>)}</ul> : <p className="muted">Nenhuma variável.</p>}
          {admin && <form className="form" onSubmit={saveVariable}>
            <div className="grid-2">
              <label className="field"><span>Nome</span><input required pattern="[A-Za-z_][A-Za-z0-9_]{0,63}" placeholder="API_KEY" value={variable.name} onChange={event => setVariable({ ...variable, name: event.target.value })} /></label>
              <label className="field"><span>Valor</span><input required type="password" autoComplete="new-password" value={variable.value} onChange={event => setVariable({ ...variable, value: event.target.value })} /><small>Salvar com um nome existente substitui o valor.</small></label>
            </div>
            <div className="actions"><button className="button primary" disabled={busy}>Salvar variável</button></div>
          </form>}
        </>}
        {tab === 'access' && <>
          <label className="check"><input type="checkbox" disabled={!admin || busy} checked={connection.restricted} onChange={event => void settings({ restricted: event.target.checked }, event.target.checked ? 'Conexão restrita.' : 'Conexão liberada para todos os tokens.')} />Restrita: só os tokens escolhidos abaixo podem usar</label>
          <p className="muted">{connection.restricted ? 'Os demais tokens não veem esta conexão.' : 'Liberada: qualquer token de acesso pode pedir execuções aqui. Você continua aprovando conforme a política.'}</p>
          {admin && connection.restricted && <form className="form" onSubmit={event => { event.preventDefault(); void run(async () => { await post(token, `/v1/connections/${connection.id}/grants`, { identity_id: grant.identity, role: grant.role }); setGrant({ ...grant, identity: '' }); return 'Acesso concedido.' }, 'Não foi possível conceder o acesso.') }}>
            <div className="grid-2">
              <label className="field"><span>Token</span><select required value={grant.identity} onChange={event => setGrant({ ...grant, identity: event.target.value })}><option value="">Escolha</option>{clients.map(client => <option key={client.id} value={client.id}>{client.display_name}</option>)}</select></label>
              <label className="field"><span>Papel</span><select value={grant.role} onChange={event => setGrant({ ...grant, role: event.target.value })}><option value="execute">Pedir execuções</option><option value="approve">Aprovar pedidos</option></select></label>
            </div>
            <div className="actions"><button className="button primary" disabled={busy}>Conceder acesso</button></div>
          </form>}
          <section className="detail-section"><h3>Testar a conexão</h3><p className="muted">O worker isolado tenta alcançar o destino com a credencial do cofre.</p>
            <button className="button" disabled={busy} onClick={() => void testSaved()}>{busy ? 'Testando…' : 'Testar agora'}</button><TestOutcome result={tested} /></section>
          {admin && <section className="detail-section danger-zone"><h3>Remover conexão</h3><p className="muted">Revoga a credencial e as variáveis. O histórico continua auditável.</p>
            <button className="button danger" disabled={busy} onClick={() => { if (window.confirm(`Remover a conexão ${connection.name}? Isso não pode ser desfeito.`)) void run(async () => { await post(token, `/v1/connections/${connection.id}/revoke`); revoked(); return `Conexão removida: ${connection.name}` }, 'Não foi possível remover a conexão.') }}>Remover conexão</button></section>}
        </>}
      </div>
    </aside>
  </div>
}


