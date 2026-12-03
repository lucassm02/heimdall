import { useCallback, useEffect, useRef, useState, type FormEvent } from 'react'
import { api, followProgress, post, requestQuery, type Connection, type DispatchStatus, type MetricsReport, type Operation, type OperatorProfile, type PolicyView, type ProgressEvent, type RequestDetail, type RequestView, type ResultPage, type RevisionView, type RiskAdvice, type SimulationVerdict, type Template } from './api'
import './App.css'

type View = 'overview' | 'approvals' | 'executions' | 'connections' | 'operations' | 'history'
const nav: { id: View; title: string; icon: string }[] = [
  { id: 'overview', title: 'Visão geral', icon: '◫' },
  { id: 'approvals', title: 'Aprovações', icon: '◇' },
  { id: 'executions', title: 'Execuções', icon: '▷' },
  { id: 'connections', title: 'Conexões', icon: '⌘' },
  { id: 'operations', title: 'Operações', icon: '▤' },
  { id: 'history', title: 'Histórico', icon: '◷' },
]
const translations: Record<string, string> = {
  awaiting_approval: 'Aguardando aprovação', queued: 'Na fila', executing: 'Em execução',
  completed: 'Concluído', failed: 'Falhou', denied: 'Recusado', cancelled_confirmed: 'Cancelado',
  outcome_unknown: 'Desfecho desconhecido', unknown: 'Regra desconhecida',
  mandatory_approval: 'Aprovação obrigatória', preapproved: 'Pré-aprovada',
  review_required: 'Revisão necessária', blocked: 'Bloqueado', authorized: 'Autorizado',
  cancellation_requested: 'Cancelamento solicitado', operator_decided: 'Decisão do operador',
  low: 'baixo', medium: 'médio', high: 'alto', unclassified: 'não classificado',
  once: 'Uso único', temporary: 'Temporária', conditional: 'Condicional',
}
const label = (value: string) => translations[value] ?? value.replaceAll('_', ' ')
const short = (value: string) => value.length > 16 ? `${value.slice(0, 8)}…${value.slice(-4)}` : value
const cancellationDescription = (kind?: string) => kind === 'postgres' || kind === 'sql_server'
  ? 'O pedido depende da confirmação do banco.'
  : kind === 'sqlite' ? 'O motor SQLite interrompe a consulta local antes de confirmar.'
    : 'A entrega local é interrompida; a execução remota pode continuar.'
const destination = (endpoint: Connection['endpoint']) => 'database' in endpoint
  ? `${endpoint.host}:${endpoint.port}/${endpoint.database}`
  : 'path' in endpoint ? endpoint.path : 'scheme' in endpoint ? `${endpoint.scheme}://${endpoint.host}:${endpoint.port}${endpoint.base_path}` : `${endpoint.host}:${endpoint.port}`
const templateSummary = (template: Template) => {
  const value = template as unknown as Record<string, unknown>
  const columns = Array.isArray(value.columns) ? value.columns.map(column => typeof column === 'string' ? column : String(column?.name ?? '')).join(', ') : ''
  if (typeof value.table === 'string') return `${value.table} · ${columns}`
  if (typeof value.collection === 'string') return `${value.collection} · ${columns}`
  if (typeof value.command === 'string') return `${value.command.toUpperCase()} ${value.key_prefix ?? ''}* · até ${value.max_keys ?? '?'} chaves`
  if (typeof value.index === 'string') return `${value.index} · ${Array.isArray(value.fields) ? value.fields.map(field => String(field?.name ?? '')).join(', ') : ''}`
  if (typeof value.action === 'string') {
    const target = value.queue ?? value.queue_name ?? value.topic ?? value.bucket ?? value.path ?? ''
    return `${value.action.replaceAll('_', ' ')} · ${target}`
  }
  if (typeof value.method === 'string') return `${value.method.toUpperCase()} ${value.path ?? ''} · ${value.effect ?? ''}`
  return JSON.stringify(value).slice(0, 120)
}
const date = (value: string | number) => new Date(typeof value === 'number' ? value * 1000 : `${value.replace(' ', 'T')}Z`).toLocaleString('pt-BR')
const terminal = new Set(['completed', 'failed', 'denied', 'cancelled_confirmed', 'outcome_unknown'])

function Badge({ state }: { state: string }) {
  return <span className={`badge badge-${state}`}>{label(state)}</span>
}
function Empty({ message }: { message: string }) {
  return <div className="empty"><span>◇</span><h3>{message}</h3><p>As novas atividades aparecerão aqui automaticamente.</p></div>
}
function RequestTable({ rows, select }: { rows: RequestView[]; select: (id: string) => void }) {
  if (!rows.length) return <div className="panel"><Empty message="Nenhum pedido encontrado" /></div>
  return <div className="panel table-scroll"><table><thead><tr><th>Operação</th><th>Agente / sessão</th><th>Conexão</th><th>Estado</th><th>Quando</th><th /></tr></thead><tbody>
    {rows.map(row => <tr key={row.id}><td><strong>{row.operation_name}</strong><small className="mono">{short(row.id)}</small></td><td>{row.agent_name}<small className="mono">{short(row.session_id)}</small></td><td>{row.connection_name}</td><td><Badge state={row.state} /></td><td>{date(row.created_at)}</td><td><button className="table-button" onClick={() => select(row.id)} aria-label={`Abrir ${row.operation_name}`}>→</button></td></tr>)}
  </tbody></table></div>
}

function RiskAdvicePanel({ token, id }: { token: string; id: string }) {
  const [result, setResult] = useState<RiskAdvice | null>(null)
  const [loading, setLoading] = useState(false)
  const [error, setError] = useState(false)
  const requestAdvice = async () => {
    setLoading(true)
    setError(false)
    try {
      setResult(await api<RiskAdvice>(token, `/v1/console/requests/${encodeURIComponent(id)}/risk-advice`))
    } catch {
      setError(true)
    } finally {
      setLoading(false)
    }
  }
  return <section className="detail-section"><p className="eyebrow">PARECER OPCIONAL</p><p className="muted">Consulta um modelo local com categorias de risco. A decisão continua no motor de políticas.</p><button className="button outline" disabled={loading} onClick={() => void requestAdvice()}>{loading ? 'Consultando…' : 'Solicitar parecer'}</button>{error && <p className="warning">Não foi possível consultar o parecer.</p>}{result?.advice.status === 'disabled' && <p className="muted">Análise opcional desativada.</p>}{result?.advice.status === 'unavailable' && <p className="warning">Modelo indisponível. Decisão no início da consulta: {label(result.decision)}.</p>}{result?.advice.status === 'ready' && <div className="decision"><strong>Modelo: {label(result.advice.model_level ?? 'unclassified')} · risco determinístico: {label(result.advice.deterministic_level)}</strong><p>{result.advice.divergent ? 'Parecer divergente. ' : ''}Decisão no início da consulta: {label(result.decision)}. Confiança declarada: {Math.round((result.advice.confidence ?? 0) * 100)}%.</p><small>{result.advice.reason_codes.map(label).join(' · ')}</small></div>}</section>
}

function App() {
  const [token, setToken] = useState(() => sessionStorage.getItem('sentry_operator_token') ?? '')
  const [tokenInput, setTokenInput] = useState('')
  const [profile, setProfile] = useState<OperatorProfile | null>(null)
  const [dispatch, setDispatch] = useState<DispatchStatus | null>(null)
  const [controlMetrics, setControlMetrics] = useState<MetricsReport | null>(null)
  const [view, setView] = useState<View>('overview')
  const [connections, setConnections] = useState<Connection[]>([])
  const [requests, setRequests] = useState<RequestView[]>([])
  const [filter, setFilter] = useState({ state: '', connection_id: '', agent_id: '', session_id: '' })
  const [selected, setSelected] = useState<string | null>(null)
  const [detail, setDetail] = useState<RequestDetail | null>(null)
  const [events, setEvents] = useState<ProgressEvent[]>([])
  const [preview, setPreview] = useState<ResultPage | null>(null)
  const [connectionId, setConnectionId] = useState('')
  const [operations, setOperations] = useState<Operation[]>([])
  const [policy, setPolicy] = useState<PolicyView | null>(null)
  const [policyText, setPolicyText] = useState('')
  const [editing, setEditing] = useState('')
  const [revisions, setRevisions] = useState<RevisionView[]>([])
  const [simulationTarget, setSimulationTarget] = useState('')
  const [simulationParameters, setSimulationParameters] = useState('{}')
  const [simulation, setSimulation] = useState<SimulationVerdict | null>(null)
  const [simulationHistory, setSimulationHistory] = useState<SimulationVerdict[]>([])
  const [templateText, setTemplateText] = useState('')
  const [newConnection, setNewConnection] = useState({ kind: 'postgres', name: '', host: '127.0.0.1', port: 5432, database: '', username: '', password: '', test_target: false })
  const [newHttpConnection, setNewHttpConnection] = useState({ name: '', scheme: 'http', host: '127.0.0.1', port: 8081, base_path: '/api', password: '' })
  const [newSqlConnection, setNewSqlConnection] = useState({ name: '', host: '127.0.0.1', port: 1433, database: '', username: '', password: '', test_target: false })
  const [newSqliteConnection, setNewSqliteConnection] = useState({ name: '', path: '' })
  const [newMongoConnection, setNewMongoConnection] = useState({ name: '', host: '127.0.0.1', port: 27017, database: '', username: '', password: '' })
  const [newKeyValueConnection, setNewKeyValueConnection] = useState({ kind: 'redis', name: '', host: '127.0.0.1', port: 6379, password: '' })
  const [newElasticsearchConnection, setNewElasticsearchConnection] = useState({ name: '', host: '127.0.0.1', port: 9200, username: '', password: '' })
  const [grant, setGrant] = useState({ connection_id: '', identity_id: '', role: 'execute' })
  const [newOperationName, setNewOperationName] = useState('')
  const [newOperationTemplate, setNewOperationTemplate] = useState(JSON.stringify({ table: 'approved_table', columns: ['id'], parameters: [], limit: 100, transform_version: 1, transform: { kind: 'rows' } }, null, 2))
  const [notice, setNotice] = useState('')
  const [busy, setBusy] = useState(false)
  const [notificationPermission, setNotificationPermission] = useState(typeof Notification === 'undefined' ? 'unsupported' : Notification.permission)
  const seen = useRef(new Set<string>(JSON.parse(sessionStorage.getItem('sentry_notice_keys') ?? '[]') as string[]))
  const admin = profile?.roles.includes('administer') ?? false

  const refresh = useCallback(async () => {
    if (!token) return
    const rows = await api<RequestView[]>(token, requestQuery(filter))
    rows.forEach(row => {
      const key = `${row.id}:${row.state}`
      if (seen.current.has(key)) return
      seen.current.add(key)
      if (row.state === 'awaiting_approval' || row.state === 'failed') {
        const message = `${row.operation_name} · ${label(row.state)}`
        setNotice(message)
        if (typeof Notification !== 'undefined' && Notification.permission === 'granted') new Notification('Sentry', { body: message, tag: key })
      }
    })
    sessionStorage.setItem('sentry_notice_keys', JSON.stringify([...seen.current].slice(-300)))
    setRequests(rows)
  }, [token, filter])

  useEffect(() => {
    if (!token) return
    let live = true
    Promise.all([api<OperatorProfile>(token, '/v1/console/me'), api<Connection[]>(token, '/v1/console/connections')])
      .then(([person, links]) => { if (live) { setProfile(person); setConnections(links); setConnectionId(current => current || links[0]?.id || '') } })
      .catch(() => { if (live) { setProfile(null); setNotice('Token inválido ou gateway indisponível.') } })
    return () => { live = false }
  }, [token])
  useEffect(() => {
    if (!token || !admin) return
    let live = true
    const load = async () => {
      try {
        const [status, metrics] = await Promise.all([api<DispatchStatus>(token, '/v1/control/dispatch'), api<MetricsReport>(token, '/v1/control/metrics')])
        if (live) { setDispatch(status); setControlMetrics(metrics) }
      } catch { if (live) setDispatch(null) }
    }
    void load()
    const timer = window.setInterval(() => void load(), 5000)
    return () => { live = false; window.clearInterval(timer) }
  }, [token, admin])
  useEffect(() => {
    if (!profile || !token) return
    const first = window.setTimeout(() => void refresh().catch(() => setNotice('Falha ao atualizar pedidos.')), 0)
    const timer = window.setInterval(() => void refresh().catch(() => setNotice('Falha ao atualizar pedidos.')), 5000)
    return () => { window.clearTimeout(first); window.clearInterval(timer) }
  }, [profile, token, refresh])
  useEffect(() => {
    if (!token || !connectionId || view !== 'operations') return
    Promise.all([api<Operation[]>(token, `/v1/console/connections/${connectionId}/operations`), api<PolicyView>(token, `/v1/console/connections/${connectionId}/policy`)])
      .then(([items, rules]) => { setOperations(items); setPolicy(rules); setPolicyText(JSON.stringify(rules.policy, null, 2)) })
      .catch(() => setNotice('Falha ao carregar operações.'))
  }, [token, connectionId, view])
  useEffect(() => {
    if (!token || !editing) return
    Promise.all([
      api<RevisionView[]>(token, `/v1/console/operations/${editing}/revisions`),
      api<SimulationVerdict[]>(token, `/v1/console/operations/${editing}/simulations`),
    ])
      .then(([items, runs]) => { setRevisions(items); setSimulationHistory(runs) })
      .catch(() => setNotice('Falha ao carregar revisões.'))
  }, [token, editing, operations])
  // The desktop tray opens `#request=<id>` to show that request's details.
  useEffect(() => {
    if (!token) return
    const fromHash = () => {
      const id = new URLSearchParams(window.location.hash.slice(1)).get('request')
      if (id) { setDetail(null); setEvents([]); setPreview(null); setSelected(id) }
    }
    fromHash()
    window.addEventListener('hashchange', fromHash)
    return () => window.removeEventListener('hashchange', fromHash)
  }, [token])

  useEffect(() => {
    if (!token || !selected) return
    const controller = new AbortController()
    let last = 0
    const load = async () => {
      const [record, history] = await Promise.all([api<RequestDetail>(token, `/v1/console/requests/${selected}`), api<ProgressEvent[]>(token, `/v1/requests/${selected}/events`)])
      if (controller.signal.aborted) return
      setDetail(record); setEvents(history)
      last = Math.max(last, 0, ...history.map(event => event.sequence))
      if (record.state === 'completed') {
        const page = await api<ResultPage>(token, `/v1/results/${selected}/page?limit=10&max_bytes=4096`)
        if (!controller.signal.aborted) setPreview(page)
      } else setPreview(null)
      void refresh().catch(() => {})
    }
    void load().catch(() => setNotice('Falha ao carregar detalhes.'))
    const listen = async () => {
      while (!controller.signal.aborted) {
        try { await followProgress(token, selected, last, event => { if (event.sequence > last) { last = event.sequence; void load().catch(() => {}) } }, controller.signal) }
        catch { /* Recover from the durable events endpoint. */ }
        if (!controller.signal.aborted) await new Promise(resolve => window.setTimeout(resolve, 1500))
      }
    }
    void listen()
    return () => controller.abort()
  }, [token, selected, refresh])

  const login = (event: FormEvent) => { event.preventDefault(); if (tokenInput.trim()) { sessionStorage.setItem('sentry_operator_token', tokenInput.trim()); setToken(tokenInput.trim()); setTokenInput(''); setNotice('') } }
  const logout = () => { sessionStorage.removeItem('sentry_operator_token'); setToken(''); setProfile(null); setSelected(null); setRequests([]) }
  const decide = async (approve: boolean) => {
    if (!selected) return
    setBusy(true)
    try { await post(token, `/v1/requests/${selected}/${approve ? 'approve' : 'deny'}`); setNotice(approve ? 'Aprovação registrada.' : 'Recusa registrada.') }
    catch { setNotice('Este pedido pode já ter sido decidido. Estado atualizado.') }
    finally { setBusy(false); setDetail(await api<RequestDetail>(token, `/v1/console/requests/${selected}`).catch(() => null)); void refresh() }
  }
  const cancel = async () => {
    if (!selected) return
    setBusy(true)
    try { await post(token, `/v1/requests/${selected}/cancel`); setNotice('Cancelamento solicitado. Aguarde a confirmação do destino.') }
    catch { setNotice('Não foi possível solicitar cancelamento.') }
    finally { setBusy(false) }
  }
  const toggleDispatch = async () => {
    if (!dispatch) return
    setBusy(true)
    try {
      const next = await post<DispatchStatus>(token, `/v1/control/dispatch/${dispatch.suspended ? 'resume' : 'suspend'}`)
      setDispatch(next)
      setNotice(next.suspended ? `Despacho suspenso. ${next.cancelled_before_dispatch} pedidos retirados da fila; cancelamento solicitado para ${next.cancel_requested} ativos.` : 'Despacho retomado e auditado. Pedidos cancelados não serão repetidos automaticamente.')
      void refresh()
    } catch { setNotice('Não foi possível alterar o despacho. Atualize o estado antes de tentar novamente.') }
    finally { setBusy(false) }
  }
  const addConnection = async (event: FormEvent) => {
    event.preventDefault(); setBusy(true)
    try {
      const { kind, name, password, test_target, ...endpoint } = newConnection
      const record = await post<Connection>(token, '/v1/connections', { kind, name, endpoint, password, test_target })
      setConnections(current => [...current, record]); setConnectionId(record.id)
      setNewConnection({ kind: 'postgres', name: '', host: '127.0.0.1', port: 5432, database: '', username: '', password: '', test_target: false })
      setNotice('Conexão criada. Configure concessões e política antes de executar.')
    } catch { setNotice('Falha ao criar conexão. Confira os campos e permissões.') }
    finally { setBusy(false) }
  }
  const addHttpConnection = async (event: FormEvent) => {
    event.preventDefault(); setBusy(true)
    try {
      const { name, password, ...endpoint } = newHttpConnection
      const record = await post<Connection>(token, '/v1/connections', { kind: 'http', name, endpoint, password })
      setConnections(current => [...current, record]); setConnectionId(record.id)
      setNewHttpConnection({ name: '', scheme: 'http', host: '127.0.0.1', port: 8081, base_path: '/api', password: '' })
      setNotice('Destino HTTP criado. Defina uma operação e sua política antes de executar.')
    } catch { setNotice('Falha ao criar destino HTTP. Use um IP explícito e caminho base seguro.') }
    finally { setBusy(false) }
  }
  const addSqlConnection = async (event: FormEvent) => {
    event.preventDefault(); setBusy(true)
    try {
      const { name, password, test_target, ...endpoint } = newSqlConnection
      const record = await post<Connection>(token, '/v1/connections', { kind: 'sql_server', name, endpoint, password, test_target })
      setConnections(current => [...current, record]); setConnectionId(record.id)
      setNewSqlConnection({ name: '', host: '127.0.0.1', port: 1433, database: '', username: '', password: '', test_target: false })
      setNotice('Destino SQL Server criado. Defina operações e política antes de executar.')
    } catch { setNotice('Falha ao criar destino SQL Server. Use um host local e credenciais válidas.') }
    finally { setBusy(false) }
  }
  const addSqliteConnection = async (event: FormEvent) => {
    event.preventDefault(); setBusy(true)
    try {
      const record = await post<Connection>(token, '/v1/connections', { kind: 'sqlite', name: newSqliteConnection.name, endpoint: { path: newSqliteConnection.path } })
      setConnections(current => [...current, record]); setConnectionId(record.id)
      setNewSqliteConnection({ name: '', path: '' })
      setNotice('Arquivo SQLite externo autorizado. Defina operações e política antes de executar.')
    } catch { setNotice('Falha ao criar destino SQLite. Confira a raiz de arquivos permitida e o caminho.') }
    finally { setBusy(false) }
  }
  const addMongoConnection = async (event: FormEvent) => {
    event.preventDefault(); setBusy(true)
    try {
      const { name, password, ...endpoint } = newMongoConnection
      const record = await post<Connection>(token, '/v1/connections', { kind: 'mongo', name, endpoint, password })
      setConnections(current => [...current, record]); setConnectionId(record.id)
      setNewMongoConnection({ name: '', host: '127.0.0.1', port: 27017, database: '', username: '', password: '' })
      setNotice('Destino MongoDB criado. Defina operações e política antes de executar.')
    } catch { setNotice('Falha ao criar destino MongoDB. Use endereço local e credenciais válidas.') }
    finally { setBusy(false) }
  }
  const addKeyValueConnection = async (event: FormEvent) => {
    event.preventDefault(); setBusy(true)
    try {
      const { kind, name, password, ...endpoint } = newKeyValueConnection
      const record = await post<Connection>(token, '/v1/connections', { kind, name, endpoint, password })
      setConnections(current => [...current, record]); setConnectionId(record.id)
      setNewKeyValueConnection({ kind: 'redis', name: '', host: '127.0.0.1', port: 6379, password: '' })
      setNotice('Destino de chave e valor criado. Defina comandos permitidos e política antes de executar.')
    } catch { setNotice('Falha ao criar destino. Use endereço local e senha para Redis.') }
    finally { setBusy(false) }
  }
  const addElasticsearchConnection = async (event: FormEvent) => {
    event.preventDefault(); setBusy(true)
    try {
      const { name, password, ...endpoint } = newElasticsearchConnection
      const record = await post<Connection>(token, '/v1/connections', { kind: 'elasticsearch', name, endpoint: { ...endpoint, username: endpoint.username || null }, password })
      setConnections(current => [...current, record]); setConnectionId(record.id)
      setNewElasticsearchConnection({ name: '', host: '127.0.0.1', port: 9200, username: '', password: '' })
      setNotice('Índice Elasticsearch criado. Defina consulta e política antes de executar.')
    } catch { setNotice('Falha ao criar destino Elasticsearch. Use um IP local e credencial compatível.') }
    finally { setBusy(false) }
  }
  const testConnection = async (id: string) => {
    try {
      const result = await post<{ ok: boolean }>(token, `/v1/connections/${id}/test`)
      setNotice(result.ok ? 'Conexão validada pelo worker.' : 'O worker não conseguiu acessar o destino.')
    } catch { setNotice('Falha ao testar a conexão.') }
  }
  const grantRole = async (event: FormEvent) => {
    event.preventDefault(); setBusy(true)
    try {
      await post(token, `/v1/connections/${grant.connection_id}/grants`, { identity_id: grant.identity_id, role: grant.role })
      setNotice('Concessão registrada. A identidade já pode usar o papel autorizado.')
      setGrant({ ...grant, identity_id: '' })
    } catch { setNotice('Falha ao conceder acesso. Confira identidade, papel e conexão.') }
    finally { setBusy(false) }
  }
  const createOperation = async (event: FormEvent) => {
    event.preventDefault(); setBusy(true)
    try {
      await post(token, `/v1/connections/${connectionId}/operations`, { name: newOperationName, template: JSON.parse(newOperationTemplate) })
      setOperations(await api<Operation[]>(token, `/v1/console/connections/${connectionId}/operations`))
      setNewOperationName('')
      setNotice('Operação criada. Publique uma política para definir quando a revisão poderá executar.')
    } catch { setNotice('Falha ao criar operação. Verifique o template e a conexão.') }
    finally { setBusy(false) }
  }
  const revise = async () => {
    setBusy(true)
    try {
      const record = await post<{ revision: number }>(token, `/v1/operations/${editing}/revisions`, JSON.parse(templateText))
      setOperations(await api<Operation[]>(token, `/v1/console/connections/${connectionId}/operations`))
      setNotice(`Revisão ${record.revision} criada. Novos pedidos passam novamente pela avaliação de política.`)
    } catch { setNotice('Falha ao criar revisão. Verifique o template JSON.') }
    finally { setBusy(false) }
  }
  const simulate = async () => {
    const revision = operations.find(item => item.id === editing)?.current_revision
    if (!revision || !simulationTarget) return
    setBusy(true); setSimulation(null)
    try {
      const verdict = await post<SimulationVerdict>(token, `/v1/operations/${editing}/revisions/${revision}/simulate`, {
        test_connection_id: simulationTarget,
        parameters: JSON.parse(simulationParameters),
      })
      setSimulation(verdict)
      setSimulationHistory(current => [verdict, ...current])
      setNotice(`Simulação ${label(verdict.outcome)} no destino de teste.`)
    } catch { setNotice('Falha na simulação. Confira o destino de teste, os parâmetros e as permissões.') }
    finally { setBusy(false) }
  }
  const publishPolicy = async () => {
    setBusy(true)
    try {
      const record = await post<{ version: number }>(token, `/v1/connections/${connectionId}/policy`, JSON.parse(policyText))
      setPolicy(await api<PolicyView>(token, `/v1/console/connections/${connectionId}/policy`))
      setNotice(`Política v${record.version} registrada. Resultados da versão anterior ficam indisponíveis.`)
    } catch { setNotice('Falha ao criar política. Confira regras e revisões.') }
    finally { setBusy(false) }
  }

  const pending = requests.filter(row => row.state === 'awaiting_approval')
  const running = requests.filter(row => row.state === 'queued' || row.state === 'executing')
  const complete = requests.filter(row => row.state === 'completed')
  const attention = requests.filter(row => terminal.has(row.state) && row.state !== 'completed')
  const currentRows = view === 'approvals' ? pending : view === 'executions' ? running : requests
  const openRequest = (id: string) => { setDetail(null); setEvents([]); setPreview(null); setSelected(id) }

  if (!profile) return <div className="login-shell"><form className="login-card" onSubmit={login}>
    <img src="/console/logo.svg" alt="Sentry — AI Execution Gateway" />
    <p className="eyebrow">CONSOLE DE OPERAÇÕES</p><h1>Controle cada execução com clareza.</h1>
    <p className="muted">Entre com seu token de operador para revisar aprovações, acompanhar trabalhos e consultar a trilha auditável.</p>
    <label htmlFor="token">Token de operador</label><input id="token" type="password" autoComplete="off" value={tokenInput} onChange={event => setTokenInput(event.target.value)} required placeholder="Cole seu token" />
    <button className="button primary" type="submit">Acessar console →</button>{notice && <p role="alert" className="form-error">{notice}</p>}
    <small>Confie no agente. Controle a execução.</small>
  </form></div>

  return <div className="app-shell">
    <aside className="sidebar"><div className="brand"><img src="/console/logo.svg" alt="Sentry — AI Execution Gateway" /></div><p className="sidebar-label">WORKSPACE</p>
      <nav aria-label="Navegação principal">{nav.map(item => <button key={item.id} className={`nav-item ${view === item.id ? 'active' : ''}`} onClick={() => setView(item.id)}><span>{item.icon}</span>{item.title}{item.id === 'approvals' && pending.length > 0 && <strong>{pending.length}</strong>}</button>)}</nav>
      <div className="sidebar-footer"><span className="online-dot" /> Gateway conectado<small>Contrato REST v1</small></div>
    </aside>
    <div className="workspace"><header className="topbar"><div><p className="eyebrow">SENTRY / {nav.find(item => item.id === view)?.title.toUpperCase()}</p><h1>{nav.find(item => item.id === view)?.title}</h1></div><div className="top-actions"><span className="operator">Operador <b>{short(profile.id)}</b></span><button className="button subtle" onClick={logout}>Sair</button></div></header>
      {notice && <div className="notice" role="status">{notice}<button onClick={() => setNotice('')} aria-label="Fechar aviso">×</button></div>}
      <main className="content">
        {view === 'overview' && <><Heading eyebrow="PAINEL DE CONTROLE" title="Seu gateway, sob supervisão." subtitle="Decisões, trabalhos e resultados em um só lugar." refresh={() => void refresh()} /><div className="metrics"><Metric title="Aguardando decisão" value={pending.length} note="Revisão humana pendente" tone="cyan" /><Metric title="Em andamento" value={running.length} note="Fila e execução" tone="blue" /><Metric title="Concluídos" value={complete.length} note="Últimos 100 pedidos" tone="green" /><Metric title="Falhas e bloqueios" value={attention.length} note="Requerem atenção" tone="amber" /></div><div className="section-heading"><div><p className="eyebrow">ATIVIDADE RECENTE</p><h3>Pedidos mais recentes</h3></div><button className="text-button" onClick={() => setView('history')}>Ver histórico →</button></div><RequestTable rows={requests.slice(0, 12)} select={openRequest} /></>}
        {view === 'overview' && admin && <section className="panel form-panel"><p className="eyebrow">PROTEÇÃO CONTRA SOBRECARGA</p><h3>Despacho {dispatch?.suspended ? 'suspenso' : 'ativo'}</h3><p className="muted">Suspender retira pedidos da fila e solicita cancelamento dos ativos. A retomada é auditada e não repete pedidos cancelados.</p><button className="button primary" disabled={busy || !dispatch} onClick={() => void toggleDispatch()}>{dispatch?.suspended ? 'Retomar despacho' : 'Suspender despacho'}</button>{controlMetrics && <p className="muted">SQLite: p95 de commit {controlMetrics.samples.find(sample => sample.name === 'sqlite_commit')?.p95_ms ?? 0} ms · p95 de espera por escrita {controlMetrics.samples.find(sample => sample.name === 'sqlite_write_wait')?.p95_ms ?? 0} ms · WAL {(controlMetrics.wal_bytes / 1024).toFixed(0)} KiB</p>}</section>}
        {['approvals', 'executions', 'history'].includes(view) && <><Heading eyebrow={view === 'approvals' ? 'CENTRO DE DECISÃO' : view === 'executions' ? 'MONITOR EM TEMPO REAL' : 'TRILHA AUDITÁVEL'} title={view === 'approvals' ? 'Pedidos que precisam de você.' : view === 'executions' ? 'Trabalhos em movimento.' : 'Cada decisão, reconstruída.'} subtitle="Selecione um pedido para ver destino, regra, progresso e resultado permitido." refresh={() => void refresh()} />
          {view === 'history' && <div className="filters"><select aria-label="Estado" value={filter.state} onChange={event => setFilter({ ...filter, state: event.target.value })}><option value="">Todos os estados</option>{['awaiting_approval', 'queued', 'executing', 'completed', 'denied', 'failed', 'cancelled_confirmed', 'outcome_unknown'].map(state => <option key={state} value={state}>{label(state)}</option>)}</select><select aria-label="Conexão" value={filter.connection_id} onChange={event => setFilter({ ...filter, connection_id: event.target.value })}><option value="">Todas as conexões</option>{connections.map(connection => <option key={connection.id} value={connection.id}>{connection.name}</option>)}</select><input aria-label="ID do agente" placeholder="ID do agente" value={filter.agent_id} onChange={event => setFilter({ ...filter, agent_id: event.target.value })} /><input aria-label="ID da sessão" placeholder="ID da sessão" value={filter.session_id} onChange={event => setFilter({ ...filter, session_id: event.target.value })} /></div>}
          <RequestTable rows={currentRows} select={openRequest} /></>}
        {view === 'connections' && <><Heading eyebrow="DESTINOS AUTORIZADOS" title="Conexões sob controle." subtitle="Credenciais ficam no cofre. O console mostra somente o destino." /><div className="cards">{connections.map(connection => <article className="panel card" key={connection.id}><span className="card-icon">⌘</span><div><h3>{connection.name}</h3><p className="muted">{connection.kind.toUpperCase()} · {destination(connection.endpoint)}</p><p>{connection.test_target ? "Ambiente de teste" : "Destino de produção"}</p><button className="text-button" onClick={() => { setConnectionId(connection.id); setView('operations') }}>Ver operações e política →</button></div></article>)}</div>{admin && <form className="panel form-panel" onSubmit={addConnection}><p className="eyebrow">ADMINISTRAÇÃO</p><h3>Adicionar conexão PostgreSQL</h3><div className="form-grid"><Field title="Nome" value={newConnection.name} change={value => setNewConnection({ ...newConnection, name: value })} /><Field title="Host" value={newConnection.host} change={value => setNewConnection({ ...newConnection, host: value })} /><Field title="Porta" value={String(newConnection.port)} change={value => setNewConnection({ ...newConnection, port: Number(value) })} type="number" /><Field title="Banco" value={newConnection.database} change={value => setNewConnection({ ...newConnection, database: value })} /><Field title="Usuário" value={newConnection.username} change={value => setNewConnection({ ...newConnection, username: value })} /><Field title="Senha" value={newConnection.password} change={value => setNewConnection({ ...newConnection, password: value })} type="password" /></div><label className="field"><input type="checkbox" checked={newConnection.test_target} onChange={event => setNewConnection({ ...newConnection, test_target: event.target.checked })} /> Ambiente segregado de teste</label><button className="button primary" disabled={busy}>Criar conexão</button></form>}</>}
        {view === 'operations' && <><Heading eyebrow="CONTRATOS IMUTÁVEIS" title="Operações e políticas." subtitle="Uma edição cria nova revisão, que volta a passar pela avaliação de política." /><div className="filters"><select aria-label="Conexão das operações" value={connectionId} onChange={event => { setConnectionId(event.target.value); setEditing('') }}><option value="">Selecione uma conexão</option>{connections.map(connection => <option key={connection.id} value={connection.id}>{connection.name}</option>)}</select><span className="version">Política v{policy?.version ?? '—'}</span></div><div className="cards">{operations.map(operation => <article key={operation.id} className="panel card operation-card"><span className="version">Revisão {operation.current_revision}</span><h3>{operation.name}</h3><p className="muted">{templateSummary(operation.template)}</p><p className="mono muted">{short(operation.id)}</p><button className="button outline" onClick={() => { setEditing(operation.id); setTemplateText(JSON.stringify(operation.template, null, 2)) }}>Revisar template</button></article>)}</div>{editing && <div className="panel form-panel"><p className="eyebrow">EDITOR DE OPERAÇÃO</p><h3>Nova revisão de {operations.find(item => item.id === editing)?.name}</h3><p className="muted">A revisão anterior permanece auditável.</p><textarea aria-label="Template JSON" className="code-editor" rows={14} spellCheck={false} value={templateText} onChange={event => setTemplateText(event.target.value)} /><button className="button primary" disabled={busy || !admin} onClick={() => void revise()}>Criar revisão</button></div>}{policy && <div className="panel form-panel"><p className="eyebrow">POLÍTICA VERSIONADA</p><h3>Regras e inspeção do resultado</h3><p className="muted">Autorize a revisão desejada e defina os campos que podem sair do gateway.</p><textarea aria-label="Política JSON" className="code-editor" rows={12} spellCheck={false} value={policyText} onChange={event => setPolicyText(event.target.value)} /><button className="button primary" disabled={busy || !admin} onClick={() => void publishPolicy()}>Publicar nova política</button></div>}</>}
        {view === 'operations' && editing && <div className="panel form-panel">
          <p className="eyebrow">HISTÓRICO DO CATÁLOGO</p>
          <h3>Revisões e análise de risco</h3>
          <p className="muted">O parecer informa a revisão; somente a política e a decisão autorizam a execução.</p>
          <ol className="timeline">{revisions.filter(item => item.operation_id === editing).map(item => <li key={item.revision}><span /><div>
            <strong>Revisão {item.revision} · risco {label(item.risk.level)}</strong>
            <small>{date(item.created_at)} · autor {item.author_id ? short(item.author_id) : 'legado'}</small>
            <small>Alterações: {item.changed_fields.length ? item.changed_fields.join(', ') : 'revisão inicial'}</small>
            <small>Destino {destination(item.destination)} · {templateSummary(item.template)}</small>
            <small>{item.risk.capacity} · {item.risk.scope} · {item.risk.effect}</small>
          </div></li>)}</ol>
        </div>}
        {view === 'operations' && editing && !['sql_server', 'sqlite', 'mongo', 'redis', 'memcached', 'elasticsearch'].includes(connections.find(item => item.id === connectionId)?.kind ?? '') && <div className="panel form-panel">
          <p className="eyebrow">SIMULAÇÃO SEGREGADA</p><h3>Executar amostra no destino de teste</h3>
          <p className="muted">Usa somente credenciais da conexão de teste. A amostra é limitada a 1.000 linhas e nunca autoriza a operação.</p>
          <label className="field">Destino de teste<select value={simulationTarget} onChange={event => setSimulationTarget(event.target.value)}>
            <option value="">Selecione uma conexão de teste</option>
            {connections.filter(item => item.test_target && item.id !== connectionId && item.kind === connections.find(source => source.id === connectionId)?.kind).map(item => <option key={item.id} value={item.id}>{item.name} · {destination(item.endpoint)}</option>)}
          </select></label>
          <textarea aria-label="Parâmetros da simulação em JSON" className="code-editor" rows={4} spellCheck={false} value={simulationParameters} onChange={event => setSimulationParameters(event.target.value)} />
          <button className="button outline" disabled={busy || !simulationTarget} onClick={() => void simulate()}>Simular revisão atual</button>
          {simulation && simulation.operation_id === editing && <p className="muted">Resultado: {label(simulation.outcome)} · {simulation.inspected_rows} linhas inspecionadas · limite {simulation.sampled_limit}. Efeito: {label(simulation.predicted_effect)}. Desconhecido: {simulation.unknowns.map(label).join(', ')}.</p>}
          {simulationHistory.filter(item => item.operation_id === editing).length > 0 && <ol className="timeline">{simulationHistory.filter(item => item.operation_id === editing).map(item => <li key={item.id}><span /><div><strong>Simulação da revisão {item.revision} · {label(item.outcome)}</strong><small>{item.inspected_rows} linhas · política v{item.policy_version} · destino {short(item.test_connection_id)}</small></div></li>)}</ol>}
        </div>}
        {view === 'operations' && editing && connections.find(item => item.id === connectionId)?.kind === 'sql_server' && <div className="panel form-panel"><p className="eyebrow">CAPACIDADE SQL SERVER</p><p className="muted">Leituras parametrizadas e cancelamento confirmado no servidor estão disponíveis. A simulação segregada deste conector ainda não está disponível.</p></div>}
        {view === 'operations' && editing && connections.find(item => item.id === connectionId)?.kind === 'sqlite' && <div className="panel form-panel"><p className="eyebrow">CAPACIDADE SQLITE</p><p className="muted">Somente leitura de arquivos dentro da raiz autorizada. O motor local confirma interrupção, mas a simulação segregada ainda não está disponível.</p></div>}
        {view === 'operations' && editing && connections.find(item => item.id === connectionId)?.kind === 'mongo' && <div className="panel form-panel"><p className="eyebrow">CAPACIDADE MONGODB</p><p className="muted">Leitura com campos projetados e filtros tipados; contagem agrupada limitada pela varredura declarada. O cancelamento interrompe a entrega local após a chamada atual do driver. A simulação segregada ainda não está disponível.</p></div>}
        {view === 'operations' && editing && ['redis', 'memcached'].includes(connections.find(item => item.id === connectionId)?.kind ?? '') && <div className="panel form-panel"><p className="eyebrow">CAPACIDADE CHAVE E VALOR</p><p className="muted">Somente GET; Redis também aceita MGET. Prefixo, quantidade de chaves, tamanho por valor e tempo são fixados no template. O cancelamento interrompe a entrega local, sem confirmação remota. A simulação segregada ainda não está disponível.</p></div>}
        {view === 'operations' && editing && connections.find(item => item.id === connectionId)?.kind === 'elasticsearch' && <div className="panel form-panel"><p className="eyebrow">CAPACIDADE ELASTICSEARCH</p><p className="muted">Busca em um índice, página de até 100 resultados e janela até 1.000. Projeção e filtros são declarados; agregação terms limita buckets e tamanho por shard. O custo depende do índice. Cancelamento apenas local e simulação segregada indisponível.</p></div>}
        {view === 'connections' && admin && <form className="panel form-panel" onSubmit={addHttpConnection}>
          <p className="eyebrow">DESTINO HTTP</p><h3>Adicionar API REST</h3>
          <p className="muted">Use um IP explícito. Caminho e cabeçalhos de cada chamada são fixados na revisão da operação.</p>
          <div className="form-grid">
            <Field title="Nome" value={newHttpConnection.name} change={value => setNewHttpConnection({ ...newHttpConnection, name: value })} />
            <label className="field">Esquema<select value={newHttpConnection.scheme} onChange={event => setNewHttpConnection({ ...newHttpConnection, scheme: event.target.value })}><option value="http">HTTP</option><option value="https">HTTPS</option></select></label>
            <Field title="IP" value={newHttpConnection.host} change={value => setNewHttpConnection({ ...newHttpConnection, host: value })} />
            <Field title="Porta" value={String(newHttpConnection.port)} change={value => setNewHttpConnection({ ...newHttpConnection, port: Number(value) })} type="number" />
            <Field title="Caminho base" value={newHttpConnection.base_path} change={value => setNewHttpConnection({ ...newHttpConnection, base_path: value })} />
            <Field title="Token bearer" value={newHttpConnection.password} change={value => setNewHttpConnection({ ...newHttpConnection, password: value })} type="password" />
          </div><button className="button primary" disabled={busy}>Criar destino HTTP</button>
        </form>}
        {view === 'connections' && admin && <form className="panel form-panel" onSubmit={addSqlConnection}>
          <p className="eyebrow">DESTINO SQL SERVER</p><h3>Adicionar banco SQL Server</h3>
          <p className="muted">Use um host local e uma conta com permissão apenas de leitura.</p>
          <div className="form-grid">
            <Field title="Nome" value={newSqlConnection.name} change={value => setNewSqlConnection({ ...newSqlConnection, name: value })} />
            <Field title="Host" value={newSqlConnection.host} change={value => setNewSqlConnection({ ...newSqlConnection, host: value })} />
            <Field title="Porta" value={String(newSqlConnection.port)} change={value => setNewSqlConnection({ ...newSqlConnection, port: Number(value) })} type="number" />
            <Field title="Banco" value={newSqlConnection.database} change={value => setNewSqlConnection({ ...newSqlConnection, database: value })} />
            <Field title="Usuário" value={newSqlConnection.username} change={value => setNewSqlConnection({ ...newSqlConnection, username: value })} />
            <Field title="Senha" value={newSqlConnection.password} change={value => setNewSqlConnection({ ...newSqlConnection, password: value })} type="password" />
          </div><label className="field"><input type="checkbox" checked={newSqlConnection.test_target} onChange={event => setNewSqlConnection({ ...newSqlConnection, test_target: event.target.checked })} /> Ambiente segregado de teste</label><button className="button primary" disabled={busy}>Criar destino SQL Server</button>
        </form>}
        {view === 'connections' && admin && <form className="panel form-panel" onSubmit={addSqliteConnection}>
          <p className="eyebrow">DESTINO SQLITE</p><h3>Adicionar arquivo externo</h3>
          <p className="muted">O arquivo precisa estar na raiz permitida pelo serviço, fora do diretório privado do Sentry. Acesso somente leitura.</p>
          <div className="form-grid"><Field title="Nome" value={newSqliteConnection.name} change={value => setNewSqliteConnection({ ...newSqliteConnection, name: value })} /><Field title="Caminho absoluto" value={newSqliteConnection.path} change={value => setNewSqliteConnection({ ...newSqliteConnection, path: value })} /></div>
          <button className="button primary" disabled={busy}>Criar destino SQLite</button>
        </form>}
        {view === 'connections' && admin && <form className="panel form-panel" onSubmit={addMongoConnection}>
          <p className="eyebrow">DESTINO MONGODB</p><h3>Adicionar banco MongoDB</h3>
          <p className="muted">Use endereço local e uma conta com permissão apenas de leitura na coleção.</p>
          <div className="form-grid"><Field title="Nome" value={newMongoConnection.name} change={value => setNewMongoConnection({ ...newMongoConnection, name: value })} /><Field title="IP" value={newMongoConnection.host} change={value => setNewMongoConnection({ ...newMongoConnection, host: value })} /><Field title="Porta" value={String(newMongoConnection.port)} change={value => setNewMongoConnection({ ...newMongoConnection, port: Number(value) })} type="number" /><Field title="Banco" value={newMongoConnection.database} change={value => setNewMongoConnection({ ...newMongoConnection, database: value })} /><Field title="Usuário" value={newMongoConnection.username} change={value => setNewMongoConnection({ ...newMongoConnection, username: value })} /><Field title="Senha" value={newMongoConnection.password} change={value => setNewMongoConnection({ ...newMongoConnection, password: value })} type="password" /></div>
          <button className="button primary" disabled={busy}>Criar destino MongoDB</button>
        </form>}
        {view === 'connections' && admin && <form className="panel form-panel" onSubmit={addKeyValueConnection}>
          <p className="eyebrow">DESTINO CHAVE E VALOR</p><h3>Adicionar Redis ou Memcached</h3>
          <p className="muted">Use endereço local. Redis exige senha; Memcached usa apenas acesso local e não recebe credencial.</p>
          <div className="form-grid"><label className="field">Protocolo<select value={newKeyValueConnection.kind} onChange={event => setNewKeyValueConnection({ ...newKeyValueConnection, kind: event.target.value, port: event.target.value === 'redis' ? 6379 : 11211 })}><option value="redis">Redis</option><option value="memcached">Memcached</option></select></label><Field title="Nome" value={newKeyValueConnection.name} change={value => setNewKeyValueConnection({ ...newKeyValueConnection, name: value })} /><Field title="IP" value={newKeyValueConnection.host} change={value => setNewKeyValueConnection({ ...newKeyValueConnection, host: value })} /><Field title="Porta" value={String(newKeyValueConnection.port)} change={value => setNewKeyValueConnection({ ...newKeyValueConnection, port: Number(value) })} type="number" />{newKeyValueConnection.kind === 'redis' && <Field title="Senha" value={newKeyValueConnection.password} change={value => setNewKeyValueConnection({ ...newKeyValueConnection, password: value })} type="password" />}</div>
          <button className="button primary" disabled={busy}>Criar destino</button>
        </form>}
        {view === 'connections' && admin && <form className="panel form-panel" onSubmit={addElasticsearchConnection}>
          <p className="eyebrow">DESTINO ELASTICSEARCH</p><h3>Adicionar índice Elasticsearch</h3>
          <p className="muted">Use um IP local. A conta deve ter somente leitura no índice; conexão sem credencial exige isolamento de rede.</p>
          <div className="form-grid"><Field title="Nome" value={newElasticsearchConnection.name} change={value => setNewElasticsearchConnection({ ...newElasticsearchConnection, name: value })} /><Field title="IP" value={newElasticsearchConnection.host} change={value => setNewElasticsearchConnection({ ...newElasticsearchConnection, host: value })} /><Field title="Porta" value={String(newElasticsearchConnection.port)} change={value => setNewElasticsearchConnection({ ...newElasticsearchConnection, port: Number(value) })} type="number" /><Field title="Usuário opcional" value={newElasticsearchConnection.username} change={value => setNewElasticsearchConnection({ ...newElasticsearchConnection, username: value })} /><Field title="Senha" value={newElasticsearchConnection.password} change={value => setNewElasticsearchConnection({ ...newElasticsearchConnection, password: value })} type="password" /></div>
          <button className="button primary" disabled={busy}>Criar destino Elasticsearch</button>
        </form>}
        {view === 'connections' && admin && <form className="panel form-panel" onSubmit={grantRole}>
          <p className="eyebrow">ACESSO POR CONEXÃO</p><h3>Conceder papel a uma identidade</h3>
          <p className="muted">A identidade precisa possuir o papel antes da concessão.</p>
          <div className="form-grid">
            <label className="field">Conexão<select required value={grant.connection_id} onChange={event => setGrant({ ...grant, connection_id: event.target.value })}><option value="">Selecione</option>{connections.map(item => <option key={item.id} value={item.id}>{item.name}</option>)}</select></label>
            <Field title="ID da identidade" value={grant.identity_id} change={value => setGrant({ ...grant, identity_id: value })} />
            <label className="field">Papel<select value={grant.role} onChange={event => setGrant({ ...grant, role: event.target.value })}><option value="execute">Executar</option><option value="approve">Aprovar</option></select></label>
          </div><div className="actions"><button className="button primary" disabled={busy}>Conceder acesso</button>{['postgres', 'sql_server'].includes(connections.find(item => item.id === grant.connection_id)?.kind ?? '') ? <button className="button outline" type="button" disabled={!grant.connection_id} onClick={() => void testConnection(grant.connection_id)}>Testar destino</button> : <span className="muted">Teste de conexão indisponível para este conector.</span>}</div>
        </form>}
        {view === 'operations' && admin && connectionId && <form className="panel form-panel" onSubmit={createOperation}>
          <p className="eyebrow">NOVA OPERAÇÃO</p><h3>Definir consulta permitida</h3>
          <p className="muted">Use uma projeção limitada e parâmetros tipados. A nova operação só executa após sua política ser publicada.</p>
          <Field title="Nome da operação" value={newOperationName} change={setNewOperationName} />
          {connections.find(item => item.id === connectionId)?.kind === 'http' && <button className="button outline" type="button" onClick={() => setNewOperationTemplate(JSON.stringify({ method: 'get', path: '/items', headers: {}, parameters: [], response_fields: ['status'], max_request_bytes: 1024, max_response_bytes: 4096, timeout_ms: 1000, effect: 'read', send_idempotency_key: false }, null, 2))}>Inserir exemplo HTTP</button>}
          {connections.find(item => item.id === connectionId)?.kind === 'sql_server' && <button className="button outline" type="button" onClick={() => setNewOperationTemplate(JSON.stringify({ table: 'orders', columns: [{ name: 'id', kind: 'integer' }, { name: 'status', kind: 'text' }], parameters: [{ name: 'customer_id', column: 'customer_id', kind: 'integer' }], limit: 100, timeout_ms: 5000 }, null, 2))}>Inserir exemplo SQL Server</button>}
          {connections.find(item => item.id === connectionId)?.kind === 'sqlite' && <button className="button outline" type="button" onClick={() => setNewOperationTemplate(JSON.stringify({ table: 'orders', columns: [{ name: 'id', kind: 'integer' }, { name: 'status', kind: 'text' }], parameters: [{ name: 'customer_id', column: 'customer_id', kind: 'integer' }], limit: 100, timeout_ms: 5000 }, null, 2))}>Inserir exemplo SQLite</button>}
          {connections.find(item => item.id === connectionId)?.kind === 'mongo' && <button className="button outline" type="button" onClick={() => setNewOperationTemplate(JSON.stringify({ collection: 'orders', columns: [{ name: 'status', kind: 'text' }, { name: 'paid', kind: 'boolean' }], parameters: [{ name: 'customer_id', field: 'customer_id', kind: 'integer' }], limit: 100, timeout_ms: 5000 }, null, 2))}>Inserir exemplo MongoDB</button>}
          {['redis', 'memcached'].includes(connections.find(item => item.id === connectionId)?.kind ?? '') && <button className="button outline" type="button" onClick={() => setNewOperationTemplate(JSON.stringify({ command: connections.find(item => item.id === connectionId)?.kind === 'redis' ? 'mget' : 'get', key_prefix: 'orders:', max_keys: 8, max_value_bytes: 4096, timeout_ms: 1000 }, null, 2))}>Inserir exemplo de chaves</button>}
          {connections.find(item => item.id === connectionId)?.kind === 'elasticsearch' && <button className="button outline" type="button" onClick={() => setNewOperationTemplate(JSON.stringify({ index: 'orders-test', fields: [{ name: 'status', kind: 'text' }, { name: 'paid', kind: 'boolean' }], parameters: [{ name: 'customer_id', field: 'customer_id', kind: 'integer' }], from: 0, size: 20, timeout_ms: 3000 }, null, 2))}>Inserir exemplo Elasticsearch</button>}
          <textarea aria-label="Novo template JSON" className="code-editor" rows={10} spellCheck={false} value={newOperationTemplate} onChange={event => setNewOperationTemplate(event.target.value)} />
          <button className="button primary" disabled={busy}>Criar operação</button>
        </form>}
      </main></div>
    {selected && <div className="scrim" onClick={() => setSelected(null)}><aside className="drawer" role="dialog" aria-modal="true" aria-label="Detalhes do pedido" onClick={event => event.stopPropagation()}><div className="drawer-head"><div><p className="eyebrow">PEDIDO {short(selected)}</p><h2>{detail?.operation_name ?? 'Carregando…'}</h2></div><button className="close" onClick={() => setSelected(null)} aria-label="Fechar detalhes">×</button></div>{detail && <div className="drawer-body"><div className="drawer-state"><Badge state={detail.state} /><span>{date(detail.created_at)}</span></div><p className="purpose">{detail.purpose}</p><div className="detail-grid"><Detail title="Destino" value={destination(detail.endpoint)} /><Detail title="Agente" value={detail.agent_name} /><Detail title="Sessão" value={short(detail.session_id)} /><Detail title="Revisão" value={String(detail.revision)} /><Detail title="Risco" value={label(detail.risk.level)} /><Detail title="Regra" value={label(detail.rule_class)} /><Detail title="Política" value={`v${detail.policy_version}`} /><Detail title="Validade" value={date(detail.decision_valid_until_epoch)} /></div><section className="detail-section"><p className="eyebrow">PARÂMETROS PROTEGIDOS</p><div className="chips">{detail.protected_parameters.length ? detail.protected_parameters.map(name => <span key={name} className="chip">{name}: •••</span>) : <span className="muted">Nenhum parâmetro</span>}</div></section><RiskAdvicePanel key={selected} token={token} id={selected} />{detail.state === 'awaiting_approval' && <div className="decision"><strong>Decisão humana necessária</strong><p>Revise destino, regra e validade antes de autorizar.</p><div className="actions"><button className="button primary" disabled={busy} onClick={() => void decide(true)}>Aprovar</button><button className="button danger" disabled={busy} onClick={() => void decide(false)}>Recusar</button></div></div>}{['queued', 'executing'].includes(detail.state) && <div className="decision"><strong>Execução em andamento</strong><p>{cancellationDescription(connections.find(item => item.id === detail.connection_id)?.kind)}</p><button className="button outline" disabled={busy} onClick={() => void cancel()}>Solicitar cancelamento</button></div>}{events.some(event => event.kind === 'cancellation_requested') && detail.state !== 'cancelled_confirmed' && <p className="warning">Cancelamento solicitado; confirmação ainda pendente.</p>}<section className="detail-section"><p className="eyebrow">LINHA DO TEMPO</p><ol className="timeline">{events.map(event => <li key={event.id}><span /><div><strong>{label(event.kind)}</strong><small>{date(event.occurred_at)} · #{event.sequence}</small></div></li>)}</ol></section>{preview && <section className="detail-section"><p className="eyebrow">PRÉVIA INSPECIONADA</p><p className="muted">{preview.coverage.partial ? 'Cobertura parcial' : 'Cobertura completa'} · {preview.coverage.stored_rows} linhas · {preview.budget.bytes} bytes</p><pre className="preview">{JSON.stringify(preview.rows, null, 2)}</pre>{preview.next_cursor && <small>Há mais páginas disponíveis.</small>}</section>}<p className="correlation">Correlação {detail.correlation_id}</p></div>}</aside></div>}
    <button className="notification-button" disabled={notificationPermission === 'granted' || notificationPermission === 'unsupported'} onClick={async () => { if (typeof Notification !== 'undefined') setNotificationPermission(await Notification.requestPermission()) }}>{notificationPermission === 'granted' ? 'Notificações ativas' : 'Ativar notificações'}</button>
  </div>
}

function Heading({ eyebrow, title, subtitle, refresh }: { eyebrow: string; title: string; subtitle: string; refresh?: () => void }) { return <div className="page-heading"><div><p className="eyebrow">{eyebrow}</p><h2>{title}</h2><p className="muted">{subtitle}</p></div>{refresh && <button className="button outline" onClick={refresh}>↻ Atualizar</button>}</div> }
function Metric({ title, value, note, tone }: { title: string; value: number; note: string; tone: string }) { return <div className={`metric metric-${tone}`}><p>{title}</p><strong>{value}</strong><small>{note}</small></div> }
function Field({ title, value, change, type = 'text' }: { title: string; value: string; change: (value: string) => void; type?: string }) { return <label className="field">{title}<input required type={type} value={value} onChange={event => change(event.target.value)} /></label> }
function Detail({ title, value }: { title: string; value: string }) { return <div className="detail"><small>{title}</small><strong>{value}</strong></div> }

export default App
