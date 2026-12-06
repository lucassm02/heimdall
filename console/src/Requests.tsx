import { useEffect, useMemo, useRef, useState } from 'react'
import { api, post, type Connection, type RequestView, type RevisionView } from './api'
import { connectorName } from './connectors'
import { command, destination, label, relative } from './format'
import { Badge, CommandView, Empty, Parameters } from './ui'
import { commandSummary, commandText } from './commands'

export type Tab = 'pending' | 'running' | 'done' | 'problems' | 'all'
const tabs: { id: Tab; title: string; states: string[] | null }[] = [
  { id: 'pending', title: 'Aguardando você', states: ['awaiting_approval'] },
  { id: 'running', title: 'Executando', states: ['queued', 'executing'] },
  { id: 'done', title: 'Concluídos', states: ['completed'] },
  { id: 'problems', title: 'Recusados e falhas', states: ['denied', 'failed', 'outcome_unknown', 'cancelled_confirmed'] },
  { id: 'all', title: 'Todos', states: null },
]

/** Operation revisions keyed by `operation:revision`, fetched once per operation. */
function useRevisions(token: string, rows: RequestView[]) {
  const [revisions, setRevisions] = useState<Map<string, RevisionView>>(new Map())
  const asked = useRef(new Set<string>())
  useEffect(() => {
    for (const operation of new Set(rows.filter(row => !row.command).map(row => row.operation_id))) {
      if (asked.current.has(operation)) continue
      asked.current.add(operation)
      api<RevisionView[]>(token, `/v1/console/operations/${operation}/revisions`)
        .then(items => setRevisions(current => { const next = new Map(current); items.forEach(item => next.set(`${item.operation_id}:${item.revision}`, item)); return next }))
        .catch(() => asked.current.delete(operation))
    }
  }, [token, rows])
  return revisions
}

type Props = {
  token: string; rows: RequestView[]; pending: RequestView[]; connections: Connection[]; updatedAt: number | null; offline: boolean
  canDecide: boolean; open: (id: string) => void; refresh: () => void; notify: (message: string) => void; setup: () => void
}

export function Requests({ token, rows, pending, connections, updatedAt, offline, canDecide, open, refresh, notify, setup }: Props) {
  const [tab, setTab] = useState<Tab>('pending')
  const [connection, setConnection] = useState('')
  const [agent, setAgent] = useState('')
  const [deciding, setDeciding] = useState<Record<string, 'approve' | 'deny' | 'cancel'>>({})
  const all = useMemo(() => [...pending, ...rows.filter(row => !pending.some(item => item.id === row.id))], [rows, pending])
  const revisions = useRevisions(token, pending)
  const agents = useMemo(() => [...new Map(all.map(row => [row.agent_id, row.agent_name])).entries()], [all])
  const kind = (id: string) => connections.find(item => item.id === id)?.kind
  const matches = (row: RequestView) => (!connection || row.connection_id === connection) && (!agent || row.agent_id === agent)
  const visible = (id: Tab) => { const states = tabs.find(item => item.id === id)!.states; return all.filter(row => matches(row) && (!states || states.includes(row.state))) }
  const current = visible(tab)

  const title = (row: RequestView) => row.command ? commandSummary(row.parameters) : row.operation_name
  const decide = async (row: RequestView, approve: boolean, always = false) => {
    setDeciding(state => ({ ...state, [row.id]: approve ? 'approve' : 'deny' }))
    try {
      await post(token, `/v1/requests/${row.id}/${approve ? 'approve' : 'deny'}${always ? '?always=true' : ''}`)
      notify(always ? (approve ? 'Permitido sempre. Esse comando não vai mais pedir aprovação.' : 'Bloqueado sempre.') : approve ? `Aprovado: ${title(row)}` : `Recusado: ${title(row)}`)
    } catch { notify('Este pedido já foi decidido ou expirou. A lista foi atualizada.') }
    finally { refresh(); window.setTimeout(() => setDeciding(state => { const next = { ...state }; delete next[row.id]; return next }), 400) }
  }
  const cancel = async (row: RequestView) => {
    setDeciding(state => ({ ...state, [row.id]: 'cancel' }))
    try { await post(token, `/v1/requests/${row.id}/cancel`); notify('Cancelamento solicitado.') }
    catch { notify('Este pedido já terminou.') }
    finally { refresh(); setDeciding(state => { const next = { ...state }; delete next[row.id]; return next }) }
  }

  return <section className="page" aria-labelledby="requests-title">
    <header className="page-head">
      <div><h1 id="requests-title">Pedidos</h1></div>
      <Live updatedAt={updatedAt} offline={offline} refresh={refresh} />
    </header>
    <div className="toolbar">
      <div className="tabs" role="tablist" aria-label="Filtrar por estado">{tabs.map(item => { const count = visible(item.id).length; return <button key={item.id} role="tab" aria-selected={tab === item.id} className={`tab ${tab === item.id ? 'active' : ''} ${item.id === 'pending' && count ? 'tab-attention' : ''}`} onClick={() => setTab(item.id)}>{item.title}{item.id !== 'all' && <span className="count">{count}</span>}</button> })}</div>
      <div className="selects">
        <select aria-label="Conexão" value={connection} onChange={event => setConnection(event.target.value)}><option value="">Todas as conexões</option>{connections.map(item => <option key={item.id} value={item.id}>{item.name}</option>)}</select>
        <select aria-label="Agente" value={agent} onChange={event => setAgent(event.target.value)}><option value="">Todos os agentes</option>{agents.map(([id, name]) => <option key={id} value={id}>{name}</option>)}</select>
      </div>
    </div>

    {tab === 'pending' ? (current.length ? <ol className="tickets">{current.map(row => {
      const revision = revisions.get(`${row.operation_id}:${row.revision}`)
      const linked = connections.find(item => item.id === row.connection_id)
      const now = Date.now() / 1000
      const created = new Date(`${row.created_at.replace(' ', 'T')}Z`).getTime() / 1000
      const expiring = (row.deadline_epoch - now) < 0.2 * Math.max(1, row.deadline_epoch - created)
      return <li key={row.id} className={`ticket ${deciding[row.id] ? 'leaving' : ''}`}>
        <div className="ticket-head">
          <button className="link ticket-title" onClick={() => open(row.id)}>{row.command ? `Comando em ${row.connection_name}` : row.operation_name}</button>
          <span className="meta">{row.agent_name} · {relative(row.created_at)} · <span className={expiring ? 'expiring' : ''}>{row.deadline_epoch < now ? 'expirou' : 'expira'} {relative(row.deadline_epoch)}</span></span>
        </div>
        {row.purpose && <p className="ticket-purpose">{row.purpose}</p>}
        {row.command ? <CommandView value={commandText(row.parameters)} /> : <>
          <CommandView value={command(kind(row.connection_id), revision?.template)} loading={!revision && !!kind(row.connection_id)} />
          <Parameters values={row.parameters} />
        </>}
        <div className="ticket-foot">
          <span className="meta">{row.connection_name}{linked && ` · ${connectorName(linked.kind)} · ${destination(linked.endpoint)}`}{revision && revision.risk.level !== 'low' && ` · risco ${label(revision.risk.level)}`}</span>
          {canDecide && <div className="actions"><button className="button approve" disabled={!!deciding[row.id]} onClick={() => void decide(row, true)}>Aprovar</button>{row.command && <button className="button" disabled={!!deciding[row.id]} title="Aprova agora e não pergunta mais por este comando exato" onClick={() => void decide(row, true, true)}>Permitir sempre</button>}<button className="button deny" disabled={!!deciding[row.id]} onClick={() => void decide(row, false)}>Recusar</button></div>}
        </div>
      </li>
    })}</ol> : <Empty title="Nada esperando por você">
      <p>Quando um agente pedir algo que precisa de aprovação, o pedido aparece aqui e na bandeja do sistema.</p>
      {!connections.length && <button className="button primary" onClick={setup}>Configurar o Heimdall</button>}
    </Empty>) : (current.length ? <ul className="rows">{current.map(row => <li key={row.id} className={tab === 'running' && canDecide ? 'row-with-action' : undefined}><button className="row" onClick={() => open(row.id)}>
      <Badge state={row.state} />
      <span className="row-what"><strong className={row.command ? 'mono' : undefined}>{title(row)}</strong><span className="muted">{row.agent_name} em {row.connection_name}</span></span>
      <time className="muted" dateTime={row.created_at}>{relative(row.created_at)}</time>
    </button>{tab === 'running' && canDecide && <button className="button ghost small" disabled={!!deciding[row.id]} onClick={() => void cancel(row)}>{deciding[row.id] === 'cancel' ? 'Cancelando…' : 'Cancelar'}</button>}</li>)}</ul> : <Empty title={tab === 'running' ? 'Nada executando agora' : 'Nenhum pedido neste filtro'}><p>Os pedidos mais recentes aparecem aqui assim que mudam de estado.</p></Empty>)}
  </section>
}

function Live({ updatedAt, offline, refresh }: { updatedAt: number | null; offline: boolean; refresh: () => void }) {
  const [, tick] = useState(0)
  useEffect(() => { const timer = window.setInterval(() => tick(value => value + 1), 1000); return () => window.clearInterval(timer) }, [])
  const age = updatedAt ? Math.max(0, Math.round((Date.now() - updatedAt) / 1000)) : null
  return <button className={`live ${offline ? 'live-off' : ''}`} onClick={refresh} title="Atualizar agora">
    <span className="dot" aria-hidden="true" />{offline ? 'Gateway sem resposta' : age === null ? 'Conectando…' : age < 3 ? 'Ao vivo' : `Atualizado há ${age} s`}
  </button>
}
