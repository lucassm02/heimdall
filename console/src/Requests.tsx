import { useEffect, useMemo, useRef, useState } from 'react'
import { api, post, type Connection, type PatternView, type RequestView, type RevisionView } from './api'
import { connectorName } from './connectors'
import { command, destination, label, relative, riskName, riskTone } from './format'
import { confirmAction } from './confirm'
import { Badge, CommandView, DenyBox, Empty, Parameters } from './ui'
import { PatternRequests } from './Patterns'
import { BatchView } from './Batch'
import { confirmAlways } from './apis'
import { CallDetails } from './Calls'
import { commandSummary, commandText } from './commands'
import { t } from './i18n'

export type Tab = 'pending' | 'running' | 'done' | 'problems' | 'all'
const tabs: { id: Tab; title: string; states: string[] | null }[] = [
  { id: 'pending', title: t('Waiting for you'), states: ['awaiting_approval'] },
  { id: 'running', title: t('Running'), states: ['queued', 'executing'] },
  { id: 'done', title: t('Completed'), states: ['completed'] },
  { id: 'problems', title: t('Denied and failed'), states: ['denied', 'failed', 'outcome_unknown', 'cancelled_confirmed'] },
  { id: 'all', title: t('All'), states: null },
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
  token: string; rows: RequestView[]; pending: RequestView[]; patterns: PatternView[]; connections: Connection[]; updatedAt: number | null; offline: boolean
  canDecide: boolean; open: (id: string) => void; refresh: () => void; notify: (message: string) => void; setup: () => void
}

export function Requests({ token, rows, pending, patterns, connections, updatedAt, offline, canDecide, open, refresh, notify, setup }: Props) {
  const [tab, setTab] = useState<Tab>('pending')
  const [connection, setConnection] = useState('')
  const [agent, setAgent] = useState('')
  const [deciding, setDeciding] = useState<Record<string, 'approve' | 'deny' | 'cancel'>>({})
  const [denying, setDenying] = useState<string | null>(null)
  const all = useMemo(() => [...pending, ...rows.filter(row => !pending.some(item => item.id === row.id))], [rows, pending])
  const revisions = useRevisions(token, pending)
  const agents = useMemo(() => [...new Map(all.map(row => [row.agent_id, row.agent_name])).entries()], [all])
  const kind = (id: string) => connections.find(item => item.id === id)?.kind
  const matches = (row: RequestView) => (!connection || row.connection_id === connection) && (!agent || row.agent_id === agent)
  const visible = (id: Tab) => { const states = tabs.find(item => item.id === id)!.states; return all.filter(row => matches(row) && (!states || states.includes(row.state))) }
  const current = visible(tab)
  const single = current.filter(row => !row.batch)
  const asking = patterns.filter(item => (!connection || item.connection_id === connection) && (!agent || item.agent_id === agent))

  const title = (row: RequestView) => row.batch ? t('Batch of {count} to {destination}', { count: row.batch.count.toLocaleString(), destination: row.batch.destination || row.connection_name }) : row.call ? row.call.title || row.call.name : row.command ? commandSummary(row.parameters) : row.operation_name
  const decide = async (row: RequestView, approve: boolean, always = false, comment = '') => {
    if (always && row.call && !await confirmAlways(row)) return
    setDenying(null)
    setDeciding(state => ({ ...state, [row.id]: approve ? 'approve' : 'deny' }))
    try {
      await post(token, `/v1/requests/${row.id}/${approve ? 'approve' : 'deny'}${always ? '?always=true' : ''}`, approve ? undefined : { comment })
      notify(always ? (row.source === 'structure' ? t('Structure lookups run without asking on this connection from now on.') : row.call ? t('Always allowed. This call runs without asking from now on.') : t('Always allowed. This command will not ask for approval again.')) : approve ? t('Approved: {title}', { title: title(row) }) : t('Denied: {title}', { title: title(row) }))
    } catch { notify(t('This request was already decided or expired. The list was refreshed.')) }
    finally { refresh(); window.setTimeout(() => setDeciding(state => { const next = { ...state }; delete next[row.id]; return next }), 400) }
  }
  /** Decides every request shown (current filters), one after another. */
  const decideAll = async (approve: boolean, comment = '') => {
    // A batch is always read and approved on its own.
    const targets = approve ? single : current
    // Denying already went through its own box, with the comment.
    if (approve && !await confirmAction({ tone: 'caution', title: t('Approve all {count} requests shown?', { count: targets.length }), body: t('Each command runs as soon as it is approved.'), action: t('Approve all') })) return
    setDenying(null)
    setDeciding(state => ({ ...state, ...Object.fromEntries(targets.map(row => [row.id, approve ? 'approve' : 'deny'] as const)) }))
    let done = 0
    for (const row of targets) {
      try { await post(token, `/v1/requests/${row.id}/${approve ? 'approve' : 'deny'}`, approve ? undefined : { comment }); done++ } catch { /* already decided or expired */ }
    }
    notify(approve ? t('Approved {done} of {count}.', { done, count: targets.length }) : t('Denied {done} of {count}.', { done, count: targets.length }))
    refresh()
    window.setTimeout(() => setDeciding(state => { const next = { ...state }; targets.forEach(row => delete next[row.id]); return next }), 400)
  }
  const cancel = async (row: RequestView) => {
    setDeciding(state => ({ ...state, [row.id]: 'cancel' }))
    // On success the row keeps "Cancelling…" until it leaves Running; only a refused cancel brings the button back.
    try { await post(token, `/v1/requests/${row.id}/cancel`); notify(t('Cancellation requested.')) }
    catch { notify(t('This request already finished.')); setDeciding(state => { const next = { ...state }; delete next[row.id]; return next }) }
    finally { refresh() }
  }

  return <section className="page" aria-labelledby="requests-title">
    <header className="page-head">
      <div><h1 id="requests-title">{t('Requests')}</h1></div>
      <Live updatedAt={updatedAt} offline={offline} refresh={refresh} />
    </header>
    <div className="toolbar">
      <div className="tabs" role="tablist" aria-label={t('Filter by state')}>{tabs.map(item => { const count = visible(item.id).length + (item.id === 'pending' ? asking.length : 0); return <button key={item.id} role="tab" aria-selected={tab === item.id} className={`tab ${tab === item.id ? 'active' : ''} ${item.id === 'pending' && count ? 'tab-attention' : ''}`} onClick={() => setTab(item.id)}>{item.title}{item.id !== 'all' && <span className="count">{count}</span>}</button> })}</div>
      <div className="selects">
        <select aria-label={t('Connection')} value={connection} onChange={event => setConnection(event.target.value)}><option value="">{t('All connections')}</option>{connections.map(item => <option key={item.id} value={item.id}>{item.name}</option>)}</select>
        <select aria-label={t('Agent')} value={agent} onChange={event => setAgent(event.target.value)}><option value="">{t('All agents')}</option>{agents.map(([id, name]) => <option key={id} value={id}>{name}</option>)}</select>
      </div>
    </div>

    {tab === 'pending' && <PatternRequests token={token} items={asking} canDecide={canDecide} refresh={refresh} notify={notify} />}
    {tab === 'pending' && canDecide && current.length > 1 && <div className="bulk-bar">
      <span>{t('{count} requests waiting', { count: current.length })}{(connection || agent) && <span className="muted"> · {t('filtered')}</span>}</span>
      <div className="actions">{single.length > 1 && <button className="button approve small" title={single.length < current.length ? t('Batch sends stay out: approve each one on its card') : undefined} disabled={Object.keys(deciding).length > 0} onClick={() => void decideAll(true)}>{single.length < current.length ? t('Approve the {count} that are not a batch', { count: single.length }) : t('Approve all')}</button>}<button className="button deny small" disabled={Object.keys(deciding).length > 0} onClick={() => setDenying('all')}>{t('Deny all')}</button></div>
      {denying === 'all' && <DenyBox action={t('Deny all {count}', { count: current.length })} deny={comment => void decideAll(false, comment)} back={() => setDenying(null)} />}
    </div>}
    {tab === 'pending' ? (current.length ? <ol className="tickets">{current.map(row => {
      const revision = revisions.get(`${row.operation_id}:${row.revision}`)
      const linked = connections.find(item => item.id === row.connection_id)
      const now = Date.now() / 1000
      const created = new Date(`${row.created_at.replace(' ', 'T')}Z`).getTime() / 1000
      const expiring = (row.deadline_epoch - now) < 0.2 * Math.max(1, row.deadline_epoch - created)
      const level = row.command ? row.agent_risk : revision?.risk.level
      const why = row.command ? row.agent_risk_reason : revision?.risk.reasons.map(label).join('; ')
      return <li key={row.id} className={`ticket ${level ? `tone-${riskTone(level)}` : ''} ${deciding[row.id] ? 'leaving' : ''}`}>
        {level && <span className="risk-tab">{row.batch && `${t('Batch send')} · `}{riskName(level)}</span>}
        <div className="ticket-head">
          <button className="link ticket-title" onClick={() => open(row.id)}>{row.batch ? t('{title}, on {connection}', { title: title(row), connection: row.connection_name }) : row.source === 'structure' ? t('Structure lookup on {connection}', { connection: row.connection_name }) : row.call ? t('{call} on {connection}', { call: title(row), connection: row.connection_name }) : row.command ? t('Command on {connection}', { connection: row.connection_name }) : row.operation_name}</button>
          <span className="meta">{row.agent_name} · {relative(row.created_at)} · <span className={expiring ? 'expiring' : ''}>{row.deadline_epoch < now ? t('expired {time}', { time: relative(row.deadline_epoch) }) : t('expires {time}', { time: relative(row.deadline_epoch) })}</span></span>
        </div>
        {row.purpose && <p className="objective"><small>{t('Objective')}</small>{row.purpose}</p>}
        {level && why && <p className="risk-why"><b>{t('Why {risk}:', { risk: riskName(level).toLocaleLowerCase() })}</b> {why}</p>}
        {row.batch ? <BatchView token={token} id={row.id} batch={row.batch} state={row.state} connection={linked} /> : row.call ? <CallDetails call={row.call} command={row.parameters} /> : row.command ? <CommandView value={commandText(row.parameters)} /> : <>
          <CommandView value={command(kind(row.connection_id), revision?.template)} loading={!revision && !!kind(row.connection_id)} />
          <Parameters values={row.parameters} />
        </>}
        <div className="ticket-foot">
          <span className="meta">{row.connection_name}{linked && ` · ${connectorName(linked.kind)} · ${destination(linked.endpoint)}`}</span>
          {canDecide && denying !== row.id && <div className="actions"><button className="button approve" disabled={!!deciding[row.id]} onClick={() => void decide(row, true)}>{row.batch ? t('Send all {count}', { count: row.batch.count.toLocaleString() }) : t('Approve')}</button>{row.command && !row.batch && <button className="button" disabled={!!deciding[row.id]} title={row.source === 'structure' ? t('Approves now and stops asking about structure lookups on this connection') : row.call ? t('Approves now and stops asking about this call') : t('Approves now and stops asking about this exact command')} onClick={() => void decide(row, true, true)}>{row.source === 'structure' ? t('Always allow lookups') : row.call ? t('Always allow this call') : t('Always allow')}</button>}<button className="button deny" disabled={!!deciding[row.id]} onClick={() => setDenying(row.id)}>{t('Deny')}</button></div>}
        </div>
        {denying === row.id && <DenyBox busy={!!deciding[row.id]} deny={comment => void decide(row, false, false, comment)} back={() => setDenying(null)} />}
      </li>
    })}</ol> : asking.length ? null : <Empty title={t('Nothing waiting for you')}>
      <p>{t('When an agent asks for something that needs approval, the request shows up here and in the system tray.')}</p>
      {!connections.length && <button className="button primary" onClick={setup}>{t('Set up Heimdall')}</button>}
    </Empty>) : (current.length ? <ul className="rows">{current.map(row => <li key={row.id} className={tab === 'running' && canDecide ? 'row-with-action' : undefined}><button className="row" onClick={() => open(row.id)}>
      <Badge state={row.state} />
      <span className="row-what"><strong className={row.command && !row.batch ? 'mono' : undefined}>{title(row)}{row.batch?.outcome ? ` · ${t('{count} of {total} confirmed', { count: row.batch.outcome.confirmed, total: row.batch.outcome.total })}` : row.batch && row.state === 'executing' ? ` · ${t('{count} of {total} answered', { count: row.batch.answered, total: row.batch.count })}` : ''}</strong><span className="muted">{t('{agent} on {connection}', { agent: row.agent_name, connection: row.connection_name })}</span></span>
      <time className="muted" dateTime={row.created_at}>{relative(row.created_at)}</time>
    </button>{tab === 'running' && canDecide && <button className="button ghost small" disabled={!!deciding[row.id]} onClick={() => void cancel(row)}>{deciding[row.id] === 'cancel' ? t('Cancelling…') : t('Cancel')}</button>}</li>)}</ul> : <Empty title={tab === 'running' ? t('Nothing running now') : t('No requests in this filter')}><p>{t('The latest requests show up here as soon as they change state.')}</p></Empty>)}
  </section>
}

function Live({ updatedAt, offline, refresh }: { updatedAt: number | null; offline: boolean; refresh: () => void }) {
  const [, tick] = useState(0)
  useEffect(() => { const timer = window.setInterval(() => tick(value => value + 1), 1000); return () => window.clearInterval(timer) }, [])
  const age = updatedAt ? Math.max(0, Math.round((Date.now() - updatedAt) / 1000)) : null
  return <button className={`live ${offline ? 'live-off' : ''}`} onClick={refresh} title={t('Refresh now')}>
    <span className="dot" aria-hidden="true" />{offline ? t('Gateway not answering') : age === null ? t('Connecting…') : age < 3 ? t('Live') : t('Updated {seconds} s ago', { seconds: age })}
  </button>
}
