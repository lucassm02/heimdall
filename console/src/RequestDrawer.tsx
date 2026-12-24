import { useEffect, useState } from 'react'
import { api, followProgress, post, type Connection, type ProgressEvent, type RequestDetail, type ResultPage, type RevisionView } from './api'
import { connectorName } from './connectors'
import { command, date, destination, label, relative, riskName, riskTone, short } from './format'
import { Badge, CommandView, DenyBox, Parameters } from './ui'
import { confirmAlways } from './apis'
import { CallDetails } from './Calls'
import { BatchView } from './Batch'
import { commandSummary, commandText } from './commands'
import { t } from './i18n'

// Free-form commands on these targets are stopped on the server itself (cancel request,
// Attention, KILL QUERY, interrupt, killOp), which confirms the stop.
const stopsOnServer = ['postgres', 'sql_server', 'mysql', 'mariadb', 'sqlite', 'mongo']
const cancellation = (kind: string | undefined, command: boolean) => kind === 'oracle' && command
  ? t('Oracle stops the statement when the connection user may run ALTER SYSTEM; otherwise it may continue there.')
  : kind && (command ? stopsOnServer.includes(kind) : kind === 'postgres' || kind === 'sql_server')
    ? t('The database stops the command and confirms it.')
    : kind === 'sqlite' ? t('The SQLite engine stops the local query before confirming.')
      : t('Local delivery stops; the remote run may continue.')

type Props = { token: string; id: string; connections: Connection[]; canDecide: boolean; close: () => void; changed: () => void; notify: (message: string) => void }

export function RequestDrawer({ token, id, connections, canDecide, close, changed, notify }: Props) {
  const [detail, setDetail] = useState<RequestDetail | null>(null)
  const [revision, setRevision] = useState<RevisionView | null | undefined>(undefined)
  const [events, setEvents] = useState<ProgressEvent[]>([])
  const [preview, setPreview] = useState<ResultPage | null>(null)
  const [busy, setBusy] = useState(false)
  const [denying, setDenying] = useState(false)
  const kind = connections.find(item => item.id === detail?.connection_id)?.kind

  useEffect(() => {
    const key = (event: KeyboardEvent) => { if (event.key === 'Escape') close() }
    window.addEventListener('keydown', key)
    return () => window.removeEventListener('keydown', key)
  }, [close])

  useEffect(() => {
    const controller = new AbortController()
    let last = 0
    const load = async () => {
      const [record, history] = await Promise.all([api<RequestDetail>(token, `/v1/console/requests/${id}`), api<ProgressEvent[]>(token, `/v1/requests/${id}/events`)])
      if (controller.signal.aborted) return
      setDetail(record); setEvents(history)
      last = Math.max(last, 0, ...history.map(event => event.sequence))
      if (record.state === 'completed') {
        const page = await api<ResultPage>(token, `/v1/results/${id}/page?limit=10&max_bytes=4096`).catch(() => null)
        if (!controller.signal.aborted) setPreview(page)
      } else setPreview(null)
    }
    void load().catch(() => notify(t('Could not load the request.')))
    const listen = async () => {
      while (!controller.signal.aborted) {
        try { await followProgress(token, id, last, event => { if (event.sequence > last) { last = event.sequence; void load().then(changed).catch(() => {}) } }, controller.signal) }
        catch { /* Recover from the durable events endpoint. */ }
        if (!controller.signal.aborted) await new Promise(resolve => window.setTimeout(resolve, 1500))
      }
    }
    void listen()
    return () => controller.abort()
  }, [token, id, changed, notify])

  const operation = detail && !detail.command ? detail.operation_id : undefined
  const revisionNumber = detail?.revision
  useEffect(() => {
    if (!operation) return
    api<RevisionView[]>(token, `/v1/console/operations/${operation}/revisions`)
      .then(items => setRevision(items.find(item => item.revision === revisionNumber) ?? null))
      .catch(() => setRevision(null))
  }, [token, operation, revisionNumber])

  const title = detail ? (detail.batch ? t('Batch of {count} to {destination}', { count: detail.batch.count.toLocaleString(), destination: detail.batch.destination || detail.connection_name }) : detail.call ? detail.call.title || detail.call.name : detail.command ? commandSummary(detail.parameters) : detail.operation_name) : ''
  const act = async (path: string, message: string, body?: unknown) => {
    setBusy(true); setDenying(false)
    try { await post(token, `/v1/requests/${id}/${path}`, body); notify(message) }
    catch { notify(t('This request already changed state. The data was refreshed.')) }
    finally { setBusy(false); setDetail(await api<RequestDetail>(token, `/v1/console/requests/${id}`).catch(() => null)); changed() }
  }

  const always = async (message: string) => { if (detail?.call && !await confirmAlways(detail)) return; await act('approve?always=true', message) }

  // The agent's assessment for a free-form command, Heimdall's for an operation.
  const level = detail ? detail.command ? detail.agent_risk : detail.risk.level : null
  return <div className="scrim" onMouseDown={close}>
    <aside className={`drawer ${level ? `has-risk tone-${riskTone(level)}` : ''}`} role="dialog" aria-modal="true" aria-label={t('Request details')} onMouseDown={event => event.stopPropagation()}>
      <header className="drawer-head">
        <div>{level && <span className="risk-tab">{detail?.batch && `${t('Batch send')} · `}{riskName(level)}</span>}{detail && <Badge state={detail.state} />}<h2>{detail ? (detail.batch ? title : detail.call ? t('{call} on {connection}', { call: title, connection: detail.connection_name }) : detail.command ? t('Command on {connection}', { connection: detail.connection_name }) : detail.operation_name) : t('Loading…')}</h2>{detail && <p className="muted">{detail.agent_name} · {relative(detail.created_at)}</p>}</div>
        <button className="close" onClick={close} aria-label={t('Close details')}>×</button>
      </header>
      {detail && <div className="drawer-body">
        {detail.agent_approval && <div className="agent-approval" role="note">
          <strong>{t('Approved by the agent with the user\'s consent')}</strong>
          <p>{t('The agent declared it asked the user about this exact command, showed its risk, and the user agreed.')}</p>
          {typeof detail.agent_approval.user_reply === 'string' && (detail.agent_approval.answered_with === 'choice'
            ? <p>{t('The user picked:')} <b>{detail.agent_approval.user_reply}</b></p>
            : <blockquote>“{detail.agent_approval.user_reply}”</blockquote>)}
        </div>}
        {detail.pattern_id && <p className="notice pattern-note">{t('Ran without asking: it fits a permission you gave this agent. See it in Connections, under Commands.')}</p>}
        {detail.comment && <div className="notice"><strong>{t('What you told the agent')}</strong><p>{detail.comment}</p></div>}
        {detail.failure && <div className="notice notice-stop"><strong>{t('Why there is no result')}</strong><p>{detail.failure}</p></div>}
        {/* Objective and the reason for the risk, before the command, as on the request card. */}
        {detail.purpose && <p className="objective"><small>{t('Objective')}</small>{detail.purpose}</p>}
        {level ? <div className="risk-why">
          <p><b>{t('Why {risk}:', { risk: riskName(level).toLocaleLowerCase() })}</b> {detail.command && detail.agent_risk_reason} <small>{detail.batch?.checks.agent_said_low ? t('raised by Heimdall: the agent said low') : detail.command ? t('as assessed by the agent') : t('as assessed by Heimdall from the operation')}</small></p>
          {!detail.command && detail.risk.reasons.length > 0 && <ul className="reasons">{detail.risk.reasons.map(reason => <li key={reason}>{label(reason)}</li>)}</ul>}
        </div> : <p className="risk-why">{t('The agent did not assess the risk of this command.')}</p>}
        {detail.batch ? <BatchView token={token} id={id} batch={detail.batch} state={detail.state} connection={connections.find(item => item.id === detail.connection_id)} /> : detail.call ? <CallDetails call={detail.call} command={detail.parameters} /> : detail.command ? <CommandView value={commandText(detail.parameters)} /> : <>
          <CommandView value={command(kind, revision?.template)} loading={revision === undefined} />
          <Parameters values={detail.parameters} />
        </>}
        {detail.state === 'awaiting_approval' && canDecide && <div className="decision-bar">
          <p>{t('Decision valid until {date}.', { date: date(detail.decision_valid_until_epoch) })}</p>
          {denying ? <DenyBox busy={busy} deny={comment => void act('deny', t('Denied: {title}', { title }), { comment })} back={() => setDenying(false)} /> : <div className="actions"><button className="button approve" disabled={busy} onClick={() => void act('approve', t('Approved: {title}', { title }))}>{detail.batch ? t('Send all {count}', { count: detail.batch.count.toLocaleString() }) : t('Approve')}</button>{detail.command && !detail.batch && <button className="button" disabled={busy} title={detail.source === 'structure' ? t('Approves now and stops asking about structure lookups on this connection') : detail.call ? t('Approves now and stops asking about this call') : t('Approves now and stops asking about this exact command')} onClick={() => void always( detail.source === 'structure' ? t('Structure lookups run without asking on this connection from now on.') : detail.call ? t('Always allowed. This call runs without asking from now on.') : t('Always allowed. This command will not ask for approval again.'))}>{detail.source === 'structure' ? t('Always allow lookups') : detail.call ? t('Always allow this call') : t('Always allow')}</button>}<button className="button deny" disabled={busy} onClick={() => setDenying(true)}>{t('Deny')}</button>{detail.command && !detail.batch && <button className="button ghost" disabled={busy} title={detail.call ? t('Denies and blocks this call, for every agent, from now on') : t('Denies and blocks this exact command from now on')} onClick={() => void act('deny?always=true', t('Always blocked.'))}>{t('Always block')}</button>}</div>}
        </div>}
        {['queued', 'executing'].includes(detail.state) && <div className="decision-bar">
          <p>{t('Running.')} {detail.batch ? t('A cancel stops the messages that have not left yet.') : cancellation(kind, detail.command)}</p>
          <button className="button ghost" disabled={busy} onClick={() => void act('cancel', t('Cancellation requested.'))}>{t('Cancel run')}</button>
        </div>}
        {events.some(event => event.kind === 'cancellation_requested') && ['queued', 'executing'].includes(detail.state) && <p className="warning">{t('Cancellation requested; waiting for the target to confirm.')}</p>}
        {events.some(event => event.kind === 'cancelled_local') && <p className="warning">{t('Cancelled in Heimdall. The target did not confirm it stopped, so the command may have finished there.')}</p>}

        <dl className="detail-grid">
          <Detail title={t('Connection')} value={`${connectorName(kind ?? '')} · ${destination(detail.endpoint)}`} />
          {!detail.command && <Detail title={t('Policy rule')} value={label(detail.rule_class)} />}
          {!detail.command && <Detail title={t('Operation revision')} value={`${detail.revision} · ${t('policy v{version}', { version: detail.policy_version })}`} />}
          {detail.duration_ms !== null && <Detail title={t('Time on the target')} value={detail.duration_ms < 1000 ? `${detail.duration_ms} ms` : `${(detail.duration_ms / 1000).toFixed(1)} s`} />}
          <Detail title={t('Agent session')} value={short(detail.session_id)} />
        </dl>
        <section className="detail-section"><h3>{t('Timeline')}</h3><ol className="timeline">{events.map(event => <li key={event.id}><strong>{label(event.kind)}</strong><small>{date(event.occurred_at)}</small></li>)}</ol></section>
        {preview && !detail.batch && <section className="detail-section"><h3>{t('Result delivered to the agent')}</h3><p className="muted">{preview.coverage.partial ? t('Partial coverage') : t('Full coverage')} · {t('{count} rows', { count: preview.coverage.stored_rows })} · {preview.budget.bytes} bytes</p><pre className="preview">{JSON.stringify(preview.rows, null, 2)}</pre>{preview.next_cursor && <small className="muted">{t('More pages are available.')}</small>}</section>}
        <p className="correlation">{t('Correlation')} {detail.correlation_id}</p>
      </div>}
    </aside>
  </div>
}

function Detail({ title, value }: { title: string; value: string }) { return <div><dt>{title}</dt><dd>{value}</dd></div> }
