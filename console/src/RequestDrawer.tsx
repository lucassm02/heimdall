import { useEffect, useState } from 'react'
import { api, followProgress, post, type Connection, type ProgressEvent, type RequestDetail, type ResultPage, type RevisionView } from './api'
import { connectorName } from './connectors'
import { command, date, destination, label, relative, short } from './format'
import { Badge, CommandView, Parameters, RiskLevel } from './ui'
import { commandSummary, commandText } from './commands'
import { t } from './i18n'

// Only these targets confirm a stop; free-form SQL Server commands are abandoned, not stopped.
const cancellation = (kind: string | undefined, command: boolean) => kind === 'postgres' || (kind === 'sql_server' && !command)
  ? t('The database confirms the stop.')
  : kind === 'sqlite' ? t('The SQLite engine stops the local query before confirming.')
    : t('Local delivery stops; the remote run may continue.')

type Props = { token: string; id: string; connections: Connection[]; canDecide: boolean; close: () => void; changed: () => void; notify: (message: string) => void }

export function RequestDrawer({ token, id, connections, canDecide, close, changed, notify }: Props) {
  const [detail, setDetail] = useState<RequestDetail | null>(null)
  const [revision, setRevision] = useState<RevisionView | null | undefined>(undefined)
  const [events, setEvents] = useState<ProgressEvent[]>([])
  const [preview, setPreview] = useState<ResultPage | null>(null)
  const [busy, setBusy] = useState(false)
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

  const title = detail ? (detail.command ? commandSummary(detail.parameters) : detail.operation_name) : ''
  const act = async (path: string, message: string) => {
    setBusy(true)
    try { await post(token, `/v1/requests/${id}/${path}`); notify(message) }
    catch { notify(t('This request already changed state. The data was refreshed.')) }
    finally { setBusy(false); setDetail(await api<RequestDetail>(token, `/v1/console/requests/${id}`).catch(() => null)); changed() }
  }

  return <div className="scrim" onMouseDown={close}>
    <aside className="drawer" role="dialog" aria-modal="true" aria-label={t('Request details')} onMouseDown={event => event.stopPropagation()}>
      <header className="drawer-head">
        <div>{detail && <Badge state={detail.state} />}<h2>{detail ? (detail.command ? t('Command on {connection}', { connection: detail.connection_name }) : detail.operation_name) : t('Loading…')}</h2>{detail && <p className="muted">{detail.agent_name} · {relative(detail.created_at)}</p>}</div>
        <button className="close" onClick={close} aria-label={t('Close details')}>×</button>
      </header>
      {detail && <div className="drawer-body">
        {detail.purpose && <section className="detail-section"><h3>{t('Objective')}</h3><p className="purpose">{detail.purpose}</p></section>}
        {detail.command ? <CommandView value={commandText(detail.parameters)} /> : <>
          <CommandView value={command(kind, revision?.template)} loading={revision === undefined} />
          <Parameters values={detail.parameters} />
        </>}
        <section className="detail-section"><h3>{t('Risk')}</h3>
          {detail.command
            ? detail.agent_risk
              ? <><p><RiskLevel level={detail.agent_risk} /> <small className="muted">{t('as assessed by the agent')}</small></p>{detail.agent_risk_reason && <p className="risk-reason">{detail.agent_risk_reason}</p>}</>
              : <p className="muted">{t('The agent did not assess the risk of this command.')}</p>
            : <><p><RiskLevel level={detail.risk.level} /> <small className="muted">{t('as assessed by Heimdall from the operation')}</small></p>{detail.risk.reasons.length > 0 && <ul className="reasons">{detail.risk.reasons.map(reason => <li key={reason}>{label(reason)}</li>)}</ul>}</>}
        </section>
        {detail.state === 'awaiting_approval' && canDecide && <div className="decision-bar">
          <p>{t('Decision valid until {date}.', { date: date(detail.decision_valid_until_epoch) })}</p>
          <div className="actions"><button className="button approve" disabled={busy} onClick={() => void act('approve', t('Approved: {title}', { title }))}>{t('Approve')}</button>{detail.command && <button className="button" disabled={busy} title={t('Approves now and stops asking about this exact command')} onClick={() => void act('approve?always=true', t('Always allowed. This command will not ask for approval again.'))}>{t('Always allow')}</button>}<button className="button deny" disabled={busy} onClick={() => void act('deny', t('Denied: {title}', { title }))}>{t('Deny')}</button>{detail.command && <button className="button ghost" disabled={busy} title={t('Denies and blocks this exact command from now on')} onClick={() => void act('deny?always=true', t('Always blocked.'))}>{t('Always block')}</button>}</div>
        </div>}
        {['queued', 'executing'].includes(detail.state) && <div className="decision-bar">
          <p>{t('Running.')} {cancellation(kind, detail.command)}</p>
          <button className="button ghost" disabled={busy} onClick={() => void act('cancel', t('Cancellation requested.'))}>{t('Cancel run')}</button>
        </div>}
        {events.some(event => event.kind === 'cancellation_requested') && ['queued', 'executing'].includes(detail.state) && <p className="warning">{t('Cancellation requested; waiting for the target to confirm.')}</p>}
        {events.some(event => event.kind === 'cancelled_local') && <p className="warning">{t('Cancelled in Heimdall. The target did not confirm it stopped, so the command may have finished there.')}</p>}

        <dl className="detail-grid">
          <Detail title={t('Connection')} value={`${connectorName(kind ?? '')} · ${destination(detail.endpoint)}`} />
          {!detail.command && <Detail title={t('Policy rule')} value={label(detail.rule_class)} />}
          {!detail.command && <Detail title={t('Operation revision')} value={`${detail.revision} · ${t('policy v{version}', { version: detail.policy_version })}`} />}
          <Detail title={t('Agent session')} value={short(detail.session_id)} />
        </dl>
        <section className="detail-section"><h3>{t('Timeline')}</h3><ol className="timeline">{events.map(event => <li key={event.id}><strong>{label(event.kind)}</strong><small>{date(event.occurred_at)}</small></li>)}</ol></section>
        {preview && <section className="detail-section"><h3>{t('Result delivered to the agent')}</h3><p className="muted">{preview.coverage.partial ? t('Partial coverage') : t('Full coverage')} · {t('{count} rows', { count: preview.coverage.stored_rows })} · {preview.budget.bytes} bytes</p><pre className="preview">{JSON.stringify(preview.rows, null, 2)}</pre>{preview.next_cursor && <small className="muted">{t('More pages are available.')}</small>}</section>}
        <p className="correlation">{t('Correlation')} {detail.correlation_id}</p>
      </div>}
    </aside>
  </div>
}

function Detail({ title, value }: { title: string; value: string }) { return <div><dt>{title}</dt><dd>{value}</dd></div> }
