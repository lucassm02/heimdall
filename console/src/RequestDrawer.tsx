import { useEffect, useState } from 'react'
import { api, followProgress, post, type Connection, type ProgressEvent, type RequestDetail, type ResultPage, type RevisionView } from './api'
import { connectorName } from './connectors'
import { command, date, destination, label, relative, short } from './format'
import { Badge, CommandView, Parameters } from './ui'
import { commandSummary, commandText } from './commands'

const cancellation = (kind?: string) => kind === 'postgres' || kind === 'sql_server'
  ? 'O banco confirma a interrupção.'
  : kind === 'sqlite' ? 'O motor SQLite interrompe a consulta local antes de confirmar.'
    : 'A entrega local é interrompida; a execução remota pode continuar.'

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
    void load().catch(() => notify('Não foi possível carregar o pedido.'))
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
    catch { notify('Este pedido já mudou de estado. Os dados foram atualizados.') }
    finally { setBusy(false); setDetail(await api<RequestDetail>(token, `/v1/console/requests/${id}`).catch(() => null)); changed() }
  }

  return <div className="scrim" onMouseDown={close}>
    <aside className="drawer" role="dialog" aria-modal="true" aria-label="Detalhes do pedido" onMouseDown={event => event.stopPropagation()}>
      <header className="drawer-head">
        <div>{detail && <Badge state={detail.state} />}<h2>{detail ? (detail.command ? `Comando em ${detail.connection_name}` : detail.operation_name) : 'Carregando…'}</h2>{detail && <p className="muted">{detail.agent_name} · {relative(detail.created_at)}</p>}</div>
        <button className="close" onClick={close} aria-label="Fechar detalhes">×</button>
      </header>
      {detail && <div className="drawer-body">
        {detail.purpose && <blockquote className="purpose">{detail.purpose}</blockquote>}
        {detail.command ? <CommandView value={commandText(detail.parameters)} /> : <>
          <CommandView value={command(kind, revision?.template)} loading={revision === undefined} />
          <Parameters values={detail.parameters} />
        </>}
        {detail.state === 'awaiting_approval' && canDecide && <div className="decision-bar">
          <p>Decisão válida até {date(detail.decision_valid_until_epoch)}.</p>
          <div className="actions"><button className="button approve" disabled={busy} onClick={() => void act('approve', `Aprovado: ${title}`)}>Aprovar</button>{detail.command && <button className="button" disabled={busy} title="Aprova agora e não pergunta mais por este comando exato" onClick={() => void act('approve?always=true', 'Permitido sempre. Esse comando não vai mais pedir aprovação.')}>Permitir sempre</button>}<button className="button deny" disabled={busy} onClick={() => void act('deny', `Recusado: ${title}`)}>Recusar</button>{detail.command && <button className="button ghost" disabled={busy} title="Recusa e bloqueia este comando exato daqui em diante" onClick={() => void act('deny?always=true', 'Bloqueado sempre.')}>Bloquear sempre</button>}</div>
        </div>}
        {['queued', 'executing'].includes(detail.state) && <div className="decision-bar">
          <p>Executando. {cancellation(kind)}</p>
          <button className="button ghost" disabled={busy} onClick={() => void act('cancel', 'Cancelamento solicitado.')}>Cancelar execução</button>
        </div>}
        {events.some(event => event.kind === 'cancellation_requested') && detail.state !== 'cancelled_confirmed' && <p className="warning">Cancelamento solicitado; aguardando confirmação do destino.</p>}

        <dl className="detail-grid">
          <Detail title="Conexão" value={`${connectorName(kind ?? '')} · ${destination(detail.endpoint)}`} />
          <Detail title="Risco" value={label(detail.risk.level)} />
          {!detail.command && <Detail title="Regra da política" value={label(detail.rule_class)} />}
          {!detail.command && <Detail title="Revisão da operação" value={`${detail.revision} · política v${detail.policy_version}`} />}
          <Detail title="Sessão do agente" value={short(detail.session_id)} />
        </dl>
        {detail.risk.reasons.length > 0 && <section className="detail-section"><h3>Por que este risco</h3><ul className="reasons">{detail.risk.reasons.map(reason => <li key={reason}>{label(reason)}</li>)}</ul></section>}
        <section className="detail-section"><h3>Linha do tempo</h3><ol className="timeline">{events.map(event => <li key={event.id}><strong>{label(event.kind)}</strong><small>{date(event.occurred_at)}</small></li>)}</ol></section>
        {preview && <section className="detail-section"><h3>Resultado entregue ao agente</h3><p className="muted">{preview.coverage.partial ? 'Cobertura parcial' : 'Cobertura completa'} · {preview.coverage.stored_rows} linhas · {preview.budget.bytes} bytes</p><pre className="preview">{JSON.stringify(preview.rows, null, 2)}</pre>{preview.next_cursor && <small className="muted">Há mais páginas disponíveis.</small>}</section>}
        <p className="correlation">Correlação {detail.correlation_id}</p>
      </div>}
    </aside>
  </div>
}

function Detail({ title, value }: { title: string; value: string }) { return <div><dt>{title}</dt><dd>{value}</dd></div> }
