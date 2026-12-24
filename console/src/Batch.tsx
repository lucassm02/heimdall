import { useEffect, useState } from 'react'
import { api, type Batch, type BatchItem, type BatchPage, type Connection } from './api'
import { commandText } from './commands'
import { connectorName } from './connectors'
import { date, label } from './format'
import { CommandView } from './ui'
import { t } from './i18n'

const production = (connection?: Connection) => !!connection?.tags.some(tag => /^prod(uction|ução|ucao|ucción|uccion)?$/i.test(tag.trim()))

/** `state` is the request's: the commands get their answers when it changes. */
export function BatchView({ token, id, batch, state, connection }: { token: string; id: string; batch: Batch; state: string; connection?: Connection }) {
  const { checks, outcome, source } = batch
  const warnings = [
    checks.sent_before && t('This exact batch was already sent on {date}. Sending again repeats every message.', { date: date(checks.sent_before) }),
    production(connection) && t('Connection tagged as production'),
    checks.duplicates > 0 && (checks.duplicates === 1 ? t('1 message repeats another one of this batch') : t('{count} messages repeat another one of this batch', { count: checks.duplicates })),
    checks.empty_rows > 0 && t('{count} messages have an empty value: {columns}', { count: checks.empty_rows, columns: checks.empty_columns.join(', ') }),
    checks.agent_said_low && t('The agent said low risk. Heimdall never shows a batch as low.'),
  ].filter(text => typeof text === 'string')
  return <div className="batch">
    <dl className="batch-facts">
      <div><dt>{t('Messages')}</dt><dd className="batch-count">{batch.count.toLocaleString()}</dd></div>
      <div><dt>{t('Destination')}</dt><dd>{batch.destination || connection?.name}<small>{connection && connectorName(connection.kind)}</small></dd></div>
      <div><dt>{t('Data from')}</dt><dd>{source.connection}<small>{batch.count < source.rows ? t('rows {from} to {to} of {total}', { from: batch.first, to: batch.first + batch.count - 1, total: source.rows }) : source.executed_at && date(source.executed_at.replace(/Z$/, ''))}</small></dd></div>
    </dl>
    {outcome ? <div className={`notice ${outcome.confirmed < outcome.total ? 'notice-stop' : ''}`}>
      <strong>{t('{count} of {total} confirmed', { count: outcome.confirmed, total: outcome.total })}</strong>
      {outcome.confirmed < outcome.total && <p>{[outcome.failed && t('{count} failed', { count: outcome.failed }), outcome.uncertain && t('{count} uncertain: check the destination', { count: outcome.uncertain }), outcome.not_sent && t('{count} not sent', { count: outcome.not_sent })].filter(Boolean).join(' · ')}</p>}
      {outcome.stopped && <p>{outcome.stopped}</p>}
    </div> : state === 'executing' && <div className="batch-progress"><progress max={batch.count} value={batch.answered} aria-label={t('Messages answered')} /><small>{t('{count} of {total} answered', { count: batch.answered, total: batch.count })}</small></div>}
    {state === 'awaiting_approval' && <div className="batch-checks"><small>{t('Checked by Heimdall')}</small><ul>
      <li className="ok">{t('Every field of the template was filled in')}</li>
      {warnings.map(text => <li key={text}>{text}</li>)}
    </ul></div>}
    <details className="examples"><summary>{t('Template')}</summary><CommandView value={commandText(batch.template)} /></details>
    <Commands key={state} token={token} id={id} batch={batch} finished={!!outcome} />
  </div>
}

function Commands({ token, id, batch, finished }: { token: string; id: string; batch: Batch; finished: boolean }) {
  const [offset, setOffset] = useState(0)
  const [search, setSearch] = useState('')
  const [problems, setProblems] = useState(false)
  const [page, setPage] = useState<BatchPage | null>(null)
  const [failed, setFailed] = useState(false)
  // The card already brings the first ones; the rest is read when someone looks for it.
  const [open, setOpen] = useState(finished)
  useEffect(() => {
    if (!open) return
    const controller = new AbortController()
    const timer = window.setTimeout(() => {
      api<BatchPage>(token, `/v1/console/requests/${id}/batch?${new URLSearchParams({ offset: String(offset), search, problems: String(problems) })}`, { signal: controller.signal })
        .then(next => { setPage(next); setFailed(false) }).catch(() => { if (!controller.signal.aborted) setFailed(true) })
    }, search ? 250 : 0)
    return () => { window.clearTimeout(timer); controller.abort() }
  }, [token, id, open, offset, search, problems])

  const items: BatchItem[] = open && page ? page.items : batch.preview.map((command, index) => ({ row: batch.first + index, command }))
  const matching = open && page ? page.matching : batch.count
  const size = page?.page ?? 10
  return <section className="batch-commands">
    <header><h3>{finished ? t('What was sent') : t('Commands that will run')}</h3><small aria-live="polite">{matching === 0 ? t('None found') : t('{from} to {to} of {total}', { from: offset + 1, to: offset + items.length, total: matching })}</small></header>
    {open && <div className="batch-tools">
      <input className="search" type="search" placeholder={t('Search in the messages')} aria-label={t('Search in the messages')} value={search} onChange={event => { setSearch(event.target.value); setOffset(0) }} />
      {finished && <label className="check"><input type="checkbox" checked={problems} onChange={event => { setProblems(event.target.checked); setOffset(0) }} />{t('Only what was not confirmed')}</label>}
    </div>}
    {failed && <p className="warning">{t('Could not load the messages.')}</p>}
    <ol>{items.map(item => <li key={item.row}>
      <span className="batch-row">{item.row}{item.status && <span className={`batch-status batch-${item.status}`}>{label(item.status)}</span>}</span>
      <CommandView value={commandText(item.command)} />
      {item.detail && <small>{item.detail}</small>}
    </li>)}</ol>
    <div className="actions">{!open ? batch.count > batch.preview.length && <button type="button" className="button small" onClick={() => setOpen(true)}>{t('See all {count}', { count: batch.count.toLocaleString() })}</button> : <>
      <button type="button" className="button small" disabled={offset === 0} onClick={() => setOffset(Math.max(0, offset - size))}>{t('Previous')}</button>
      <button type="button" className="button small" disabled={offset + size >= matching} onClick={() => setOffset(offset + size)}>{t('Next')}</button>
    </>}</div>
  </section>
}
