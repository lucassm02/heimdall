import { useState } from 'react'
import { api, post, type PatternView, type Slot } from './api'
import { commandText } from './commands'
import { confirmAction } from './confirm'
import { connectorName } from './connectors'
import { date, relative, riskName, sqlTokens } from './format'
import { CommandView, DenyBox } from './ui'
import { t } from './i18n'

const durations: [string, string][] = [['', t('Until I remove it')], ['1', t('For 1 hour')], ['8', t('For 8 hours')], ['168', t('For 7 days')], ['720', t('For 30 days')]]

/** What a slot accepts, in words. */
function slotText(slot: Slot) {
  const range = slot.min !== undefined && slot.max !== undefined ? t(' from {min} to {max}', { min: slot.min, max: slot.max })
    : slot.min !== undefined ? t(' from {min} up', { min: slot.min }) : slot.max !== undefined ? t(' up to {max}', { max: slot.max }) : ''
  const kind = {
    integer: t('any whole number'), number: t('any number'), date: t('any date'), datetime: t('any date and time'), uuid: t('any UUID'),
    text: t('any text up to {count} characters', { count: slot.max_length ?? 100 }), one_of: t('one of: {values}', { values: (slot.values ?? []).join(', ') }),
  }[slot.type] + range
  return slot.max_items && slot.max_items > 1 ? t('{kind}, up to {count} values at once', { kind, count: slot.max_items }) : kind
}

/** The command with its variable parts marked. */
function Template({ command }: { command: Record<string, unknown> }) {
  const value = commandText(command)
  const parts = (value?.text ?? '').split(/(\{\{\s*\w+\s*\}\})/)
  return <pre className="command" tabIndex={0} aria-label={t('Command that will run')}><code>{parts.map((part, i) => i % 2
    ? <mark key={i} className="slot">{part.slice(2, -2).trim()}</mark>
    : value?.language === 'sql' ? part.split('\n').map((line, j) => <span key={`${i}.${j}`}>{j > 0 && '\n'}{sqlTokens(line).map((token, k) => <span key={k} className={`t-${token.kind}`}>{token.text}</span>)}</span>) : part)}</code></pre>
}

/** What the permission covers: the fixed command and what may change in it, or the plain SELECTs. */
export function PatternBody({ item }: { item: PatternView }) {
  const { pattern } = item
  if (pattern.type === 'template') return <>
    <Template command={pattern.command} />
    <dl className="slots"><dt className="slots-title">{t('Only this may change')}</dt>{Object.entries(pattern.slots).map(([name, slot]) => <div key={name}><dt><mark className="slot">{name}</mark></dt><dd>{slotText(slot)}</dd></div>)}</dl>
  </>
  return <div className="pattern-select">
    <p>{t('Any simple SELECT that reads one table, up to {count} rows at a time. No joins, subqueries or functions besides counts, sums, averages, minimum and maximum.', { count: pattern.max_rows })}</p>
    {pattern.database && <p>{t('Database')}: <code>{pattern.database}</code></p>}
    {pattern.tables.length ? <p>{t('Tables')}: {pattern.tables.map(table => <code key={table} className="table-chip">{table}</code>)}</p>
      : <p className="pattern-alert">{t('Every table on this connection, except the system ones. To limit it, deny and tell the agent which tables it may read.')}</p>}
  </div>
}

type Props = { token: string; items: PatternView[]; canDecide: boolean; refresh: () => void; notify: (message: string) => void }

/** Requests to stop asking about a family of commands. Kept apart from the command queue on
 *  purpose: approving one here approves commands nobody has written yet. */
export function PatternRequests({ token, items, canDecide, refresh, notify }: Props) {
  const [hours, setHours] = useState<Record<string, string>>({})
  const [denying, setDenying] = useState<string | null>(null)
  const [busy, setBusy] = useState<string | null>(null)
  const answer = async (item: PatternView, approve: boolean, comment = '') => {
    if (approve && (!item.reads_only || item.agent_risk === 'high') && !await confirmAction({
      tone: 'caution', title: t('Allow without asking again?'),
      body: item.reads_only ? t('The agent rated these commands as high risk. They will run without passing by you.') : t('These commands can change data. They will run without passing by you.'),
      action: t('Allow without asking'), target: { name: item.connection_name, detail: connectorName(item.connection_kind) },
    })) return
    setBusy(item.id)
    try {
      await post(token, `/v1/console/patterns/${item.id}/${approve ? 'approve' : 'deny'}`, approve ? { hours: hours[item.id] ? Number(hours[item.id]) : null } : { comment })
      notify(approve ? t('Allowed. Commands like this run without asking from now on.') : t('Denied. The agent keeps asking about each command.'))
    } catch { notify(t('This request was already decided or expired. The list was refreshed.')) }
    finally { setBusy(null); setDenying(null); refresh() }
  }
  if (!items.length) return null
  return <section className="patterns" aria-labelledby="patterns-title">
    <h2 id="patterns-title">{t('Permission to stop asking')}</h2>
    <ol className="tickets">{items.map(item => <li key={item.id} className="ticket pattern">
      <span className="pattern-tab">{t('Applies to future commands')}</span>
      <div className="ticket-head">
        <strong className="ticket-title">{t('{agent} wants to run commands like this without asking you', { agent: item.agent_name })}</strong>
        <span className="meta">{relative(item.created_at)}</span>
      </div>
      <p className="objective"><small>{t('Reason')}</small>{item.reason}</p>
      <PatternBody item={item} />
      {!item.reads_only && <p className="pattern-alert">{t('These commands can change data.')}</p>}
      <p className={`risk-why tone-${item.agent_risk}`}><b>{riskName(item.agent_risk)}:</b> {item.agent_risk_reason} <small>{t('as assessed by the agent')}</small></p>
      <details className="examples"><summary>{t('Examples the agent will send ({count})', { count: item.examples.length })}</summary>{item.examples.map((example, i) => <CommandView key={i} value={commandText(example)} />)}</details>
      <p className="pattern-effect">{t('If you allow it, whatever fits runs right away, only for this agent and only on {connection}. Each run stays in the history and can be cancelled. You can take the permission back in Connections, under Commands.', { connection: item.connection_name })}</p>
      <div className="ticket-foot">
        <span className="meta">{item.connection_name} · {connectorName(item.connection_kind)}</span>
        {canDecide && denying !== item.id && <div className="actions">
          <select aria-label={t('How long the permission lasts')} value={hours[item.id] ?? ''} onChange={event => setHours({ ...hours, [item.id]: event.target.value })}>{durations.map(([value, title]) => <option key={value} value={value}>{title}</option>)}</select>
          <button className="button pattern-allow" disabled={busy !== null} onClick={() => void answer(item, true)}>{t('Allow without asking')}</button>
          <button className="button deny" disabled={busy !== null} onClick={() => setDenying(item.id)}>{t('Deny')}</button>
        </div>}
      </div>
      {denying === item.id && <DenyBox busy={busy !== null} deny={comment => void answer(item, false, comment)} back={() => setDenying(null)} />}
    </li>)}</ol>
  </section>
}

/** The permissions in force on a connection, with how much each was used. */
export function ActivePatterns({ token, items, canDecide, changed, notify }: { token: string; items: PatternView[]; canDecide: boolean; changed: () => void; notify: (message: string) => void }) {
  const revoke = async (item: PatternView) => {
    if (!await confirmAction({ tone: 'caution', title: t('Take this permission back?'), body: t('Commands like this will ask for your approval again.'), action: t('Take back') })) return
    try { await api(token, `/v1/console/patterns/${item.id}`, { method: 'DELETE' }); notify(t('Permission taken back.')) }
    catch { notify(t('Could not take the permission back.')) }
    finally { changed() }
  }
  if (!items.length) return null
  return <section className="active-patterns"><h3>{t('Run without asking')}</h3>
    <ul className="rule-list">{items.map(item => <li key={item.id} className="rule">
      <div className="rule-head"><span className="pill pill-pattern">{item.agent_name}</span><span className="muted">{item.uses ? t('uses: {count}, last {time}', { count: item.uses, time: relative(item.last_used_at ?? item.created_at) }) : t('not used yet')} · {item.expires_epoch ? t('until {date}', { date: date(item.expires_epoch) }) : t('until you remove it')}</span>{canDecide && <button className="button ghost small" onClick={() => void revoke(item)}>{t('Take back')}</button>}</div>
      <PatternBody item={item} />
    </li>)}</ul></section>
}
