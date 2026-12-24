import { useEffect, useState, type FormEvent, type ReactNode } from 'react'
import { api, post, type Connection } from './api'
import { date, type Command } from './format'
import { confirmAction } from './confirm'
import { CommandView } from './ui'
import { t } from './i18n'

/** One input of a free-form command. Mirrors `shape()` in crates/heimdall-connectors/src/command.rs. */
type Input = { name: string; label: string; type: 'line' | 'long' | 'json' | 'words' | 'number'; required?: boolean; options?: string[]; hint?: string }

const sql: Input[] = [{ name: 'statement', label: t('Command'), type: 'long', required: true }]
/** Picks the database on a connection made without one. */
const database: Input = { name: 'database', label: t('Database'), type: 'line', hint: t('Only for connections without a database.') }
const sqlIn: Input[] = [...sql, database]
const web: Input[] = [
  { name: 'method', label: t('Method'), type: 'line', required: true, options: ['GET', 'POST', 'PUT', 'PATCH', 'DELETE', 'HEAD'] },
  { name: 'path', label: t('Path'), type: 'line', required: true, hint: '/orders?status=open' },
  { name: 'body', label: t('Body'), type: 'long' },
  { name: 'headers', label: t('Headers (JSON)'), type: 'json' },
]

export const commandInputs: Record<string, Input[]> = {
  postgres: sqlIn, sql_server: sqlIn, mysql: sqlIn, mariadb: sqlIn, oracle: sql, sqlite: sql, cassandra: sql,
  http: web, elasticsearch: web, opensearch: web,
  s3: [web[0], { name: 'path', label: t('Path'), type: 'line', required: true, hint: '/bucket/folder/file.txt' }, { name: 'query', label: 'Query string', type: 'line', hint: 'list-type=2&prefix=folder/' }, { name: 'body', label: t('Content'), type: 'long' }],
  minio: [],
  graphql: [{ name: 'query', label: t('GraphQL query'), type: 'long', required: true }, { name: 'variables', label: t('Variables (JSON)'), type: 'json' }],
  soap: [{ name: 'action', label: 'SOAPAction', type: 'line' }, { name: 'envelope', label: t('XML envelope'), type: 'long', required: true }],
  grpc: [{ name: 'method', label: t('Method'), type: 'line', required: true, hint: '/package.Service/Method' }, { name: 'message', label: t('Message (JSON)'), type: 'json', required: true }],
  mongo: [{ name: 'command', label: t('Command (document)'), type: 'json', required: true, hint: '{"find": "orders", "filter": {"status": "open"}}' }, database],
  redis: [{ name: 'args', label: t('Command'), type: 'words', required: true, hint: 'GET orders:42' }],
  memcached: [{ name: 'command', label: t('Command'), type: 'line', required: true, hint: 'get orders:42' }, { name: 'data', label: t('Data (for set/add)'), type: 'long' }],
  dynamodb: [{ name: 'action', label: t('Action'), type: 'line', required: true, hint: 'Query, GetItem, PutItem…' }, { name: 'payload', label: 'Payload (JSON)', type: 'json', required: true }],
  sqs: [{ name: 'action', label: t('Action'), type: 'line', required: true, hint: 'SendMessage, ReceiveMessage…' }, { name: 'payload', label: 'Payload (JSON)', type: 'json', required: true }],
  ssh: [{ name: 'command', label: t('Command'), type: 'long', required: true, hint: 'systemctl status nginx' }, { name: 'stdin', label: t('Input (stdin)'), type: 'long' }],
  sftp: [{ name: 'action', label: t('Action'), type: 'line', required: true, options: ['list', 'read', 'write', 'delete', 'mkdir', 'rmdir', 'rename', 'stat'] }, { name: 'path', label: t('Path'), type: 'line', required: true }, { name: 'content', label: t('Content (write)'), type: 'long' }, { name: 'to', label: t('New path (rename)'), type: 'line' }],
  rabbitmq: [{ name: 'action', label: t('Action'), type: 'line', required: true, options: ['publish', 'get'] }, { name: 'exchange', label: 'Exchange', type: 'line' }, { name: 'routing_key', label: 'Routing key', type: 'line' }, { name: 'queue', label: t('Queue'), type: 'line' }, { name: 'body', label: t('Message'), type: 'long' }],
  kafka: [{ name: 'action', label: t('Action'), type: 'line', required: true, options: ['produce', 'consume'] }, { name: 'topic', label: t('Topic'), type: 'line', required: true }, { name: 'key', label: t('Key'), type: 'line' }, { name: 'value', label: t('Message'), type: 'long' }, { name: 'group_id', label: t('Consumer group'), type: 'line' }, { name: 'max_messages', label: t('Maximum messages'), type: 'number' }],
}
commandInputs.minio = commandInputs.s3

const pretty = (value: unknown) => typeof value === 'string' ? value : JSON.stringify(value, null, 2)

/** How a free-form command reads in the panel: SQL as SQL, the rest as labelled lines. */
export function commandText(command: Record<string, unknown> | null | undefined): Command | null {
  if (!command) return null
  // The database a multi-database connection runs in is part of what the operator approves.
  if (typeof command.statement === 'string') return { language: 'sql', text: command.database ? `-- ${t('database')}: ${String(command.database)}\n${command.statement}` : command.statement, exact: true }
  if (typeof command.command === 'string' && !('data' in command)) return { language: 'text', text: command.stdin ? `${command.command}\n\nstdin:\n${pretty(command.stdin)}` : command.command, exact: true }
  const lines: string[] = []
  // Only what the first line already says is left out below: the rest is what the operator approves.
  const said = ['args']
  if (command.method) { lines.push([command.method, command.path].filter(Boolean).join(' ') + (command.path && command.query ? `?${command.query}` : '')); said.push('method', 'path', ...(command.path ? ['query'] : [])) }
  else if (command.action) { lines.push([command.action, command.path ?? command.topic ?? command.queue ?? command.exchange].filter(Boolean).join(' ')); said.push('action', 'path') }
  if (Array.isArray(command.args)) lines.push(command.args.join(' '))
  for (const [key, value] of Object.entries(command)) {
    if (said.includes(key) || value === null || value === undefined || value === '') continue
    if (lines.length && ['topic', 'queue', 'exchange'].includes(key) && lines[0].includes(String(value))) continue
    lines.push('', `${key}:`, pretty(value))
  }
  return { language: 'text', text: lines.join('\n').trim(), exact: true }
}

/** First line of the command, for lists. */
export function commandSummary(command: Record<string, unknown> | null | undefined) {
  const text = commandText(command)?.text ?? t('Command')
  const first = text.split('\n').find(line => line.trim()) ?? text
  return first.length > 120 ? `${first.slice(0, 117)}…` : first
}

/** Kinds `heimdall_describe_structure` covers. Mirrors crates/heimdall-service/src/structure.rs. */
const hasStructure = ['postgres', 'sql_server', 'mysql', 'mariadb', 'oracle', 'sqlite', 'cassandra', 'mongo', 'elasticsearch', 'opensearch']

type Rule = { id: string; connection_id: string; command: Record<string, unknown>; decision: 'allow' | 'deny'; note: string; created_at: string }

/** The exact commands this connection runs without asking (or never runs), and a form to add one. */
export function CommandRules({ token, admin, connection, notify, structure, children }: { token: string; admin: boolean; connection: Connection; notify: (message: string) => void; structure: (allowed: boolean) => void; children?: ReactNode }) {
  const inputs = commandInputs[connection.kind] ?? []
  const blank = () => Object.fromEntries(inputs.map(input => [input.name, input.options?.[0] ?? '']))
  const [rules, setRules] = useState<Rule[] | null>(null)
  const [adding, setAdding] = useState(false)
  const [values, setValues] = useState<Record<string, string>>(blank)
  const [decision, setDecision] = useState<'allow' | 'deny'>('allow')
  const [note, setNote] = useState('')
  const [filter, setFilter] = useState('')
  const [busy, setBusy] = useState(false)
  const load = () => api<Rule[]>(token, `/v1/console/connections/${connection.id}/commands`).then(setRules).catch(() => setRules([]))
  useEffect(() => { void load() }, [connection.id]) // eslint-disable-line react-hooks/exhaustive-deps

  const build = (): Record<string, unknown> => {
    const command: Record<string, unknown> = {}
    for (const input of inputs) {
      const raw = values[input.name]?.trim() ?? ''
      if (!raw) continue
      if (input.type === 'json') command[input.name] = JSON.parse(raw)
      else if (input.type === 'words') command[input.name] = raw.split(/\s+/)
      else if (input.type === 'number') command[input.name] = Number(raw)
      else command[input.name] = input.type === 'long' ? values[input.name] : raw
    }
    return command
  }
  const save = async (event: FormEvent) => {
    event.preventDefault()
    let command: Record<string, unknown>
    try { command = build() } catch { notify(t('A JSON field is not well formed.')); return }
    setBusy(true)
    try {
      await post(token, `/v1/console/connections/${connection.id}/commands`, { command, decision, note })
      notify(decision === 'allow' ? t('Command allowed. The agent runs this command without asking.') : t('Command blocked. The agent can no longer run it.'))
      setValues(blank()); setNote(''); setAdding(false); await load()
    } catch { notify(t('Heimdall refused the command. Check the required fields.')) }
    finally { setBusy(false) }
  }
  const remove = async (rule: Rule) => {
    if (!await confirmAction({ title: t('Remove this rule?'), body: t('The command will ask for your approval again.'), action: t('Remove rule') })) return
    try { await api(token, `/v1/console/commands/${rule.id}`, { method: 'DELETE' }); notify(t('Rule removed.')); await load() }
    catch { notify(t('Could not remove the rule.')) }
  }
  const shown = (rules ?? []).filter(rule => !filter || JSON.stringify(rule.command).toLowerCase().includes(filter.toLowerCase()) || rule.note.toLowerCase().includes(filter.toLowerCase()))

  return <div className="command-rules">
    <p className="muted">{t('The agent can run any command on this connection. A new command waits for your approval; the ones listed below already have an answer. Choosing Always allow when you approve a request also adds the command here. Even when allowed, it shows in the history and can be cancelled.')}</p>
    {hasStructure.includes(connection.kind) && <label className="check"><input type="checkbox" disabled={!admin} checked={connection.structure_allowed} onChange={event => structure(event.target.checked)} />{t('Let agents look up tables, columns and types without asking. Heimdall writes these lookups itself; they read names only, never data.')}</label>}
    {children}
    {rules && rules.length > 3 && <input className="search" type="search" placeholder={t('Search commands')} aria-label={t('Search commands')} value={filter} onChange={event => setFilter(event.target.value)} />}
    {rules === null ? <p className="muted">{t('Loading…')}</p> : shown.length ? <ul className="rule-list">{shown.map(rule => <li key={rule.id} className="rule">
      <div className="rule-head"><span className={`pill ${rule.decision === 'allow' ? 'pill-allow' : 'pill-deny'}`}>{rule.decision === 'allow' ? t('Always allowed') : t('Always blocked')}</span><span className="muted">{rule.note || t('since {date}', { date: date(rule.created_at) })}</span>{admin && <button className="button ghost small" onClick={() => void remove(rule)}>{t('Remove')}</button>}</div>
      <CommandView value={commandText(rule.command)} />
    </li>)}</ul> : <p className="muted">{filter ? t('No command with that text.') : t('No command allowed or blocked yet. Every new command will ask for your approval.')}</p>}
    {admin && inputs.length > 0 && (adding ? <form className="form editor" onSubmit={event => void save(event)}>
      <h3>{t('Add command')}</h3>
      <div className="segmented" role="radiogroup" aria-label={t('Decision')}>{([['allow', t('Always allow')], ['deny', t('Always block')]] as const).map(([id, title]) => <button type="button" key={id} role="radio" aria-checked={decision === id} className={decision === id ? 'on' : ''} onClick={() => setDecision(id)}>{title}</button>)}</div>
      {inputs.map(input => <label key={input.name} className="field"><span>{input.label}{input.required ? '' : ` ${t('(optional)')}`}</span>
        {input.options ? <select value={values[input.name] ?? ''} onChange={event => setValues({ ...values, [input.name]: event.target.value })}>{input.options.map(option => <option key={option}>{option}</option>)}</select>
          : input.type === 'long' || input.type === 'json' ? <textarea className="code" rows={input.type === 'json' ? 4 : 5} spellCheck={false} required={input.required} placeholder={input.hint} value={values[input.name] ?? ''} onChange={event => setValues({ ...values, [input.name]: event.target.value })} />
            : <input required={input.required} type={input.type === 'number' ? 'number' : 'text'} placeholder={input.hint} value={values[input.name] ?? ''} onChange={event => setValues({ ...values, [input.name]: event.target.value })} />}
      </label>)}
      <label className="field"><span>{t('Note')} {t('(optional)')}</span><input maxLength={200} placeholder={t('What this command is for')} value={note} onChange={event => setNote(event.target.value)} /></label>
      <p className="hint">{t('Applies only to this exact command. Any difference, even one extra space, makes it ask for approval again.')}</p>
      <div className="actions"><button className="button primary" disabled={busy}>{decision === 'allow' ? t('Always allow') : t('Always block')}</button><button type="button" className="button ghost" onClick={() => setAdding(false)}>{t('Discard')}</button></div>
    </form> : <div className="actions"><button className="button" onClick={() => setAdding(true)}>{t('Add command')}</button></div>)}
  </div>
}
