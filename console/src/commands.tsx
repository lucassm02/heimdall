import { useEffect, useState, type FormEvent } from 'react'
import { api, post, type Connection } from './api'
import { date, type Command } from './format'
import { CommandView } from './ui'

/** One input of a free-form command. Mirrors `shape()` in crates/heimdall-connectors/src/command.rs. */
type Input = { name: string; label: string; type: 'line' | 'long' | 'json' | 'words' | 'number'; required?: boolean; options?: string[]; hint?: string }

const sql: Input[] = [{ name: 'statement', label: 'Comando', type: 'long', required: true }]
const web: Input[] = [
  { name: 'method', label: 'Método', type: 'line', required: true, options: ['GET', 'POST', 'PUT', 'PATCH', 'DELETE', 'HEAD'] },
  { name: 'path', label: 'Caminho', type: 'line', required: true, hint: '/orders?status=open' },
  { name: 'body', label: 'Corpo', type: 'long' },
  { name: 'headers', label: 'Cabeçalhos (JSON)', type: 'json' },
]

export const commandInputs: Record<string, Input[]> = {
  postgres: sql, sql_server: sql, mysql: sql, mariadb: sql, oracle: sql, sqlite: sql, cassandra: sql,
  http: web, elasticsearch: web, opensearch: web,
  s3: [web[0], { name: 'path', label: 'Caminho', type: 'line', required: true, hint: '/bucket/pasta/arquivo.txt' }, { name: 'query', label: 'Query string', type: 'line', hint: 'list-type=2&prefix=pasta/' }, { name: 'body', label: 'Conteúdo', type: 'long' }],
  minio: [],
  graphql: [{ name: 'query', label: 'Query GraphQL', type: 'long', required: true }, { name: 'variables', label: 'Variáveis (JSON)', type: 'json' }],
  soap: [{ name: 'action', label: 'SOAPAction', type: 'line' }, { name: 'envelope', label: 'Envelope XML', type: 'long', required: true }],
  grpc: [{ name: 'method', label: 'Método', type: 'line', required: true, hint: '/pacote.Servico/Metodo' }, { name: 'message_base64', label: 'Mensagem (protobuf em base64)', type: 'long', required: true }],
  mongo: [{ name: 'command', label: 'Comando (documento)', type: 'json', required: true, hint: '{"find": "orders", "filter": {"status": "open"}}' }],
  redis: [{ name: 'args', label: 'Comando', type: 'words', required: true, hint: 'GET pedidos:42' }],
  memcached: [{ name: 'command', label: 'Comando', type: 'line', required: true, hint: 'get pedidos:42' }, { name: 'data', label: 'Dados (para set/add)', type: 'long' }],
  dynamodb: [{ name: 'action', label: 'Ação', type: 'line', required: true, hint: 'Query, GetItem, PutItem…' }, { name: 'payload', label: 'Payload (JSON)', type: 'json', required: true }],
  sqs: [{ name: 'action', label: 'Ação', type: 'line', required: true, hint: 'SendMessage, ReceiveMessage…' }, { name: 'payload', label: 'Payload (JSON)', type: 'json', required: true }],
  sftp: [{ name: 'action', label: 'Ação', type: 'line', required: true, options: ['list', 'read', 'write', 'delete', 'mkdir', 'rmdir', 'rename', 'stat'] }, { name: 'path', label: 'Caminho', type: 'line', required: true }, { name: 'content', label: 'Conteúdo (write)', type: 'long' }, { name: 'to', label: 'Novo caminho (rename)', type: 'line' }],
  rabbitmq: [{ name: 'action', label: 'Ação', type: 'line', required: true, options: ['publish', 'get'] }, { name: 'exchange', label: 'Exchange', type: 'line' }, { name: 'routing_key', label: 'Routing key', type: 'line' }, { name: 'queue', label: 'Fila', type: 'line' }, { name: 'body', label: 'Mensagem', type: 'long' }],
  kafka: [{ name: 'action', label: 'Ação', type: 'line', required: true, options: ['produce', 'consume'] }, { name: 'topic', label: 'Tópico', type: 'line', required: true }, { name: 'key', label: 'Chave', type: 'line' }, { name: 'value', label: 'Mensagem', type: 'long' }, { name: 'group_id', label: 'Grupo de consumo', type: 'line' }, { name: 'max_messages', label: 'Máximo de mensagens', type: 'number' }],
}
commandInputs.minio = commandInputs.s3

const pretty = (value: unknown) => typeof value === 'string' ? value : JSON.stringify(value, null, 2)

/** How a free-form command reads in the panel: SQL as SQL, the rest as labelled lines. */
export function commandText(command: Record<string, unknown> | null | undefined): Command | null {
  if (!command) return null
  if (typeof command.statement === 'string') return { language: 'sql', text: command.statement, exact: true }
  const lines: string[] = []
  if (command.method && command.path) lines.push(`${command.method} ${command.path}${command.query ? `?${command.query}` : ''}`)
  else if (command.action) lines.push([command.action, command.path ?? command.topic ?? command.queue ?? command.exchange].filter(Boolean).join(' '))
  if (Array.isArray(command.args)) lines.push(command.args.join(' '))
  for (const [key, value] of Object.entries(command)) {
    if (['method', 'path', 'query', 'action', 'args', 'statement'].includes(key) || value === null || value === undefined || value === '') continue
    if (lines.length && ['topic', 'queue', 'exchange'].includes(key) && lines[0].includes(String(value))) continue
    lines.push('', `${key}:`, pretty(value))
  }
  return { language: 'text', text: lines.join('\n').trim(), exact: true }
}

/** First line of the command, for lists. */
export function commandSummary(command: Record<string, unknown> | null | undefined) {
  const text = commandText(command)?.text ?? 'Comando'
  const first = text.split('\n').find(line => line.trim()) ?? text
  return first.length > 120 ? `${first.slice(0, 117)}…` : first
}

type Rule = { id: string; connection_id: string; command: Record<string, unknown>; decision: 'allow' | 'deny'; note: string; created_at: string }

/** The exact commands this connection runs without asking (or never runs), and a form to add one. */
export function CommandRules({ token, admin, connection, notify }: { token: string; admin: boolean; connection: Connection; notify: (message: string) => void }) {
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
    try { command = build() } catch { notify('Um campo JSON não está bem formado.'); return }
    setBusy(true)
    try {
      await post(token, `/v1/console/connections/${connection.id}/commands`, { command, decision, note })
      notify(decision === 'allow' ? 'Comando liberado. O agente roda esse comando sem perguntar.' : 'Comando bloqueado. O agente não consegue mais rodá-lo.')
      setValues(blank()); setNote(''); setAdding(false); await load()
    } catch { notify('O Heimdall recusou o comando. Confira os campos obrigatórios.') }
    finally { setBusy(false) }
  }
  const remove = async (rule: Rule) => {
    if (!window.confirm('Remover esta regra? O comando volta a pedir sua aprovação.')) return
    try { await api(token, `/v1/console/commands/${rule.id}`, { method: 'DELETE' }); notify('Regra removida.'); await load() }
    catch { notify('Não foi possível remover a regra.') }
  }
  const shown = (rules ?? []).filter(rule => !filter || JSON.stringify(rule.command).toLowerCase().includes(filter.toLowerCase()) || rule.note.toLowerCase().includes(filter.toLowerCase()))

  return <div className="command-rules">
    <p className="muted">O agente pode rodar qualquer comando nesta conexão. Um comando novo espera sua aprovação no painel; os da lista abaixo já têm resposta. Escolher <strong>Permitir sempre</strong> ao aprovar um pedido também adiciona o comando aqui. Mesmo liberado, ele aparece no histórico e pode ser cancelado.</p>
    {rules && rules.length > 3 && <input className="search" type="search" placeholder="Buscar comando" aria-label="Buscar comando" value={filter} onChange={event => setFilter(event.target.value)} />}
    {rules === null ? <p className="muted">Carregando…</p> : shown.length ? <ul className="rule-list">{shown.map(rule => <li key={rule.id} className="rule">
      <div className="rule-head"><span className={`pill ${rule.decision === 'allow' ? 'pill-allow' : 'pill-deny'}`}>{rule.decision === 'allow' ? 'Sempre permitido' : 'Sempre bloqueado'}</span><span className="muted">{rule.note || `desde ${date(rule.created_at)}`}</span>{admin && <button className="button ghost small" onClick={() => void remove(rule)}>Remover</button>}</div>
      <CommandView value={commandText(rule.command)} />
    </li>)}</ul> : <p className="muted">{filter ? 'Nenhum comando com esse texto.' : 'Nenhum comando liberado ou bloqueado ainda. Todo comando novo vai pedir sua aprovação.'}</p>}
    {admin && inputs.length > 0 && (adding ? <form className="form editor" onSubmit={event => void save(event)}>
      <h3>Cadastrar comando</h3>
      <div className="segmented" role="radiogroup" aria-label="Decisão">{([['allow', 'Permitir sempre'], ['deny', 'Bloquear sempre']] as const).map(([id, title]) => <button type="button" key={id} role="radio" aria-checked={decision === id} className={decision === id ? 'on' : ''} onClick={() => setDecision(id)}>{title}</button>)}</div>
      {inputs.map(input => <label key={input.name} className="field"><span>{input.label}{input.required ? '' : ' (opcional)'}</span>
        {input.options ? <select value={values[input.name] ?? ''} onChange={event => setValues({ ...values, [input.name]: event.target.value })}>{input.options.map(option => <option key={option}>{option}</option>)}</select>
          : input.type === 'long' || input.type === 'json' ? <textarea className="code" rows={input.type === 'json' ? 4 : 5} spellCheck={false} required={input.required} placeholder={input.hint} value={values[input.name] ?? ''} onChange={event => setValues({ ...values, [input.name]: event.target.value })} />
            : <input required={input.required} type={input.type === 'number' ? 'number' : 'text'} placeholder={input.hint} value={values[input.name] ?? ''} onChange={event => setValues({ ...values, [input.name]: event.target.value })} />}
      </label>)}
      <label className="field"><span>Observação (opcional)</span><input maxLength={200} placeholder="Para que serve este comando" value={note} onChange={event => setNote(event.target.value)} /></label>
      <p className="hint">Vale só para este comando exato. Qualquer diferença, até um espaço a mais, faz o comando pedir aprovação de novo.</p>
      <div className="actions"><button className="button primary" disabled={busy}>{decision === 'allow' ? 'Permitir sempre' : 'Bloquear sempre'}</button><button type="button" className="button ghost" onClick={() => setAdding(false)}>Descartar</button></div>
    </form> : <div className="actions"><button className="button" onClick={() => setAdding(true)}>Cadastrar comando</button></div>)}
  </div>
}
