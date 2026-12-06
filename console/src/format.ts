import type { Connection, Template } from './api'

const translations: Record<string, string> = {
  awaiting_approval: 'Aguardando você', queued: 'Na fila', executing: 'Executando',
  completed: 'Concluído', failed: 'Falhou', denied: 'Recusado', cancelled_confirmed: 'Cancelado',
  outcome_unknown: 'Desfecho incerto', unknown: 'Regra desconhecida',
  mandatory_approval: 'Aprovação obrigatória', preapproved: 'Pré-aprovada',
  review_required: 'Revisão necessária', blocked: 'Bloqueado', authorized: 'Autorizado',
  cancellation_requested: 'Cancelamento solicitado', operator_decided: 'Decisão do operador',
  request_evaluated: 'Avaliado pela política', result_incomplete: 'Resultado incompleto',
  job_queued: 'Na fila', job_reserved: 'Reservado por um worker', job_dispatched: 'Em execução no worker',
  dispatch_suspended: 'Execuções pausadas', dispatch_resumed: 'Execuções retomadas',
  low: 'baixo', medium: 'médio', high: 'alto', unclassified: 'não classificado',
  once: 'Uso único', temporary: 'Temporária', conditional: 'Condicional',
  // Risk reasons (crates/heimdall-service/src/risk.rs); the rest fall back to plain words.
  no_parameter_filter: 'sem filtro por parâmetro: pode ler a tabela inteira até o limite',
  large_row_limit: 'limite de linhas alto', long_runtime_window: 'pode rodar por bastante tempo',
  database_aggregation: 'agregação feita no banco', bounded_aggregation: 'agregação com limite',
  bounded_generated_query: 'consulta gerada pelo Heimdall, com limite', read_only_transaction: 'transação somente leitura',
  parameterized_table_read: 'leitura de tabela com parâmetros tipados', parameterized_collection_read: 'leitura de coleção com parâmetros tipados',
  external_write: 'escreve em sistema externo', remote_write: 'escreve no destino', remote_delete: 'apaga no destino',
  remote_side_effect: 'tem efeito no destino', local_file_read: 'lê arquivo local', fixed_key_prefix: 'prefixo de chave fixo',
  bounded_key_lookup: 'busca de chaves com limite', fixed_http_path: 'caminho HTTP fixo', remote_api_call: 'chamada a API externa',
  unclassified_operations_require_explicit_policy_review: 'operação não classificada: revise a política',
  free_command: 'comando escrito pelo agente: pode ler ou alterar o que a conta da conexão alcança',
  command_rule_saved: 'Regra de comando salva', command_rule_deleted: 'Regra de comando removida',
}
export const label = (value: string) => translations[value] ?? value.replaceAll('_', ' ')
export const short = (value: string) => value.length > 16 ? `${value.slice(0, 8)}…${value.slice(-4)}` : value
export const date = (value: string | number) => new Date(typeof value === 'number' ? value * 1000 : `${value.replace(' ', 'T')}Z`).toLocaleString('pt-BR', { dateStyle: 'short', timeStyle: 'short' })
const epoch = (value: string) => new Date(`${value.replace(' ', 'T')}Z`).getTime() / 1000

/** "há 3 min" / "em 12 min" relative to now. */
export function relative(value: string | number, now = Date.now() / 1000) {
  const seconds = (typeof value === 'number' ? value : epoch(value)) - now
  const abs = Math.abs(seconds)
  const text = abs < 60 ? `${Math.max(1, Math.round(abs))} s` : abs < 3600 ? `${Math.round(abs / 60)} min` : abs < 86400 ? `${Math.round(abs / 3600)} h` : `${Math.round(abs / 86400)} d`
  return seconds < 0 ? `há ${text}` : `em ${text}`
}

export function destination(endpoint: Connection['endpoint']) {
  const value = endpoint as Record<string, unknown>
  // A file path can be long; the file name and its folder are enough to recognise it.
  if (typeof value.path === 'string' && !('host' in value)) return value.path.length > 48 ? `…/${value.path.split(/[\\/]/).slice(-2).join('/')}` : value.path
  const base = `${value.host}:${value.port}`
  if (typeof value.scheme === 'string') return `${value.scheme}://${base}${value.base_path ?? ''}`
  const place = value.database ?? value.keyspace ?? value.service ?? value.path ?? value.root
  return place ? `${base}/${String(place).replace(/^\//, '')}` : base
}

export const terminal = new Set(['completed', 'failed', 'denied', 'cancelled_confirmed', 'outcome_unknown'])

export type Command = { language: 'sql' | 'text'; text: string; exact: boolean }

type Field = string | { name?: string }
type Param = { name: string; column?: string; field?: string; kind: string; min?: number | null; max?: number | null; max_length?: number | null }
const names = (items: unknown) => Array.isArray(items) ? (items as Field[]).map(item => typeof item === 'string' ? item : String(item?.name ?? '')) : []
const constraint = (p: Param) => [
  p.kind === 'integer' ? 'inteiro' : p.kind === 'text' ? 'texto' : p.kind === 'boolean' ? 'booleano' : p.kind,
  p.min != null || p.max != null ? `${p.min ?? '…'}–${p.max ?? '…'}` : '',
  p.max_length ? `até ${p.max_length} caracteres` : '',
].filter(Boolean).join(', ')

/**
 * What the worker will run, rebuilt from the operation template. Postgres mirrors
 * `heimdall-connectors/src/postgres.rs` exactly; other dialects show the equivalent query.
 * Parameter values stay protected: only names, types and limits are shown.
 */
export function command(kind: string | undefined, template: Template | undefined): Command | null {
  if (!template) return null
  const t = template as unknown as Record<string, unknown>
  const params = (Array.isArray(t.parameters) ? t.parameters : []) as Param[]
  const legend = params.length ? `\n-- ${params.map((p, i) => `${placeholder(kind, p, i)} = ${p.name} (${constraint(p)})`).join('\n-- ')}` : ''
  if (typeof t.table === 'string') {
    const q = kind === 'mysql' || kind === 'mariadb' ? (s: string) => `\`${s}\`` : kind === 'sql_server' ? (s: string) => `[${s}]` : kind === 'cassandra' ? (s: string) => s : (s: string) => `"${s}"`
    const aliases = (t.aliases ?? {}) as Record<string, string>
    const transform = (t.transform ?? { kind: 'rows' }) as { kind: string; min_count?: number; by?: string; min_group_size?: number }
    const columns = names(t.columns)
    const projection = transform.kind === 'count' ? `CASE WHEN COUNT(*) >= ${transform.min_count} THEN COUNT(*) END AS "count"`
      : transform.kind === 'group_count' ? `${q(transform.by ?? '')}, COUNT(*) AS "count"`
        : columns.map(c => aliases[c] ? `${q(c)} AS ${q(aliases[c])}` : q(c)).join(', ')
    const table = q(t.table)
    const top = kind === 'sql_server' ? `TOP (${t.limit}) ` : ''
    let sql = `SELECT ${top}${projection}\nFROM ${table}`
    params.forEach((p, i) => { sql += `\n${i ? '  AND' : 'WHERE'} ${q(p.column ?? p.field ?? p.name)} = ${placeholder(kind, p, i)}` })
    if (transform.kind === 'group_count') sql += `\nGROUP BY ${q(transform.by ?? '')} HAVING COUNT(*) >= ${transform.min_group_size}\nORDER BY ${q(transform.by ?? '')}`
    if (kind !== 'sql_server') sql += kind === 'oracle' ? `\nFETCH FIRST ${t.limit} ROWS ONLY` : `\nLIMIT ${t.limit}`
    return { language: 'sql', text: sql + legend, exact: kind === 'postgres' }
  }
  if (typeof t.collection === 'string') {
    const filter = params.map(p => `${p.field ?? p.name}: <${p.name}>`).join(', ')
    const projection = names(t.columns).map(c => `${c}: 1`).join(', ')
    const counted = t.count_by as { source_field: string } | null | undefined
    const text = counted ? `db.${t.collection}.aggregate([\n  { $match: { ${filter} } },\n  { $group: { _id: "$${counted.source_field}", count: { $sum: 1 } } }\n])` : `db.${t.collection}.find(\n  { ${filter} },\n  { ${projection} }\n).limit(${t.limit})`
    return { language: 'text', text: text + legend.replaceAll('-- ', '// '), exact: false }
  }
  if (typeof t.command === 'string') return { language: 'text', text: `${t.command.toUpperCase()} ${t.key_prefix}<chave>\n// até ${t.max_keys} chaves, ${t.max_value_bytes} bytes por valor`, exact: false }
  if (typeof t.index === 'string') {
    const must = params.map(p => `{ "term": { "${p.field ?? p.name}": <${p.name}> } }`).join(', ')
    return { language: 'text', text: `GET /${t.index}/_search\n{\n  "_source": ${JSON.stringify(names(t.fields))},\n  "query": { "bool": { "filter": [${must}] } },\n  "from": ${t.from}, "size": ${t.size}\n}`, exact: false }
  }
  if (typeof t.method === 'string') {
    const effect = t.effect === 'external_write' ? 'escreve no sistema externo' : 'somente leitura'
    return { language: 'text', text: `${t.method.toUpperCase()} ${t.path}\n// ${effect}; resposta limitada a ${t.max_response_bytes} bytes${params.length ? `\n// parâmetros: ${params.map(p => `${p.name} (${constraint(p)})`).join(', ')}` : ''}`, exact: false }
  }
  return { language: 'text', text: JSON.stringify(t, null, 2), exact: false }
}

function placeholder(kind: string | undefined, _p: Param, i: number) {
  if (kind === 'postgres') return `$${i + 1}`
  if (kind === 'sql_server') return `@p${i + 1}`
  if (kind === 'oracle') return `:${i + 1}`
  return '?'
}

const keywords = /\b(SELECT|FROM|WHERE|AND|LIMIT|AS|CASE|WHEN|THEN|END|COUNT|GROUP BY|HAVING|ORDER BY|TOP|FETCH FIRST|ROWS ONLY)\b/g
/** Minimal SQL tokenizer for highlighting: keywords, quoted identifiers, placeholders, comments. */
export function sqlTokens(line: string): { kind: 'kw' | 'id' | 'ph' | 'num' | 'cm' | 'tx'; text: string }[] {
  if (line.trimStart().startsWith('--') || line.trimStart().startsWith('//')) return [{ kind: 'cm', text: line }]
  const out: { kind: 'kw' | 'id' | 'ph' | 'num' | 'cm' | 'tx'; text: string }[] = []
  const pattern = new RegExp(`${keywords.source}|("[^"]*"|\`[^\`]*\`|\\[[^\\]]*\\])|(\\$\\d+|@p\\d+|:\\d+|\\?|<[a-z_]+>)|(\\b\\d+\\b)`, 'g')
  let last = 0
  for (const match of line.matchAll(pattern)) {
    if (match.index > last) out.push({ kind: 'tx', text: line.slice(last, match.index) })
    out.push({ kind: match[1] ? 'kw' : match[2] ? 'id' : match[3] ? 'ph' : 'num', text: match[0] })
    last = match.index + match[0].length
  }
  if (last < line.length) out.push({ kind: 'tx', text: line.slice(last) })
  return out
}
