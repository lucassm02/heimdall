import { useEffect, useState, type FormEvent } from 'react'
import { api, post, type DispatchStatus, type IdentityRecord, type IssuedToken } from './api'
import { short } from './format'
import { Copy, Snippet } from './ui'

const gateway = () => window.location.port === '5173' ? 'http://127.0.0.1:8080' : window.location.origin
const placeholder = 'COLE_O_TOKEN'

/** Creates an access token for one MCP client (Claude Code, Codex…) and shows it once. */
export function TokenCreator({ token, created }: { token: string; created: (client: IdentityRecord, secret: string) => void }) {
  const [name, setName] = useState('Claude Code')
  const [busy, setBusy] = useState(false)
  const [error, setError] = useState('')
  const submit = async (event: FormEvent) => {
    event.preventDefault(); setBusy(true); setError('')
    try {
      const client = await post<IdentityRecord>(token, '/v1/identities', { kind: 'agent', display_name: name.trim(), roles: ['execute'] })
      created(client, (await post<IssuedToken>(token, `/v1/identities/${client.id}/tokens`)).token)
    } catch { setError('Não foi possível criar o token.') }
    finally { setBusy(false) }
  }
  return <form className="form" onSubmit={submit}>
    <label className="field"><span>Nome do cliente</span><input required maxLength={100} value={name} onChange={event => setName(event.target.value)} /><small>Aparece nos pedidos, por exemplo “Codex no notebook”.</small></label>
    {error && <p role="alert" className="form-error">{error}</p>}
    <div className="actions"><button className="button primary" disabled={busy}>{busy ? 'Criando…' : 'Criar token'}</button></div>
  </form>
}

type Client = 'claude' | 'codex' | 'other'
export function McpSetup({ agentToken }: { agentToken?: string }) {
  const [client, setClient] = useState<Client>('claude')
  const [where, setWhere] = useState<'local' | 'remote'>('local')
  const [remote, setRemote] = useState('https://sentry.exemplo.com')
  const url = `${(where === 'local' ? gateway() : remote).replace(/\/$/, '')}/mcp`
  const secret = agentToken ?? placeholder
  return <div className="mcp">
    <div className="mcp-options"><div className="segmented" role="radiogroup" aria-label="Cliente">{([['claude', 'Claude Code'], ['codex', 'Codex'], ['other', 'Outros clientes']] as const).map(([id, title]) => <button key={id} role="radio" aria-checked={client === id} className={client === id ? 'on' : ''} onClick={() => setClient(id)}>{title}</button>)}</div>
    <div className="segmented" role="radiogroup" aria-label="Onde está o gateway">{([['local', 'Neste computador'], ['remote', 'Em outro endereço']] as const).map(([id, title]) => <button key={id} role="radio" aria-checked={where === id} className={where === id ? 'on' : ''} onClick={() => setWhere(id)}>{title}</button>)}</div></div>
    {where === 'local'
      ? <p className="hint">O gateway escuta em {gateway()}. No WSL com rede espelhada o mesmo endereço funciona.</p>
      : <label className="field"><span>Endereço público do gateway</span><input value={remote} onChange={event => setRemote(event.target.value)} /><small>O gateway só escuta em 127.0.0.1. Para outra máquina, publique-o atrás de um proxy HTTPS (Caddy, Tailscale Serve) e use esse endereço.</small></label>}
    {client === 'claude' && <Snippet title="Terminal" text={`claude mcp add --transport http --scope user sentry ${url} --header "Authorization: Bearer ${secret}"`} note="--scope user deixa o Sentry disponível em todos os projetos. Confira com claude mcp list." />}
    {client === 'codex' && <>
      <Snippet title="~/.codex/config.toml (Windows: %USERPROFILE%\.codex\config.toml)" text={`[mcp_servers.sentry]\nurl = "${url}"\nbearer_token_env_var = "SENTRY_AGENT_TOKEN"`} />
      <Snippet title="Linux e WSL (~/.bashrc ou ~/.zshrc)" text={`export SENTRY_AGENT_TOKEN="${secret}"`} />
      <Snippet title="Windows (PowerShell)" text={`setx SENTRY_AGENT_TOKEN "${secret}"`} note="Abra um novo terminal antes de iniciar o Codex para ele ler a variável." />
    </>}
    {client === 'other' && <Snippet title="Clientes que só aceitam stdio (Claude Desktop, Cursor e outros)" text={JSON.stringify({ mcpServers: { sentry: { command: 'npx', args: ['-y', 'mcp-remote', url, '--header', 'Authorization:${SENTRY_AUTH}'], env: { SENTRY_AUTH: `Bearer ${secret}` } } } }, null, 2)} note="O mcp-remote faz a ponte entre stdio e o endpoint HTTP do Sentry. Precisa de Node.js." />}
    {!agentToken && <p className="hint">Troque {placeholder} por um token de acesso. Crie um token acima para ele já vir preenchido.</p>}
  </div>
}

type Props = { token: string; admin: boolean; openGuide: () => void; notify: (message: string) => void }

export function Settings({ token, admin, openGuide, notify }: Props) {
  const [clients, setClients] = useState<IdentityRecord[]>([])
  const [fresh, setFresh] = useState<{ client: IdentityRecord; secret: string } | null>(null)
  const [creating, setCreating] = useState(false)
  const [dispatch, setDispatch] = useState<DispatchStatus | null>(null)
  const [permission, setPermission] = useState(typeof Notification === 'undefined' ? 'unsupported' : Notification.permission)
  const [passwords, setPasswords] = useState({ current: '', next: '', confirm: '' })
  const load = () => { if (admin) api<IdentityRecord[]>(token, '/v1/identities').then(setClients).catch(() => setClients([])) }
  useEffect(load, [token, admin]) // eslint-disable-line react-hooks/exhaustive-deps
  useEffect(() => { if (admin) api<DispatchStatus>(token, '/v1/control/dispatch').then(setDispatch).catch(() => setDispatch(null)) }, [token, admin])

  const revoke = async (client: IdentityRecord) => {
    if (!window.confirm(`Revogar o token de ${client.display_name}? O cliente perde o acesso na hora.`)) return
    try { await post(token, `/v1/identities/${client.id}/revoke`); load(); notify(`Token revogado: ${client.display_name}`) }
    catch { notify('Não foi possível revogar o token.') }
  }
  const changePassword = async (event: FormEvent) => {
    event.preventDefault()
    if (passwords.next !== passwords.confirm) { notify('As senhas novas não conferem.'); return }
    try { await post(token, '/v1/console/password', { current_password: passwords.current, new_password: passwords.next }); setPasswords({ current: '', next: '', confirm: '' }); notify('Senha alterada.') }
    catch { notify('Senha atual incorreta ou senha nova com menos de 8 caracteres.') }
  }
  const toggleDispatch = async () => {
    if (!dispatch) return
    try {
      const next = await post<DispatchStatus>(token, `/v1/control/dispatch/${dispatch.suspended ? 'resume' : 'suspend'}`)
      setDispatch(next)
      notify(next.suspended ? `Execuções pausadas. ${next.cancelled_before_dispatch} pedidos saíram da fila.` : 'Execuções retomadas.')
    } catch { notify('Não foi possível alterar as execuções.') }
  }

  return <section className="page settings" aria-labelledby="settings-title">
    <header className="page-head"><div><h1 id="settings-title">Configurações</h1></div><button className="button ghost" onClick={openGuide}>Abrir guia de configuração</button></header>

    <section className="block" aria-labelledby="s-clients"><div className="block-head"><h2 id="s-clients">Tokens de acesso</h2><p>Cada cliente MCP (Claude Code, Codex…) usa um token próprio. Revogue para cortar o acesso na hora.</p></div>
      {clients.length > 0 && <ul className="rows">{clients.map(client => <li key={client.id} className="row"><span className="row-what"><strong>{client.display_name}</strong><span className="muted">{short(client.id)}</span></span>{admin && <button className="button ghost small" onClick={() => void revoke(client)}>Revogar</button>}</li>)}</ul>}
      {fresh ? <div className="token-box">
        <p>Token de <strong>{fresh.client.display_name}</strong>. Ele aparece só agora e já está nos comandos abaixo.</p>
        <div className="secret"><code>{fresh.secret}</code><Copy text={fresh.secret} labelText="Copiar" /></div>
        <button className="button ghost small" onClick={() => setFresh(null)}>Concluído</button>
      </div> : admin && (creating ? <TokenCreator token={token} created={(client, secret) => { load(); setFresh({ client, secret }); setCreating(false) }} /> : <button className="button" onClick={() => setCreating(true)}>Novo token</button>)}
    </section>

    <section className="block" aria-labelledby="s-mcp"><div className="block-head"><h2 id="s-mcp">Conectar via MCP</h2><p>O cliente lista as conexões, operações e nomes de variáveis, e pede execuções que você aprova aqui.</p></div>
      <McpSetup agentToken={fresh?.secret} />
    </section>

    <section className="block" aria-labelledby="s-password"><div className="block-head"><h2 id="s-password">Senha</h2><p>Protege o console e o cofre deste computador.</p></div>
      <form className="form" onSubmit={event => void changePassword(event)}>
        <div className="grid-2">
          <label className="field span-2"><span>Senha atual</span><input type="password" autoComplete="current-password" required value={passwords.current} onChange={event => setPasswords({ ...passwords, current: event.target.value })} /></label>
          <label className="field"><span>Nova senha</span><input type="password" autoComplete="new-password" minLength={8} required value={passwords.next} onChange={event => setPasswords({ ...passwords, next: event.target.value })} /></label>
          <label className="field"><span>Confirme a nova senha</span><input type="password" autoComplete="new-password" minLength={8} required value={passwords.confirm} onChange={event => setPasswords({ ...passwords, confirm: event.target.value })} /></label>
        </div>
        <div className="actions"><button className="button">Alterar senha</button></div>
      </form>
    </section>

    {permission !== 'unsupported' && <section className="block" aria-labelledby="s-notify"><div className="block-head"><h2 id="s-notify">Avisos no navegador</h2><p>No app desktop os avisos chegam pela bandeja.</p></div>
      <button className="button" disabled={permission === 'granted'} onClick={async () => setPermission(await Notification.requestPermission())}>{permission === 'granted' ? 'Avisos ativos' : 'Ativar avisos'}</button>
    </section>}

    {admin && dispatch && <section className="block" aria-labelledby="s-gateway"><div className="block-head"><h2 id="s-gateway">Pausar execuções</h2><p>Tira os pedidos da fila e cancela os que estão rodando. Cancelados não voltam sozinhos.</p></div>
      <button className={`button ${dispatch.suspended ? 'primary' : 'danger'}`} onClick={() => void toggleDispatch()}>{dispatch.suspended ? 'Retomar execuções' : 'Pausar todas as execuções'}</button>
    </section>}
  </section>
}
