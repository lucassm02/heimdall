import { useEffect, useState, type FormEvent } from 'react'
import { api, post, signInState, type DispatchStatus, type IdentityRecord, type IssuedToken } from './api'
import { short } from './format'
import { Copy, Snippet } from './ui'

const gateway = () => window.location.port === '5173' ? 'http://127.0.0.1:47821' : window.location.origin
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
  const [remote, setRemote] = useState('https://heimdall.exemplo.com')
  const url = `${(where === 'local' ? gateway() : remote).replace(/\/$/, '')}/mcp`
  const secret = agentToken ?? placeholder
  return <div className="mcp">
    <div className="mcp-options"><div className="segmented" role="radiogroup" aria-label="Cliente">{([['claude', 'Claude Code'], ['codex', 'Codex'], ['other', 'Outros clientes']] as const).map(([id, title]) => <button key={id} role="radio" aria-checked={client === id} className={client === id ? 'on' : ''} onClick={() => setClient(id)}>{title}</button>)}</div>
    <div className="segmented" role="radiogroup" aria-label="Onde está o gateway">{([['local', 'Neste computador'], ['remote', 'Em outro endereço']] as const).map(([id, title]) => <button key={id} role="radio" aria-checked={where === id} className={where === id ? 'on' : ''} onClick={() => setWhere(id)}>{title}</button>)}</div></div>
    {where === 'local'
      ? <p className="hint">O gateway escuta em {gateway()}. Agente rodando no WSL? Ligue Compatibilidade com WSL, mais abaixo: ela conecta pelo próprio WSL, sem rede nem firewall.</p>
      : <label className="field"><span>Endereço público do gateway</span><input value={remote} onChange={event => setRemote(event.target.value)} /><small>O gateway só escuta em 127.0.0.1. Para outra máquina, publique-o atrás de um proxy HTTPS (Caddy, Tailscale Serve) e use esse endereço.</small></label>}
    {client === 'claude' && <Snippet title="Terminal" text={`claude mcp add --transport http --scope user heimdall ${url} --header "Authorization: Bearer ${secret}"`} note="--scope user deixa o Heimdall disponível em todos os projetos. Confira com claude mcp list." />}
    {client === 'codex' && <>
      <Snippet title="~/.codex/config.toml (Windows: %USERPROFILE%\.codex\config.toml)" text={`[mcp_servers.heimdall]\nurl = "${url}"\nbearer_token_env_var = "HEIMDALL_AGENT_TOKEN"`} />
      <Snippet title="Linux e WSL (~/.bashrc ou ~/.zshrc)" text={`export HEIMDALL_AGENT_TOKEN="${secret}"`} />
      <Snippet title="Windows (PowerShell)" text={`setx HEIMDALL_AGENT_TOKEN "${secret}"`} note="Abra um novo terminal antes de iniciar o Codex para ele ler a variável." />
    </>}
    {client === 'other' && <Snippet title="Clientes que só aceitam stdio (Claude Desktop, Cursor e outros)" text={JSON.stringify({ mcpServers: { heimdall: { command: 'npx', args: ['-y', 'mcp-remote', url, '--header', 'Authorization:${HEIMDALL_AUTH}'], env: { HEIMDALL_AUTH: `Bearer ${secret}` } } } }, null, 2)} note="O mcp-remote faz a ponte entre stdio e o endpoint HTTP do Heimdall. Precisa de Node.js." />}
    {!agentToken && <p className="hint">Troque {placeholder} por um token de acesso. Crie um token acima para ele já vir preenchido.</p>}
  </div>
}

type Wsl = { enabled: boolean; installable: boolean; executable: string }
/** C:\Program Files\Heimdall\x.exe → /mnt/c/Program Files/Heimdall/x.exe */
const wslPath = (path: string) => path.replace(/^([A-Za-z]):\\/, (_, drive: string) => `/mnt/${drive.toLowerCase()}/`).replaceAll('\\', '/')

/** Opt-in: lets agents inside WSL reach Heimdall through WSL interop (stdio), with no network. */
function WslCompat({ token, agentToken, notify }: { token: string; agentToken?: string; notify: (message: string) => void }) {
  const [wsl, setWsl] = useState<Wsl | null>(null)
  const [secret, setSecret] = useState(agentToken ?? '')
  const [installing, setInstalling] = useState(false)
  const [output, setOutput] = useState<{ ok: boolean; text: string } | null>(null)
  useEffect(() => { api<Wsl>(token, '/v1/control/wsl').then(setWsl).catch(() => setWsl(null)) }, [token])
  if (!wsl) return null
  const toggle = async (enabled: boolean) => {
    try { setWsl(await post<Wsl>(token, '/v1/control/wsl', { enabled })); setOutput(null) }
    catch { notify('Não foi possível salvar a compatibilidade com WSL.') }
  }
  const install = async (event: FormEvent) => {
    event.preventDefault()
    setInstalling(true); setOutput(null)
    try { const result = await post<{ ok: boolean; output: string }>(token, '/v1/control/wsl/install', { token: secret.trim() }); setOutput({ ok: result.ok, text: result.output.trim() }); notify(result.ok ? 'Heimdall registrado no WSL.' : 'O WSL respondeu com erro. Veja a saída.') }
    catch { setOutput({ ok: false, text: 'Não deu certo. Confira se o token é de um agente ativo e se o WSL está instalado.' }) }
    finally { setInstalling(false) }
  }
  const exe = wslPath(wsl.executable || 'C:\\Program Files\\Heimdall\\heimdall-service.exe')
  const shown = secret.trim() || placeholder
  return <section className="block" aria-labelledby="s-wsl"><div className="block-head"><h2 id="s-wsl">Compatibilidade com WSL</h2><p>Para agentes (Claude Code, Codex) que rodam dentro do WSL. Eles abrem o Heimdall do Windows pelo próprio WSL e conversam por stdio: não precisa de rede, firewall nem modo mirrored.</p></div>
    <label className="check"><input type="checkbox" checked={wsl.enabled} onChange={event => void toggle(event.target.checked)} /> Habilitar compatibilidade com WSL</label>
    {wsl.enabled && <>
      <form className="form" onSubmit={event => void install(event)}>
        <label className="field"><span>Token do agente</span><input required type="password" autoComplete="off" spellCheck={false} placeholder="Cole um token de acesso ou crie um acima" value={secret} onChange={event => setSecret(event.target.value)} /><small>O token vai para o WSL por variável de ambiente, nunca pela linha de comando.</small></label>
        {wsl.installable
          ? <div className="actions"><button className="button primary" disabled={installing || !secret.trim()}>{installing ? 'Configurando…' : 'Configurar no WSL'}</button><p className="hint">Usa o wsl.exe para registrar o Heimdall no Claude Code e no Codex da distribuição padrão.</p></div>
          : <p className="hint">A configuração automática roda no Heimdall para Windows. Aqui, use os comandos abaixo dentro do WSL.</p>}
      </form>
      {output && <pre className={`preview ${output.ok ? '' : 'form-error'}`}>{output.text || (output.ok ? 'Pronto.' : 'Sem saída.')}</pre>}
      <Snippet title="Claude Code no WSL (manual)" text={`claude mcp add --scope user heimdall -e WSLENV=HEIMDALL_MCP_TOKEN -e HEIMDALL_MCP_TOKEN=${shown} -- "${exe}" mcp-stdio`} note="Confira com claude mcp list. O Heimdall precisa estar aberto no Windows." />
      <Snippet title="Codex no WSL (manual)" text={`codex mcp add heimdall --env WSLENV=HEIMDALL_MCP_TOKEN --env HEIMDALL_MCP_TOKEN=${shown} -- "${exe}" mcp-stdio`} />
    </>}
  </section>
}

type Network = { saved: 'local' | 'network'; active: 'local' | 'network'; configurable: boolean; restartable: boolean; allowlist: { enabled: boolean; entries: string[] } }
const scopes = [['local', 'Só este computador', 'Escuta em 127.0.0.1. Nada de fora do computador alcança o Heimdall.'], ['network', 'Qualquer máquina da rede', 'Escuta em todas as interfaces. Serve para clientes no WSL em modo NAT ou em outras máquinas; cada pedido continua exigindo token e a sua aprovação.']] as const

/** Who can reach the gateway. Saved now, applied when the service starts again. */
function NetworkAccess({ token, notify }: { token: string; notify: (message: string) => void }) {
  const [network, setNetwork] = useState<Network | null>(null)
  const [restarting, setRestarting] = useState(false)
  const [allow, setAllow] = useState({ enabled: false, text: '' })
  const show = (next: Network) => { setNetwork(next); setAllow({ enabled: next.allowlist.enabled, text: next.allowlist.entries.join('\n') }) }
  const load = () => api<Network>(token, '/v1/control/network').then(show).catch(() => setNetwork(null))
  useEffect(() => { void load() }, [token]) // eslint-disable-line react-hooks/exhaustive-deps
  if (!network) return null
  const choose = async (scope: Network['saved']) => {
    try { show(await post<Network>(token, '/v1/control/network', { scope })) }
    catch { notify('Não foi possível salvar o acesso pela rede.') }
  }
  const restart = async () => {
    setRestarting(true)
    try {
      await post(token, '/v1/control/restart')
      // The service exits and the desktop app starts it again; wait until it answers.
      for (let i = 0; i < 60; i++) {
        await new Promise(resolve => window.setTimeout(resolve, 500))
        if (await fetch('/health/ready', { cache: 'no-store' }).then(r => r.ok, () => false)) { await load(); notify('Heimdall reiniciado.'); return }
      }
      notify('O Heimdall não voltou em 30 s. Abra o app de novo pela bandeja.')
    } catch { notify('Não foi possível reiniciar o Heimdall.') }
    finally { setRestarting(false) }
  }
  const saveAllow = async (event: FormEvent) => {
    event.preventDefault()
    const entries = allow.text.split(/[\s,]+/).filter(Boolean)
    if (allow.enabled && !entries.length) { notify('Liste pelo menos um IP ou faixa, ou desligue a restrição.'); return }
    try { show(await post<Network>(token, '/v1/control/network/allowlist', { enabled: allow.enabled, entries })); notify(allow.enabled ? 'IPs liberados salvos. Já vale para as próximas conexões.' : 'Restrição por IP desligada.') }
    catch { notify('Algum endereço é inválido. Use um IP (192.168.0.10) ou uma faixa (172.16.0.0/12).') }
  }
  const pending = network.saved !== network.active
  return <section className="block" aria-labelledby="s-network"><div className="block-head"><h2 id="s-network">Acesso pela rede</h2><p>Define quem alcança o Heimdall na porta {window.location.port || '47821'}. A mudança vale depois de reiniciar o Heimdall.</p></div>
    {!network.configurable ? <p className="hint">O endereço foi fixado na instalação (HEIMDALL_BIND, por exemplo no Docker). Mude por lá.</p> : <>
      <div className="segmented" role="radiogroup" aria-label="Quem alcança o Heimdall">{scopes.map(([id, title]) => <button key={id} role="radio" aria-checked={network.saved === id} className={network.saved === id ? 'on' : ''} onClick={() => void choose(id)}>{title}</button>)}</div>
      <p className="hint">{scopes.find(([id]) => id === network.saved)?.[2]}</p>
      {network.saved === 'network' && <form className="form" onSubmit={event => void saveAllow(event)}>
        <label className="check"><input type="checkbox" checked={allow.enabled} onChange={event => setAllow({ ...allow, enabled: event.target.checked })} /> Liberar só IPs da lista</label>
        {allow.enabled && <label className="field"><span>IPs e faixas liberados</span><textarea rows={4} spellCheck={false} placeholder={'172.16.0.0/12\n192.168.0.10'} value={allow.text} onChange={event => setAllow({ ...allow, text: event.target.value })} /><small>Um por linha. 172.16.0.0/12 cobre o WSL em modo NAT. Este computador sempre tem acesso. Vale na hora, sem reiniciar.</small></label>}
        <div className="actions"><button className="button" disabled={allow.enabled === network.allowlist.enabled && allow.text === network.allowlist.entries.join('\n')}>Salvar IPs liberados</button></div>
      </form>}
      {pending && <div className="actions"><p className="hint">Salvo. Agora o Heimdall escuta em: {scopes.find(([id]) => id === network.active)?.[1].toLowerCase()}.</p>{network.restartable ? <button className="button primary" disabled={restarting} onClick={() => void restart()}>{restarting ? 'Reiniciando…' : 'Reiniciar o Heimdall'}</button> : <p className="hint">Reinicie o serviço para aplicar.</p>}</div>}
    </>}
  </section>
}

type Props = { token: string; admin: boolean; openGuide: () => void; notify: (message: string) => void; sessionEnded: (message: string) => void }

export function Settings({ token, admin, openGuide, notify, sessionEnded }: Props) {
  const [clients, setClients] = useState<IdentityRecord[]>([])
  const [fresh, setFresh] = useState<{ client: IdentityRecord; secret: string } | null>(null)
  const [creating, setCreating] = useState(false)
  const [dispatch, setDispatch] = useState<DispatchStatus | null>(null)
  const [permission, setPermission] = useState(typeof Notification === 'undefined' ? 'unsupported' : Notification.permission)
  const [passwords, setPasswords] = useState({ current: '', next: '', confirm: '', hint: '' })
  const [wipeAfter, setWipeAfter] = useState<number | null>(null)
  const [protection, setProtection] = useState({ enabled: false, limit: 10, password: '' })
  const [erase, setErase] = useState({ password: '', confirm: '' })
  useEffect(() => { signInState().then(state => { setWipeAfter(state.wipe_after); setPasswords(current => ({ ...current, hint: state.hint ?? '' })); setProtection(current => ({ ...current, enabled: state.wipe_after !== null, limit: state.wipe_after ?? 10 })) }).catch(() => {}) }, [])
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
    if (passwords.next === passwords.current) { notify('A nova senha precisa ser diferente da atual.'); return }
    try { await post(token, '/v1/console/password', { current_password: passwords.current, new_password: passwords.next, hint: passwords.hint }); sessionEnded('Senha alterada. Entre com a nova senha.') }
    catch { notify('Senha atual incorreta, senha nova com menos de 8 caracteres ou dica que contém a senha.') }
  }
  const saveProtection = async (event: FormEvent) => {
    event.preventDefault()
    const limit = protection.enabled ? protection.limit : null
    try { await post(token, '/v1/console/protection', { password: protection.password, wipe_after: limit }); setWipeAfter(limit); setProtection({ ...protection, password: '' }); notify(limit === null ? 'Proteção desligada.' : `Proteção ligada: ${limit} senhas erradas seguidas apagam tudo.`) }
    catch { notify('Senha incorreta ou limite fora de 5 a 100.') }
  }
  const eraseAll = async (event: FormEvent) => {
    event.preventDefault()
    if (erase.confirm !== 'APAGAR') { notify('Digite APAGAR para confirmar.'); return }
    try { await post(token, '/v1/console/wipe', { password: erase.password }); sessionEnded('Todos os dados foram apagados. Crie uma senha nova para começar de novo.') }
    catch { setErase({ ...erase, password: '' }); notify('Senha incorreta. Nada foi apagado.') }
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

    {admin && <WslCompat key={fresh?.secret} token={token} agentToken={fresh?.secret} notify={notify} />}
    {admin && <NetworkAccess token={token} notify={notify} />}

    <section className="block" aria-labelledby="s-password"><div className="block-head"><h2 id="s-password">Senha</h2><p>Protege o console e o cofre deste computador.</p></div>
      <form className="form" onSubmit={event => void changePassword(event)}>
        <div className="grid-2">
          <label className="field span-2"><span>Senha atual</span><input type="password" autoComplete="current-password" required value={passwords.current} onChange={event => setPasswords({ ...passwords, current: event.target.value })} /></label>
          <label className="field"><span>Nova senha</span><input type="password" autoComplete="new-password" minLength={8} required value={passwords.next} onChange={event => setPasswords({ ...passwords, next: event.target.value })} /></label>
          <label className="field"><span>Confirme a nova senha</span><input type="password" autoComplete="new-password" minLength={8} required value={passwords.confirm} onChange={event => setPasswords({ ...passwords, confirm: event.target.value })} /></label>
          <div className="span-2"><label className="field"><span>Dica da senha <span className="muted">(opcional)</span></span><input maxLength={100} autoComplete="off" value={passwords.hint} onChange={event => setPasswords({ ...passwords, hint: event.target.value })} /><small className="hint">Aparece na tela de login para qualquer pessoa. Não escreva a senha nem parte dela.</small></label></div>
        </div>
        <div className="actions"><button className="button">Alterar senha</button></div>
      </form>
      <p className="hint">Ao alterar, todas as sessões abertas são encerradas e você entra de novo com a senha nova.</p>
    </section>

    {admin && <section className="block" aria-labelledby="s-protection"><div className="block-head"><h2 id="s-protection">Proteção contra tentativas</h2><p>Depois de 5 senhas erradas seguidas, o login espera 1, 2, 4… até 60 minutos entre tentativas. Opcionalmente, o Heimdall apaga todos os dados ao chegar a um limite.</p></div>
      <form className="form" onSubmit={event => void saveProtection(event)}>
        <label className="check"><input type="checkbox" checked={protection.enabled} onChange={event => setProtection({ ...protection, enabled: event.target.checked })} /> Apagar todos os dados após senhas erradas seguidas</label>
        <div className="grid-2">
          {protection.enabled && <label className="field"><span>Senhas erradas seguidas</span><input type="number" min={5} max={100} required value={protection.limit} onChange={event => setProtection({ ...protection, limit: Number(event.target.value) })} /></label>}
          <label className="field"><span>Sua senha</span><input type="password" autoComplete="current-password" required value={protection.password} onChange={event => setProtection({ ...protection, password: event.target.value })} /></label>
        </div>
        <div className="actions"><button className="button" disabled={(wipeAfter === null && !protection.enabled) || (wipeAfter === protection.limit && protection.enabled)}>Salvar proteção</button></div>
      </form>
      <p className="hint">{wipeAfter === null ? 'Hoje: desligada.' : `Hoje: ${wipeAfter} senhas erradas seguidas apagam tudo.`} Quem tiver acesso à porta do console pode disparar o apagamento errando a senha de propósito.</p>
    </section>}

    {admin && <section className="block danger-zone" aria-labelledby="s-erase"><div className="block-head"><h2 id="s-erase">Apagar todos os dados</h2><p>Remove conexões, senhas e variáveis do cofre, operações, pedidos, resultados, histórico e tokens de acesso. Não dá para desfazer. O Heimdall volta à primeira abertura e pede uma senha nova.</p></div>
      <form className="form" onSubmit={event => void eraseAll(event)}>
        <div className="grid-2">
          <label className="field"><span>Sua senha</span><input type="password" autoComplete="current-password" required value={erase.password} onChange={event => setErase({ ...erase, password: event.target.value })} /></label>
          <label className="field"><span>Digite APAGAR</span><input autoComplete="off" required value={erase.confirm} onChange={event => setErase({ ...erase, confirm: event.target.value })} /></label>
        </div>
        <div className="actions"><button className="button danger" disabled={erase.confirm !== 'APAGAR'}>Apagar tudo</button></div>
      </form>
    </section>}

    {permission !== 'unsupported' && <section className="block" aria-labelledby="s-notify"><div className="block-head"><h2 id="s-notify">Avisos no navegador</h2><p>No app desktop os avisos chegam pela bandeja.</p></div>
      <button className="button" disabled={permission === 'granted'} onClick={async () => setPermission(await Notification.requestPermission())}>{permission === 'granted' ? 'Avisos ativos' : 'Ativar avisos'}</button>
    </section>}

    {admin && dispatch && <section className="block" aria-labelledby="s-gateway"><div className="block-head"><h2 id="s-gateway">Pausar execuções</h2><p>Tira os pedidos da fila e cancela os que estão rodando. Cancelados não voltam sozinhos.</p></div>
      <button className={`button ${dispatch.suspended ? 'primary' : 'danger'}`} onClick={() => void toggleDispatch()}>{dispatch.suspended ? 'Retomar execuções' : 'Pausar todas as execuções'}</button>
    </section>}
  </section>
}
