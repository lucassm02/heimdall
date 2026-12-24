import { useEffect, useState, type FormEvent } from 'react'
import { api, post, signInState, type DispatchStatus, type IdentityRecord, type IssuedToken } from './api'
import { short } from './format'
import { lang, languages, setLang, t } from './i18n'
import { confirmAction } from './confirm'
import { Copy, Snippet } from './ui'
import { UpdateSettings } from './Updates'

const gateway = () => window.location.port === '5173' ? 'http://127.0.0.1:47821' : window.location.origin
const placeholder = t('PASTE_TOKEN')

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
    } catch { setError(t('Could not create the token.')) }
    finally { setBusy(false) }
  }
  return <form className="form" onSubmit={submit}>
    <label className="field"><span>{t('Client name')}</span><input required maxLength={100} value={name} onChange={event => setName(event.target.value)} /><small>{t('Shown on requests, for example “Codex on the laptop”.')}</small></label>
    {error && <p role="alert" className="form-error">{error}</p>}
    <div className="actions"><button className="button primary" disabled={busy}>{busy ? t('Creating…') : t('Create token')}</button></div>
  </form>
}

type Client = 'claude' | 'codex' | 'other'
export function McpSetup({ agentToken }: { agentToken?: string }) {
  const [client, setClient] = useState<Client>('claude')
  const [where, setWhere] = useState<'local' | 'remote'>('local')
  const [remote, setRemote] = useState('https://heimdall.example.com')
  const url = `${(where === 'local' ? gateway() : remote).replace(/\/$/, '')}/mcp`
  const secret = agentToken ?? placeholder
  return <div className="mcp">
    <div className="mcp-options"><div className="segmented" role="radiogroup" aria-label={t('Client')}>{([['claude', 'Claude Code'], ['codex', 'Codex'], ['other', t('Other clients')]] as const).map(([id, title]) => <button key={id} role="radio" aria-checked={client === id} className={client === id ? 'on' : ''} onClick={() => setClient(id)}>{title}</button>)}</div>
    <div className="segmented" role="radiogroup" aria-label={t('Where the gateway is')}>{([['local', t('On this computer')], ['remote', t('At another address')]] as const).map(([id, title]) => <button key={id} role="radio" aria-checked={where === id} className={where === id ? 'on' : ''} onClick={() => setWhere(id)}>{title}</button>)}</div></div>
    {where === 'local'
      ? <p className="hint">{t('The gateway listens on {address}. Agent running in WSL? Turn on WSL compatibility, further down: it connects through WSL itself, with no network or firewall.', { address: gateway() })}</p>
      : <label className="field"><span>{t('Public gateway address')}</span><input value={remote} onChange={event => setRemote(event.target.value)} /><small>{t('The gateway only listens on 127.0.0.1. For another machine, put it behind an HTTPS proxy (Caddy, Tailscale Serve) and use that address.')}</small></label>}
    {client === 'claude' && <Snippet title="Terminal" text={`claude mcp add --transport http --scope user heimdall ${url} --header "Authorization: Bearer ${secret}"`} note={t('--scope user makes Heimdall available in every project. Check with claude mcp list.')} />}
    {client === 'codex' && <>
      <Snippet title="~/.codex/config.toml (Windows: %USERPROFILE%\.codex\config.toml)" text={`[mcp_servers.heimdall]\nurl = "${url}"\nbearer_token_env_var = "HEIMDALL_AGENT_TOKEN"`} />
      <Snippet title={t('Linux and WSL (~/.bashrc or ~/.zshrc)')} text={`export HEIMDALL_AGENT_TOKEN="${secret}"`} />
      <Snippet title="Windows (PowerShell)" text={`setx HEIMDALL_AGENT_TOKEN "${secret}"`} note={t('Open a new terminal before starting Codex so it reads the variable.')} />
    </>}
    {client === 'other' && <Snippet title={t('Clients that only accept stdio (Claude Desktop, Cursor and others)')} text={JSON.stringify({ mcpServers: { heimdall: { command: 'npx', args: ['-y', 'mcp-remote', url, '--header', 'Authorization:${HEIMDALL_AUTH}'], env: { HEIMDALL_AUTH: `Bearer ${secret}` } } } }, null, 2)} note={t('mcp-remote bridges stdio and the Heimdall HTTP endpoint. It needs Node.js.')} />}
    {!agentToken && <p className="hint">{t('Replace {placeholder} with an access token. Create a token above to have it filled in.', { placeholder })}</p>}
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
    catch { notify(t('Could not save WSL compatibility.')) }
  }
  const install = async (event: FormEvent) => {
    event.preventDefault()
    setInstalling(true); setOutput(null)
    try { const result = await post<{ ok: boolean; output: string }>(token, '/v1/control/wsl/install', { token: secret.trim() }); setOutput({ ok: result.ok, text: result.output.trim() }); notify(result.ok ? t('Heimdall registered in WSL.') : t('WSL answered with an error. See the output.')) }
    catch { setOutput({ ok: false, text: t('That did not work. Check that the token belongs to an active agent and that WSL is installed.') }) }
    finally { setInstalling(false) }
  }
  const exe = wslPath(wsl.executable || 'C:\\Program Files\\Heimdall\\heimdall-service.exe')
  const shown = secret.trim() || placeholder
  return <section className="block" aria-labelledby="s-wsl"><div className="block-head"><h2 id="s-wsl">{t('WSL compatibility')}</h2><p>{t('For agents (Claude Code, Codex) running inside WSL. They open the Windows Heimdall through WSL itself and talk over stdio: no network, firewall or mirrored mode needed.')}</p></div>
    <label className="check"><input type="checkbox" checked={wsl.enabled} onChange={event => void toggle(event.target.checked)} /> {t('Enable WSL compatibility')}</label>
    {wsl.enabled && <>
      <form className="form" onSubmit={event => void install(event)}>
        <label className="field"><span>{t('Agent token')}</span><input required type="password" autoComplete="off" spellCheck={false} placeholder={t('Paste an access token or create one above')} value={secret} onChange={event => setSecret(event.target.value)} /><small>{t('The token reaches WSL through an environment variable, never the command line.')}</small></label>
        {wsl.installable
          ? <div className="actions"><button className="button primary" disabled={installing || !secret.trim()}>{installing ? t('Setting up…') : t('Set up in WSL')}</button><p className="hint">{t('Uses wsl.exe to register Heimdall in Claude Code and Codex in the default distribution.')}</p></div>
          : <p className="hint">{t('Automatic setup runs in Heimdall for Windows. Here, run the commands below inside WSL.')}</p>}
      </form>
      {output && <pre className={`preview ${output.ok ? '' : 'form-error'}`}>{output.text || (output.ok ? t('Done.') : t('No output.'))}</pre>}
      <Snippet title={t('Claude Code in WSL (manual)')} text={`claude mcp add --scope user heimdall -e WSLENV=HEIMDALL_MCP_TOKEN -e HEIMDALL_MCP_TOKEN=${shown} -- "${exe}" mcp-stdio`} note={t('Check with claude mcp list. Heimdall must be open on Windows.')} />
      <Snippet title={t('Codex in WSL (manual)')} text={`codex mcp add heimdall --env WSLENV=HEIMDALL_MCP_TOKEN --env HEIMDALL_MCP_TOKEN=${shown} -- "${exe}" mcp-stdio`} />
    </>}
  </section>
}

/** Text to paste into CLAUDE.md or AGENTS.md, for clients that drop the MCP server's own instructions. */
const agentGuide = `## Heimdall
- Use the Heimdall MCP tools to reach databases, APIs and queues. Never ask for credentials.
- After heimdall_run_command, call heimdall_wait_request with the request ID and keep calling it while it answers waiting: true. Do not ask me whether I approved: Heimdall tells you.
- Send related commands together, then wait for all of them in one call, so I can review them at once.
- If a command is denied with a comment, follow the comment. Without one, stop and ask me how to proceed; do not resend it reworded.
- For many similar commands, ask once with heimdall_request_pattern.`

/** Opt-in: the agent may approve its own requests after the user agrees in the chat. */
function AgentApproval({ token, notify }: { token: string; notify: (message: string) => void }) {
  const [enabled, setEnabled] = useState<boolean | null>(null)
  useEffect(() => { api<{ enabled: boolean }>(token, '/v1/control/agent-approval').then(result => setEnabled(result.enabled)).catch(() => setEnabled(null)) }, [token])
  if (enabled === null) return null
  const toggle = async (next: boolean) => {
    if (next && !await confirmAction({ tone: 'caution', title: t('Allow agent approval?'), body: t("Agents may approve their own commands after asking you in the chat. Heimdall still records every command and the agent's declaration."), action: t('Allow') })) return
    try { setEnabled((await post<{ enabled: boolean }>(token, '/v1/control/agent-approval', { enabled: next })).enabled); notify(next ? t('Agent approval on. Reconnect the agent to pick it up.') : t('Agent approval off.')) }
    catch { notify(t('Could not save agent approval.')) }
  }
  return <section className="block" aria-labelledby="s-agent-approval"><div className="block-head"><h2 id="s-agent-approval">{t('Agent approval')}</h2><p>{t('Lets the agent approve its own commands, so you can work from the chat. Before approving, the agent must show you the command and its risk and ask you, with a yes/no box or in the chat. Your answer is recorded. Heimdall keeps the history for review.')}</p></div>
    <label className="check"><input type="checkbox" checked={enabled} onChange={event => void toggle(event.target.checked)} /> {t('Allow agents to approve with my consent in the chat')}</label>
    <p className="hint">{enabled ? t('On: agents see the heimdall_approve_request tool. Reconnect the agent (/mcp in Claude Code) after changing this.') : t('Off: only you approve, here in Heimdall. The agent cannot approve anything.')}</p>
  </section>
}

type Files = { enabled: boolean; hours: number; folder: string; files: number; bytes: number }

/** Large results as files the agent queries by itself, and when they go away. */
function ResultFiles({ token, notify }: { token: string; notify: (message: string) => void }) {
  const [state, setState] = useState<Files | null>(null)
  const [hours, setHours] = useState('')
  const show = (next: Files) => { setState(next); setHours(String(next.hours)) }
  useEffect(() => { api<Files>(token, '/v1/control/exports').then(show).catch(() => setState(null)) }, [token])
  if (!state) return null
  const save = async (enabled: boolean, limit: number, message: string) => {
    try { show(await post<Files>(token, '/v1/control/exports', { enabled, hours: limit })); notify(message) }
    catch { notify(t('Could not save the result files setting.')); setHours(String(state.hours)) }
  }
  const toggle = async (next: boolean) => {
    if (!next && state.files > 0 && !await confirmAction({ tone: 'caution', title: t('Turn off result files?'), body: t('Files still on disk ({count}) are deleted now.', { count: state.files }), action: t('Turn off') })) return
    void save(next, state.hours, next ? t('Result files on. Reconnect the agent to pick it up.') : t('Result files off.'))
  }
  const keep = () => {
    const limit = Number(hours)
    if (limit === state.hours) return
    if (!Number.isInteger(limit) || limit < 1 || limit > 720) { notify(t('Choose from 1 to 720 hours.')); setHours(String(state.hours)); return }
    void save(state.enabled, limit, t('Files are now kept for up to {hours} h.', { hours: limit }))
  }
  const clear = async () => {
    try { await api(token, '/v1/control/exports', { method: 'DELETE' }); notify(t('Result files deleted.')) }
    catch { notify(t('Some files are in use. Delete them again after closing them.')) }
    api<Files>(token, '/v1/control/exports').then(show).catch(() => {})
  }
  const size = state.bytes < 1024 * 1024 ? `${Math.ceil(state.bytes / 1024)} KB` : `${(state.bytes / 1024 / 1024).toFixed(1)} MB`
  return <section className="block" aria-labelledby="s-files"><div className="block-head"><h2 id="s-files">{t('Result files')}</h2><p>{t('Lets the agent save a large result to a file on this computer and query it there, instead of passing every row through the conversation. The rows are written unencrypted, readable only by your user.')}</p></div>
    <label className="check"><input type="checkbox" checked={state.enabled} onChange={event => void toggle(event.target.checked)} /> {t('Allow agents to save results as files')}</label>
    {state.enabled && <>
      <label className="field field-short"><span>{t('Delete after (hours)')}</span><input type="number" min={1} max={720} value={hours} onChange={event => setHours(event.target.value)} onBlur={keep} onKeyDown={event => { if (event.key === 'Enter') event.currentTarget.blur() }} /><small>{t('The agent is asked to say when it is done, and the file goes right then. If it never does, Heimdall deletes it after this time.')}</small></label>
      <p className="hint">{state.files ? t('Files on disk: {count}, {size}, in {folder}', { count: state.files, size, folder: state.folder }) : t('No files on disk. They go to {folder}', { folder: state.folder })}</p>
      {state.files > 0 && <div className="actions"><button className="button" onClick={() => void clear()}>{t('Delete files now')}</button></div>}
    </>}
  </section>
}

type Network = { saved: 'local' | 'network'; active: 'local' | 'network'; configurable: boolean; restartable: boolean; allowlist: { enabled: boolean; entries: string[] } }
const scopes = [['local', t('Only this computer'), t('Listens on 127.0.0.1. Nothing outside this computer reaches Heimdall.')], ['network', t('Any machine on the network'), t('Listens on every interface. For clients in WSL NAT mode or on other machines; every request still needs a token and your approval.')]] as const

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
    catch { notify(t('Could not save network access.')) }
  }
  const restart = async () => {
    setRestarting(true)
    try {
      await post(token, '/v1/control/restart')
      // The service exits and the desktop app starts it again; wait until it answers.
      for (let i = 0; i < 60; i++) {
        await new Promise(resolve => window.setTimeout(resolve, 500))
        if (await fetch('/health/ready', { cache: 'no-store' }).then(r => r.ok, () => false)) { await load(); notify(t('Heimdall restarted.')); return }
      }
      notify(t('Heimdall did not come back within 30 s. Open the app again from the tray.'))
    } catch { notify(t('Could not restart Heimdall.')) }
    finally { setRestarting(false) }
  }
  const saveAllow = async (event: FormEvent) => {
    event.preventDefault()
    const entries = allow.text.split(/[\s,]+/).filter(Boolean)
    if (allow.enabled && !entries.length) { notify(t('List at least one IP or range, or turn the restriction off.')); return }
    try { show(await post<Network>(token, '/v1/control/network/allowlist', { enabled: allow.enabled, entries })); notify(allow.enabled ? t('Allowed IPs saved. They apply to new connections right away.') : t('IP restriction turned off.')) }
    catch { notify(t('An address is invalid. Use an IP (192.168.0.10) or a range (172.16.0.0/12).')) }
  }
  const pending = network.saved !== network.active
  return <section className="block" aria-labelledby="s-network"><div className="block-head"><h2 id="s-network">{t('Network access')}</h2><p>{t('Sets who reaches Heimdall on port {port}. The change applies after Heimdall restarts.', { port: window.location.port || '47821' })}</p></div>
    {!network.configurable ? <p className="hint">{t('The address was fixed at install time (HEIMDALL_BIND, for example in Docker). Change it there.')}</p> : <>
      <div className="segmented" role="radiogroup" aria-label={t('Who reaches Heimdall')}>{scopes.map(([id, title]) => <button key={id} role="radio" aria-checked={network.saved === id} className={network.saved === id ? 'on' : ''} onClick={() => void choose(id)}>{title}</button>)}</div>
      <p className="hint">{scopes.find(([id]) => id === network.saved)?.[2]}</p>
      {network.saved === 'network' && <form className="form" onSubmit={event => void saveAllow(event)}>
        <label className="check"><input type="checkbox" checked={allow.enabled} onChange={event => setAllow({ ...allow, enabled: event.target.checked })} /> {t('Only allow IPs on the list')}</label>
        {allow.enabled && <label className="field"><span>{t('Allowed IPs and ranges')}</span><textarea rows={4} spellCheck={false} placeholder={'172.16.0.0/12\n192.168.0.10'} value={allow.text} onChange={event => setAllow({ ...allow, text: event.target.value })} /><small>{t('One per line. 172.16.0.0/12 covers WSL in NAT mode. This computer always has access. Applies at once, no restart.')}</small></label>}
        <div className="actions"><button className="button" disabled={allow.enabled === network.allowlist.enabled && allow.text === network.allowlist.entries.join('\n')}>{t('Save allowed IPs')}</button></div>
      </form>}
      {pending && <div className="actions"><p className="hint">{t('Saved. Heimdall now listens on: {scope}.', { scope: scopes.find(([id]) => id === network.active)?.[1].toLowerCase() ?? '' })}</p>{network.restartable ? <button className="button primary" disabled={restarting} onClick={() => void restart()}>{restarting ? t('Restarting…') : t('Restart Heimdall')}</button> : <p className="hint">{t('Restart the service to apply.')}</p>}</div>}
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
  const eraseWord = t('ERASE')
  useEffect(() => { signInState().then(state => { setWipeAfter(state.wipe_after); setPasswords(current => ({ ...current, hint: state.hint ?? '' })); setProtection(current => ({ ...current, enabled: state.wipe_after !== null, limit: state.wipe_after ?? 10 })) }).catch(() => {}) }, [])
  const load = () => { if (admin) api<IdentityRecord[]>(token, '/v1/identities').then(setClients).catch(() => setClients([])) }
  useEffect(load, [token, admin]) // eslint-disable-line react-hooks/exhaustive-deps
  useEffect(() => { if (admin) api<DispatchStatus>(token, '/v1/control/dispatch').then(setDispatch).catch(() => setDispatch(null)) }, [token, admin])

  const revoke = async (client: IdentityRecord) => {
    if (!await confirmAction({ title: t('Revoke the token for {name}?', { name: client.display_name }), body: t('The client loses access immediately.'), action: t('Revoke token') })) return
    try { await post(token, `/v1/identities/${client.id}/revoke`); load(); notify(t('Token revoked: {name}', { name: client.display_name })) }
    catch { notify(t('Could not revoke the token.')) }
  }
  const changePassword = async (event: FormEvent) => {
    event.preventDefault()
    if (passwords.next !== passwords.confirm) { notify(t('The new passwords do not match.')); return }
    if (passwords.next === passwords.current) { notify(t('The new password must be different from the current one.')); return }
    try { await post(token, '/v1/console/password', { current_password: passwords.current, new_password: passwords.next, hint: passwords.hint }); sessionEnded(t('Password changed. Sign in with the new password.')) }
    catch { notify(t('Wrong current password, a new password shorter than 8 characters, or a hint that contains the password.')) }
  }
  const saveProtection = async (event: FormEvent) => {
    event.preventDefault()
    const limit = protection.enabled ? protection.limit : null
    try { await post(token, '/v1/console/protection', { password: protection.password, wipe_after: limit }); setWipeAfter(limit); setProtection({ ...protection, password: '' }); notify(limit === null ? t('Protection turned off.') : t('Protection on: {limit} wrong passwords in a row erase everything.', { limit })) }
    catch { notify(t('Wrong password or a limit outside 5 to 100.')) }
  }
  const eraseAll = async (event: FormEvent) => {
    event.preventDefault()
    if (erase.confirm !== eraseWord) { notify(t('Type {word} to confirm.', { word: eraseWord })); return }
    try { await post(token, '/v1/console/wipe', { password: erase.password }); sessionEnded(t('All data was erased. Create a new password to start over.')) }
    catch { setErase({ ...erase, password: '' }); notify(t('Wrong password. Nothing was erased.')) }
  }
  const toggleDispatch = async () => {
    if (!dispatch) return
    try {
      const next = await post<DispatchStatus>(token, `/v1/control/dispatch/${dispatch.suspended ? 'resume' : 'suspend'}`)
      setDispatch(next)
      notify(next.suspended ? t('Runs paused. {count} requests left the queue.', { count: next.cancelled_before_dispatch }) : t('Runs resumed.'))
    } catch { notify(t('Could not change runs.')) }
  }

  return <section className="page settings" aria-labelledby="settings-title">
    <header className="page-head"><div><h1 id="settings-title">{t('Settings')}</h1></div><button className="button ghost" onClick={openGuide}>{t('Open setup guide')}</button></header>

    <UpdateSettings token={token} admin={admin} />
    <section className="block" aria-labelledby="s-language"><div className="block-head"><h2 id="s-language">{t('Language')}</h2><p>{t('The console language on this computer.')}</p></div>
      <div className="segmented" role="radiogroup" aria-label={t('Language')}>{languages.map(([id, title]) => <button key={id} role="radio" lang={id} aria-checked={lang === id} className={lang === id ? 'on' : ''} onClick={() => setLang(id)}>{title}</button>)}</div>
    </section>

    <section className="block" aria-labelledby="s-clients"><div className="block-head"><h2 id="s-clients">{t('Access tokens')}</h2><p>{t('Each MCP client (Claude Code, Codex…) uses its own token. Revoke one to cut its access immediately.')}</p></div>
      {clients.length > 0 && <ul className="rows">{clients.map(client => <li key={client.id} className="row"><span className="row-what"><strong>{client.display_name}</strong><span className="muted">{short(client.id)}</span></span>{admin && <button className="button ghost small" onClick={() => void revoke(client)}>{t('Revoke')}</button>}</li>)}</ul>}
      {fresh ? <div className="token-box">
        <p>{t('Token for {name}. It is shown only now and is already in the commands below.', { name: fresh.client.display_name })}</p>
        <div className="secret"><code>{fresh.secret}</code><Copy text={fresh.secret} /></div>
        <button className="button ghost small" onClick={() => setFresh(null)}>{t('Done')}</button>
      </div> : admin && (creating ? <TokenCreator token={token} created={(client, secret) => { load(); setFresh({ client, secret }); setCreating(false) }} /> : <button className="button" onClick={() => setCreating(true)}>{t('New token')}</button>)}
    </section>

    <section className="block" aria-labelledby="s-mcp"><div className="block-head"><h2 id="s-mcp">{t('Connect over MCP')}</h2><p>{t('The client lists connections, operations and variable names, and asks for runs that you approve here.')}</p></div>
      <McpSetup agentToken={fresh?.secret} />
      <Snippet title={t('Instructions for the agent (CLAUDE.md or AGENTS.md)')} text={agentGuide} note={t('Heimdall already sends these instructions over MCP. Paste them too if your agent keeps asking whether you approved.')} />
    </section>

    {admin && <AgentApproval token={token} notify={notify} />}
    {admin && <ResultFiles token={token} notify={notify} />}

    {admin && <WslCompat key={fresh?.secret} token={token} agentToken={fresh?.secret} notify={notify} />}
    {admin && <NetworkAccess token={token} notify={notify} />}

    <section className="block" aria-labelledby="s-password"><div className="block-head"><h2 id="s-password">{t('Password')}</h2><p>{t('Protects the console and the vault on this computer.')}</p></div>
      <form className="form" onSubmit={event => void changePassword(event)}>
        <div className="grid-2">
          <label className="field span-2"><span>{t('Current password')}</span><input type="password" autoComplete="current-password" required value={passwords.current} onChange={event => setPasswords({ ...passwords, current: event.target.value })} /></label>
          <label className="field"><span>{t('New password')}</span><input type="password" autoComplete="new-password" minLength={8} required value={passwords.next} onChange={event => setPasswords({ ...passwords, next: event.target.value })} /></label>
          <label className="field"><span>{t('Confirm the new password')}</span><input type="password" autoComplete="new-password" minLength={8} required value={passwords.confirm} onChange={event => setPasswords({ ...passwords, confirm: event.target.value })} /></label>
          <div className="span-2"><label className="field"><span>{t('Password hint')} <span className="muted">{t('(optional)')}</span></span><input maxLength={100} autoComplete="off" value={passwords.hint} onChange={event => setPasswords({ ...passwords, hint: event.target.value })} /><small className="hint">{t('Shown to anyone on the sign-in screen. Do not write the password or any part of it.')}</small></label></div>
        </div>
        <div className="actions"><button className="button">{t('Change password')}</button></div>
      </form>
      <p className="hint">{t('Changing it ends every open session, and you sign in again with the new password.')}</p>
    </section>

    {admin && <section className="block" aria-labelledby="s-protection"><div className="block-head"><h2 id="s-protection">{t('Protection against guessing')}</h2><p>{t('After 5 wrong passwords in a row, sign-in waits 1, 2, 4… up to 60 minutes between attempts. Optionally, Heimdall erases all data when a limit is reached.')}</p></div>
      <form className="form" onSubmit={event => void saveProtection(event)}>
        <label className="check"><input type="checkbox" checked={protection.enabled} onChange={event => setProtection({ ...protection, enabled: event.target.checked })} /> {t('Erase all data after wrong passwords in a row')}</label>
        <div className="grid-2">
          {protection.enabled && <label className="field"><span>{t('Wrong passwords in a row')}</span><input type="number" min={5} max={100} required value={protection.limit} onChange={event => setProtection({ ...protection, limit: Number(event.target.value) })} /></label>}
          <label className="field"><span>{t('Your password')}</span><input type="password" autoComplete="current-password" required value={protection.password} onChange={event => setProtection({ ...protection, password: event.target.value })} /></label>
        </div>
        <div className="actions"><button className="button" disabled={(wipeAfter === null && !protection.enabled) || (wipeAfter === protection.limit && protection.enabled)}>{t('Save protection')}</button></div>
      </form>
      <p className="hint">{wipeAfter === null ? t('Now: off.') : t('Now: {limit} wrong passwords in a row erase everything.', { limit: wipeAfter })} {t('Anyone who can reach the console port can trigger the erase by getting the password wrong on purpose.')}</p>
    </section>}

    {admin && <section className="block danger-zone" aria-labelledby="s-erase"><div className="block-head"><h2 id="s-erase">{t('Erase all data')}</h2><p>{t('Removes connections, vault passwords and variables, operations, requests, results, history and access tokens. This cannot be undone. Heimdall goes back to its first launch and asks for a new password.')}</p></div>
      <form className="form" onSubmit={event => void eraseAll(event)}>
        <div className="grid-2">
          <label className="field"><span>{t('Your password')}</span><input type="password" autoComplete="current-password" required value={erase.password} onChange={event => setErase({ ...erase, password: event.target.value })} /></label>
          <label className="field"><span>{t('Type {word}', { word: eraseWord })}</span><input autoComplete="off" required value={erase.confirm} onChange={event => setErase({ ...erase, confirm: event.target.value })} /></label>
        </div>
        <div className="actions"><button className="button danger" disabled={erase.confirm !== eraseWord}>{t('Erase everything')}</button></div>
      </form>
    </section>}

    {permission !== 'unsupported' && <section className="block" aria-labelledby="s-notify"><div className="block-head"><h2 id="s-notify">{t('Browser notifications')}</h2><p>{t('In the desktop app, notifications arrive through the tray.')}</p></div>
      <button className="button" disabled={permission === 'granted'} onClick={async () => setPermission(await Notification.requestPermission())}>{permission === 'granted' ? t('Notifications on') : t('Turn on notifications')}</button>
    </section>}

    {admin && dispatch && <section className="block" aria-labelledby="s-gateway"><div className="block-head"><h2 id="s-gateway">{t('Pause runs')}</h2><p>{t('Takes requests out of the queue and cancels the ones running. Cancelled requests do not come back on their own.')}</p></div>
      <button className={`button ${dispatch.suspended ? 'primary' : 'danger'}`} onClick={() => void toggleDispatch()}>{dispatch.suspended ? t('Resume runs') : t('Pause all runs')}</button>
    </section>}
  </section>
}
