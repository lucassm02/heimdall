import { useCallback, useEffect, useRef, useState, type FormEvent } from 'react'
import { api, post, requestQuery, type Connection, type OperatorProfile, type RequestView } from './api'
import { Connections } from './Connections'
import { Onboarding } from './Onboarding'
import { RequestDrawer } from './RequestDrawer'
import { Requests } from './Requests'
import { Settings } from './Settings'
import './App.css'

type View = 'requests' | 'connections' | 'settings'
const storage = {
  get: (key: string) => { try { return localStorage.getItem(key) } catch { return null } },
  set: (key: string, value: string) => { try { localStorage.setItem(key, value) } catch { /* storage unavailable */ } },
}
// Signed-in console session (from the password). The desktop app separately injects
// `sentry_operator_token`, used only to create the first password.
const SESSION = 'sentry_session'
const POLL_MS = 2000

function App() {
  const [token, setToken] = useState(() => sessionStorage.getItem(SESSION) ?? '')
  const [passwordSet, setPasswordSet] = useState<boolean | null>(null)
  const [profile, setProfile] = useState<OperatorProfile | null>(null)
  const [view, setView] = useState<View>('requests')
  const [connections, setConnections] = useState<Connection[]>([])
  const [rows, setRows] = useState<RequestView[]>([])
  const [pending, setPending] = useState<RequestView[]>([])
  const [updatedAt, setUpdatedAt] = useState<number | null>(null)
  const [offline, setOffline] = useState(false)
  const [selected, setSelected] = useState<string | null>(null)
  const [guide, setGuide] = useState(false)
  const [creatingConnection, setCreatingConnection] = useState(false)
  const [toast, setToast] = useState('')
  const seen = useRef(new Set<string>())
  const admin = profile?.roles.includes('administer') ?? false
  const canDecide = admin || (profile?.roles.includes('approve') ?? false)

  const notify = useCallback((message: string) => setToast(message), [])
  useEffect(() => { if (!toast) return; const timer = window.setTimeout(() => setToast(''), 4500); return () => window.clearTimeout(timer) }, [toast])
  useEffect(() => { fetch('/v1/console/auth', { cache: 'no-store' }).then(response => response.json()).then((state: { password_set: boolean }) => setPasswordSet(state.password_set)).catch(() => setPasswordSet(true)) }, [])

  const signIn = (value: string) => { sessionStorage.setItem(SESSION, value); setToken(value) }
  const signOut = useCallback(() => {
    if (token) void post(token, '/v1/console/logout').catch(() => {})
    sessionStorage.removeItem(SESSION); setToken(''); setProfile(null); setSelected(null); setRows([]); setPending([])
  }, [token])

  // Live queue: poll every 2 s while the window is visible, at once when it regains focus.
  const refresh = useCallback(async () => {
    if (!token) return
    try {
      const [waiting, recent] = await Promise.all([api<RequestView[]>(token, requestQuery({ state: 'awaiting_approval' })), api<RequestView[]>(token, requestQuery({}))])
      waiting.forEach(row => {
        if (seen.current.has(row.id)) return
        seen.current.add(row.id)
        if (updatedAt !== null && document.hidden && typeof Notification !== 'undefined' && Notification.permission === 'granted') new Notification(`Aprovação pendente · ${row.agent_name}`, { body: `${row.operation_name} em ${row.connection_name}`, tag: row.id })
      })
      setPending(waiting); setRows(recent); setUpdatedAt(Date.now()); setOffline(false)
    } catch { setOffline(true) }
  }, [token, updatedAt])
  const refreshRef = useRef(refresh)
  useEffect(() => { refreshRef.current = refresh }, [refresh])
  const poke = useCallback(() => void refreshRef.current(), [])

  useEffect(() => {
    if (!profile) return
    poke()
    const timer = window.setInterval(() => { if (!document.hidden) poke() }, POLL_MS)
    const wake = () => { if (!document.hidden) poke() }
    document.addEventListener('visibilitychange', wake)
    window.addEventListener('focus', wake)
    return () => { window.clearInterval(timer); document.removeEventListener('visibilitychange', wake); window.removeEventListener('focus', wake) }
  }, [profile, poke])

  useEffect(() => {
    if (!token) return
    let live = true
    Promise.all([api<OperatorProfile>(token, '/v1/console/me'), api<Connection[]>(token, '/v1/console/connections')])
      .then(([person, links]) => {
        if (!live) return
        setProfile(person); setConnections(links)
        if (!storage.get('sentry_onboarded') && person.roles.includes('administer')) setGuide(true)
      })
      .catch(() => { if (live) { sessionStorage.removeItem(SESSION); setToken('') } })
    return () => { live = false }
  }, [token])

  // The desktop tray opens `#request=<id>` to show that request.
  useEffect(() => {
    if (!profile) return
    const fromHash = () => { const id = new URLSearchParams(window.location.hash.slice(1)).get('request'); if (id) { setView('requests'); setSelected(id) } }
    fromHash()
    window.addEventListener('hashchange', fromHash)
    return () => window.removeEventListener('hashchange', fromHash)
  }, [profile])

  const closeRequest = useCallback(() => { setSelected(null); if (window.location.hash) history.replaceState(null, '', window.location.pathname) }, [])
  const finishGuide = () => { storage.set('sentry_onboarded', '1'); setGuide(false) }

  if (passwordSet === null || (token && !profile)) return <div className="login" aria-busy="true" />
  if (!token) return passwordSet ? <Login signIn={signIn} /> : <CreatePassword signIn={value => { setPasswordSet(true); signIn(value) }} />

  const nav: { id: View; title: string; count?: number }[] = [
    { id: 'requests', title: 'Pedidos', count: pending.length },
    { id: 'connections', title: 'Conexões' },
    { id: 'settings', title: 'Configurações' },
  ]
  return <div className="shell">
    <aside className="rail">
      <div className="brand"><img src="/console/favicon.svg" alt="" width="22" height="22" /><span>Sentry</span></div>
      <nav aria-label="Navegação principal">{nav.map(item => <button key={item.id} className={`nav ${view === item.id ? 'active' : ''}`} aria-current={view === item.id ? 'page' : undefined} onClick={() => setView(item.id)}>
        <span>{item.title}</span>{item.count ? <span className="nav-count" aria-label={`${item.count} aguardando`}>{item.count}</span> : null}
      </button>)}</nav>
      <button className="nav nav-quiet" onClick={signOut}>Sair</button>
    </aside>
    <main className="main">
      {view === 'requests' && <Requests token={token} rows={rows} pending={pending} connections={connections} updatedAt={updatedAt} offline={offline} canDecide={canDecide} open={setSelected} refresh={poke} notify={notify} setup={() => setGuide(true)} />}
      {view === 'connections' && <Connections token={token} admin={admin} connections={connections} setConnections={setConnections} notify={notify} creating={creatingConnection} setCreating={setCreatingConnection} />}
      {view === 'settings' && <Settings token={token} admin={admin} openGuide={() => setGuide(true)} notify={notify} />}
    </main>
    {selected && <RequestDrawer key={selected} token={token} id={selected} connections={connections} canDecide={canDecide} close={closeRequest} changed={poke} notify={notify} />}
    {guide && <Onboarding token={token} connections={connections} added={record => setConnections(current => [...current, record])} finish={finishGuide} />}
    <div className="toast-region" role="status" aria-live="polite">{toast && <div className="toast">{toast}<button onClick={() => setToast('')} aria-label="Fechar aviso">×</button></div>}</div>
  </div>
}

async function signInWith(password: string) {
  const response = await fetch('/v1/console/login', { method: 'POST', cache: 'no-store', headers: { 'Content-Type': 'application/json' }, body: JSON.stringify({ password }) })
  if (!response.ok) throw new Error(String(response.status))
  return (await response.json() as { token: string }).token
}

function Login({ signIn }: { signIn: (token: string) => void }) {
  const [password, setPassword] = useState('')
  const [error, setError] = useState('')
  const [busy, setBusy] = useState(false)
  const submit = async (event: FormEvent) => {
    event.preventDefault(); setBusy(true); setError('')
    try { signIn(await signInWith(password)) }
    catch { setError('Senha incorreta.'); setPassword('') }
    finally { setBusy(false) }
  }
  return <div className="login">
    <form className="login-card" onSubmit={submit}>
      <div className="brand"><img src="/console/favicon.svg" alt="" width="28" height="28" /><span>Sentry</span></div>
      <label className="field"><span>Senha</span><input type="password" autoComplete="current-password" value={password} onChange={event => setPassword(event.target.value)} required autoFocus /></label>
      <button className="button primary" type="submit" disabled={busy}>{busy ? 'Entrando…' : 'Entrar'}</button>
      {error && <p role="alert" className="form-error">{error}</p>}
      <details className="help"><summary>Esqueci a senha</summary><p>Feche o app Sentry e rode <code>sentry-service reset-password</code> com a mesma pasta de dados. Ao abrir o app de novo, ele pede uma senha nova. Suas conexões e variáveis continuam salvas.</p></details>
    </form>
  </div>
}

function CreatePassword({ signIn }: { signIn: (token: string) => void }) {
  const bootstrap = sessionStorage.getItem('sentry_operator_token') ?? ''
  const [password, setPassword] = useState('')
  const [confirm, setConfirm] = useState('')
  const [error, setError] = useState('')
  const [busy, setBusy] = useState(false)
  const submit = async (event: FormEvent) => {
    event.preventDefault()
    if (password !== confirm) { setError('As senhas não conferem.'); return }
    setBusy(true); setError('')
    try { await post(bootstrap, '/v1/console/password', { new_password: password }); signIn(await signInWith(password)) }
    catch { setError('Não foi possível salvar a senha. Use pelo menos 8 caracteres.') }
    finally { setBusy(false) }
  }
  return <div className="login">
    <form className="login-card" onSubmit={submit}>
      <div className="brand"><img src="/console/favicon.svg" alt="" width="28" height="28" /><span>Sentry</span></div>
      {bootstrap ? <>
        <p className="muted">Crie a senha que protege o console e o cofre deste computador.</p>
        <label className="field"><span>Senha</span><input type="password" autoComplete="new-password" minLength={8} value={password} onChange={event => setPassword(event.target.value)} required autoFocus /></label>
        <label className="field"><span>Confirme a senha</span><input type="password" autoComplete="new-password" minLength={8} value={confirm} onChange={event => setConfirm(event.target.value)} required /></label>
        <button className="button primary" type="submit" disabled={busy}>{busy ? 'Salvando…' : 'Criar senha'}</button>
        {error && <p role="alert" className="form-error">{error}</p>}
      </> : <p className="muted">Abra o console pelo app Sentry deste computador para criar a senha.</p>}
    </form>
  </div>
}

export default App
