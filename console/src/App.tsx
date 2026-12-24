import { useCallback, useEffect, useRef, useState, type FormEvent } from 'react'
import { api, post, requestQuery, signInState, type Connection, type OperatorProfile, type PatternView, type RequestView } from './api'
import { Connections } from './Connections'
import { Onboarding } from './Onboarding'
import { RequestDrawer } from './RequestDrawer'
import { Requests } from './Requests'
import { Settings } from './Settings'
import { UpdateNotice } from './Updates'
import { t } from './i18n'
import { ConfirmHost, Icon } from './ui'
import './App.css'

type View = 'requests' | 'connections' | 'settings'
const storage = {
  get: (key: string) => { try { return localStorage.getItem(key) } catch { return null } },
  set: (key: string, value: string) => { try { localStorage.setItem(key, value) } catch { /* storage unavailable */ } },
}
// Signed-in console session (from the password). The desktop app separately injects
// `heimdall_operator_token`, used only to create the first password.
const SESSION = 'heimdall_session'
const POLL_MS = 2000
const RAIL = 'heimdall_rail'
const SHORTCUT = /Mac|iPhone|iPad/.test(navigator.userAgent) ? '⌘B' : 'Ctrl B'

function App() {
  const [token, setToken] = useState(() => sessionStorage.getItem(SESSION) ?? '')
  const [passwordSet, setPasswordSet] = useState<boolean | null>(null)
  const [profile, setProfile] = useState<OperatorProfile | null>(null)
  const [view, setView] = useState<View>('requests')
  const [connections, setConnections] = useState<Connection[]>([])
  const [rows, setRows] = useState<RequestView[]>([])
  const [pending, setPending] = useState<RequestView[]>([])
  const [patterns, setPatterns] = useState<PatternView[]>([])
  const [updatedAt, setUpdatedAt] = useState<number | null>(null)
  const [offline, setOffline] = useState(false)
  const [selected, setSelected] = useState<string | null>(null)
  const [guide, setGuide] = useState(false)
  const [creatingConnection, setCreatingConnection] = useState(false)
  const [toast, setToast] = useState('')
  const [collapsed, setCollapsed] = useState(() => storage.get(RAIL) === 'collapsed')
  const toggleRail = useCallback(() => setCollapsed(current => { storage.set(RAIL, current ? 'expanded' : 'collapsed'); return !current }), [])
  useEffect(() => {
    const onKey = (event: KeyboardEvent) => { if ((event.ctrlKey || event.metaKey) && !event.altKey && event.key.toLowerCase() === 'b') { event.preventDefault(); toggleRail() } }
    window.addEventListener('keydown', onKey)
    return () => window.removeEventListener('keydown', onKey)
  }, [toggleRail])
  const seen = useRef(new Set<string>())
  const admin = profile?.roles.includes('administer') ?? false
  const canDecide = admin || (profile?.roles.includes('approve') ?? false)

  const notify = useCallback((message: string) => setToast(message), [])
  useEffect(() => { if (!toast) return; const timer = window.setTimeout(() => setToast(''), 4500); return () => window.clearTimeout(timer) }, [toast])
  const checkPassword = useCallback(() => { signInState().then(state => setPasswordSet(state.password_set)).catch(() => setPasswordSet(true)) }, [])
  useEffect(checkPassword, [checkPassword])

  const signIn = (value: string) => { sessionStorage.setItem(SESSION, value); setToken(value) }
  const signOut = useCallback(() => {
    if (token) void post(token, '/v1/console/logout').catch(() => {})
    sessionStorage.removeItem(SESSION); setToken(''); setProfile(null); setSelected(null); setRows([]); setPending([]); setPatterns([])
  }, [token])
  // The server already ended the session (password changed or data erased).
  const sessionEnded = useCallback((message: string) => {
    sessionStorage.removeItem(SESSION); setToken(''); setProfile(null); setSelected(null); setRows([]); setPending([]); setPatterns([]); setConnections([])
    checkPassword(); notify(message)
  }, [checkPassword, notify])

  // Live queue: poll every 2 s while the window is visible, at once when it regains focus.
  const refresh = useCallback(async () => {
    if (!token) return
    try {
      const [waiting, recent, families] = await Promise.all([api<RequestView[]>(token, requestQuery({ state: 'awaiting_approval' })), api<RequestView[]>(token, requestQuery({})), api<PatternView[]>(token, '/v1/console/patterns')])
      waiting.forEach(row => {
        if (seen.current.has(row.id)) return
        seen.current.add(row.id)
        if (updatedAt !== null && document.hidden && typeof Notification !== 'undefined' && Notification.permission === 'granted') new Notification(t('Approval pending · {agent}', { agent: row.agent_name }), { body: t('{operation} on {connection}', { operation: row.operation_name, connection: row.connection_name }), tag: row.id })
      })
      setPending(waiting); setRows(recent); setPatterns(families); setUpdatedAt(Date.now()); setOffline(false)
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
        if (!storage.get('heimdall_onboarded') && person.roles.includes('administer')) setGuide(true)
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
  const finishGuide = () => { storage.set('heimdall_onboarded', '1'); setGuide(false) }

  if (passwordSet === null || (token && !profile)) return <div className="login" aria-busy="true" />
  if (!token) return passwordSet ? <Login signIn={signIn} wiped={() => setPasswordSet(false)} /> : <CreatePassword signIn={value => { setPasswordSet(true); signIn(value) }} />

  const asking = patterns.filter(item => item.state === 'pending')
  const nav: { id: View; title: string; icon: 'inbox' | 'plug' | 'settings'; count?: number }[] = [
    { id: 'requests', title: t('Requests'), icon: 'inbox', count: pending.length + asking.length },
    { id: 'connections', title: t('Connections'), icon: 'plug' },
    { id: 'settings', title: t('Settings'), icon: 'settings' },
  ]
  return <div className={`shell ${collapsed ? 'collapsed' : ''}`}>
    <aside className="rail">
      <div className="brand"><img src="/console/logo.png" alt="" width="22" height="22" /><span className="nav-label">Heimdall</span></div>
      <nav aria-label={t('Main navigation')}>{nav.map(item => <button key={item.id} className={`nav ${view === item.id ? 'active' : ''}`} data-tip={item.count ? `${item.title} · ${t('{count} waiting', { count: item.count })}` : item.title} aria-current={view === item.id ? 'page' : undefined} onClick={() => setView(item.id)}>
        <Icon name={item.icon} /><span className="nav-label">{item.title}</span>{item.count ? <span className="nav-count" aria-label={t('{count} waiting', { count: item.count })}>{item.count}</span> : null}
      </button>)}</nav>
      <UpdateNotice token={token} admin={admin} />
      <button className="nav nav-toggle" data-tip={`${t('Expand menu')} (${SHORTCUT})`} aria-expanded={!collapsed} onClick={toggleRail}><Icon name={collapsed ? 'expand' : 'collapse'} /><span className="nav-label">{collapsed ? t('Expand menu') : t('Collapse menu')}</span><kbd className="nav-kbd">{SHORTCUT}</kbd></button>
      <button className="nav" data-tip={t('Sign out')} onClick={signOut}><Icon name="logout" /><span className="nav-label">{t('Sign out')}</span></button>
    </aside>
    <main className="main">
      {view === 'requests' && <Requests token={token} rows={rows} pending={pending} patterns={asking} connections={connections} updatedAt={updatedAt} offline={offline} canDecide={canDecide} open={setSelected} refresh={poke} notify={notify} setup={() => setGuide(true)} />}
      {view === 'connections' && <Connections token={token} admin={admin} canDecide={canDecide} patterns={patterns.filter(item => item.state === 'active')} refresh={poke} connections={connections} setConnections={setConnections} notify={notify} creating={creatingConnection} setCreating={setCreatingConnection} />}
      {view === 'settings' && <Settings token={token} admin={admin} openGuide={() => setGuide(true)} notify={notify} sessionEnded={sessionEnded} />}
    </main>
    {selected && <RequestDrawer key={selected} token={token} id={selected} connections={connections} canDecide={canDecide} close={closeRequest} changed={poke} notify={notify} />}
    {guide && <Onboarding token={token} notify={notify} connections={connections} added={record => setConnections(current => [...current, record])} finish={finishGuide} />}
    <ConfirmHost />
    <div className="toast-region" role="status" aria-live="polite">{toast && <div className="toast">{toast}<button onClick={() => setToast('')} aria-label={t('Close notice')}>×</button></div>}</div>
  </div>
}

async function signInWith(password: string) {
  const response = await fetch('/v1/console/login', { method: 'POST', cache: 'no-store', headers: { 'Content-Type': 'application/json' }, body: JSON.stringify({ password }) })
  if (!response.ok) throw new Error(String(response.status))
  return (await response.json() as { token: string }).token
}

const minutes = (seconds: number) => Math.max(1, Math.ceil(seconds / 60))

function Login({ signIn, wiped }: { signIn: (token: string) => void; wiped: () => void }) {
  const [password, setPassword] = useState('')
  const [error, setError] = useState('')
  const [busy, setBusy] = useState(false)
  const [hint, setHint] = useState<string | null>(null)
  const [showHint, setShowHint] = useState(false)
  // Explain the lockout and warn before the erase threshold, from the server's count.
  const explain = useCallback(async (wrong: boolean) => {
    const state = await signInState().catch(() => null)
    if (!state) { if (wrong) setError(t('Wrong password.')); return }
    if (!state.password_set) { wiped(); return }
    setHint(state.hint)
    const left = state.wipe_after === null ? null : state.wipe_after - state.failed_attempts
    const parts = [
      state.retry_after ? t('Too many attempts. Try again in {minutes} min.', { minutes: minutes(state.retry_after) }) : wrong ? t('Wrong password.') : '',
      left !== null && state.failed_attempts > 0 && left <= 3 ? (left === 1 ? t('One more wrong attempt erases all Heimdall data.') : t('{count} more wrong attempts erase all Heimdall data.', { count: left })) : '',
    ]
    setError(parts.filter(Boolean).join(' '))
  }, [wiped])
  useEffect(() => { void explain(false) }, [explain])
  const submit = async (event: FormEvent) => {
    event.preventDefault(); setBusy(true); setError('')
    try { signIn(await signInWith(password)) }
    catch { setPassword(''); await explain(true) }
    finally { setBusy(false) }
  }
  return <div className="login">
    <form className="login-card" onSubmit={submit}>
      <img className="login-logo" src="/console/logo-horizontal.png" alt="Heimdall — AI Execution Gateway" width="720" height="259" />
      <label className="field"><span>{t('Password')}</span><input type="password" autoComplete="current-password" value={password} onChange={event => setPassword(event.target.value)} required autoFocus /></label>
      <button className="button primary" type="submit" disabled={busy}>{busy ? t('Signing in…') : t('Sign in')}</button>
      {error && <p role="alert" className="form-error">{error}</p>}
      {hint && (showHint ? <p className="hint">{t('Hint: {hint}', { hint })}</p> : <button type="button" className="link hint" onClick={() => setShowHint(true)}>{t('Show hint')}</button>)}
      <details className="help"><summary>{t('Forgot the password')}</summary><p>{t('Close the Heimdall app and run heimdall-service reset-password with the same data folder. When you open the app again, it asks for a new password. Your connections and variables stay saved.')}</p></details>
    </form>
  </div>
}

function CreatePassword({ signIn }: { signIn: (token: string) => void }) {
  const bootstrap = sessionStorage.getItem('heimdall_operator_token') ?? ''
  const [password, setPassword] = useState('')
  const [confirm, setConfirm] = useState('')
  const [hint, setHint] = useState('')
  const [error, setError] = useState('')
  const [busy, setBusy] = useState(false)
  const submit = async (event: FormEvent) => {
    event.preventDefault()
    if (password !== confirm) { setError(t('The passwords do not match.')); return }
    setBusy(true); setError('')
    try { await post(bootstrap, '/v1/console/password', { new_password: password, hint }); signIn(await signInWith(password)) }
    catch { setError(t('Could not save the password. Use at least 8 characters and a hint that does not contain the password.')) }
    finally { setBusy(false) }
  }
  return <div className="login">
    <form className="login-card" onSubmit={submit}>
      <img className="login-logo" src="/console/logo-horizontal.png" alt="Heimdall — AI Execution Gateway" width="720" height="259" />
      {bootstrap ? <>
        <p className="muted">{t('Create the password that protects the console and the vault on this computer.')}</p>
        <label className="field"><span>{t('Password')}</span><input type="password" autoComplete="new-password" minLength={8} value={password} onChange={event => setPassword(event.target.value)} required autoFocus /></label>
        <label className="field"><span>{t('Confirm the password')}</span><input type="password" autoComplete="new-password" minLength={8} value={confirm} onChange={event => setConfirm(event.target.value)} required /></label>
        <label className="field"><span>{t('Password hint')} <span className="muted">{t('(optional)')}</span></span><input maxLength={100} autoComplete="off" value={hint} onChange={event => setHint(event.target.value)} /><small className="hint">{t('Shown to anyone on the sign-in screen. Do not write the password or any part of it.')}</small></label>
        <button className="button primary" type="submit" disabled={busy}>{busy ? t('Saving…') : t('Create password')}</button>
        {error && <p role="alert" className="form-error">{error}</p>}
      </> : <p className="muted">{t('Open the console from the Heimdall app on this computer to create the password.')}</p>}
    </form>
  </div>
}

export default App
