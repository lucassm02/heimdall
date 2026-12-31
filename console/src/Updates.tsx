import { useCallback, useEffect, useState, type ReactNode } from 'react'
import { api, post } from './api'
import { confirmAction } from './confirm'
import { date } from './format'
import { lang, t } from './i18n'
import { Modal } from './ui'

/** What `/v1/updates` reports. Mirrors `Status` in crates/heimdall-service/src/updates.rs. */
export type UpdateStatus = {
  current: string
  phase: 'idle' | 'checking' | 'current' | 'available' | 'downloading' | 'ready' | 'installing' | 'error'
  latest: { version: string; notes: string; page: string; published_at: string } | null
  checked_at: number | null
  progress: number | null
  error: string | null
  installable: boolean
  updated_from: string | null
  installed_notes: string | null
}

const DISMISSED = 'heimdall_update_dismissed'

/** Polls the update status: every second while downloading, otherwise every minute. */
function useUpdates(token: string) {
  const [status, setStatus] = useState<UpdateStatus | null>(null)
  const load = useCallback(() => api<UpdateStatus>(token, '/v1/updates').then(setStatus).catch(() => {}), [token])
  const busy = status?.phase === 'downloading' || status?.phase === 'checking' || status?.phase === 'installing'
  useEffect(() => {
    void load()
    const timer = window.setInterval(() => void load(), busy ? 1000 : 60_000)
    return () => window.clearInterval(timer)
  }, [load, busy])
  return { status, setStatus, load }
}

/** Release notes are short Markdown: headings, bullets and tables; bold and links read as plain text. */
export function Notes({ text }: { text: string }) {
  const inline = (line: string) => line.replace(/\*\*(.+?)\*\*/g, '$1').replace(/\*([^*]+)\*/g, '$1').replace(/`([^`]+)`/g, '$1').replace(/\[([^\]]+)\]\([^)]+\)/g, '$1')
  const blocks: ReactNode[] = []
  let items: string[] = []
  let rows: string[][] = []
  const flush = () => {
    if (items.length) blocks.push(<ul key={blocks.length}>{items.map((item, i) => <li key={i}>{inline(item)}</li>)}</ul>)
    if (rows.length) blocks.push(<table key={blocks.length}><tbody>{rows.map((row, i) => <tr key={i}>{row.map((cell, j) => i ? <td key={j}>{inline(cell)}</td> : <th key={j}>{inline(cell)}</th>)}</tr>)}</tbody></table>)
    items = []; rows = []
  }
  for (const raw of text.split(/\r?\n/)) {
    const line = raw.trim()
    const bullet = /^[-*] (.*)/.exec(line)
    if (bullet) { if (rows.length) flush(); items.push(bullet[1]); continue }
    if (line.startsWith('|') && line.endsWith('|')) {
      if (items.length) flush()
      // The |---|---| line under the header only marks it.
      if (!/^[|\s:-]+$/.test(line)) rows.push(line.slice(1, -1).split('|').map(cell => cell.trim()))
      continue
    }
    flush()
    if (!line) continue
    const heading = /^#+ (.*)/.exec(line)
    blocks.push(heading ? <h3 key={blocks.length}>{inline(heading[1])}</h3> : <p key={blocks.length}>{inline(line)}</p>)
  }
  flush()
  return <div className="release-notes">{blocks}</div>
}

/** The update notice in the menu, its dialog, and the "what's new" dialog after an update. */
export function UpdateNotice({ token, admin }: { token: string; admin: boolean }) {
  const { status, setStatus } = useUpdates(token)
  const [open, setOpen] = useState(false)
  const [dismissed, setDismissed] = useState(() => localStorage.getItem(DISMISSED))
  if (!status) return null
  if (status.updated_from) {
    const close = () => { void post(token, '/v1/updates/seen').catch(() => {}); setStatus({ ...status, updated_from: null, installed_notes: null }) }
    return <Modal title={t('Heimdall updated to {version}', { version: status.current })} onClose={close} wide>
      <div className="modal-body"><p className="muted">{t('Replaced version {version}. What changed:', { version: status.updated_from })}</p>{status.installed_notes ? <Notes text={status.installed_notes} /> : <p>{t('The notes for this version are on GitHub.')}</p>}</div>
      <footer className="modal-foot"><span /><button className="button primary" onClick={close}>{t('Got it')}</button></footer>
    </Modal>
  }
  const latest = status.latest
  if (!latest || !['available', 'downloading', 'ready', 'installing', 'error'].includes(status.phase)) return null
  return <>
    <button className={`nav nav-update ${dismissed === latest.version ? 'quiet' : ''}`} data-tip={t('Heimdall {version} available', { version: latest.version })} onClick={() => setOpen(true)}>
      <span className="update-dot" aria-hidden="true" /><span className="nav-label">{t('Update to {version}', { version: latest.version })}</span>
    </button>
    {open && <UpdateDialog token={token} admin={admin} status={status} setStatus={setStatus} close={() => setOpen(false)} later={() => { localStorage.setItem(DISMISSED, latest.version); setDismissed(latest.version); setOpen(false) }} />}
  </>
}

function UpdateDialog({ token, admin, status, setStatus, close, later }: { token: string; admin: boolean; status: UpdateStatus; setStatus: (status: UpdateStatus) => void; close: () => void; later: () => void }) {
  const latest = status.latest!
  const [busy, setBusy] = useState(false)
  const act = async (path: string, body?: unknown) => {
    setBusy(true)
    try { setStatus(await post<UpdateStatus>(token, path, body)) } catch { /* the status shows the error */ }
    finally { setBusy(false) }
  }
  const install = async () => {
    if (!await confirmAction({ tone: 'caution', title: t('Install Heimdall {version}?', { version: latest.version }), body: t('Heimdall closes, installs the new version and opens again. Commands running now are stopped; pending requests stay saved.'), action: t('Install and restart') })) return
    await act('/v1/updates/install')
  }
  const download = () => act('/v1/updates/download', { language: lang === 'pt' ? 'pt-BR' : 'en-US' })
  return <Modal title={t('Heimdall {version}', { version: latest.version })} onClose={close} wide>
    <div className="modal-body">
      <p className="muted">{t('You have {current}.', { current: status.current })}{latest.published_at && ` ${t('Published {date}.', { date: date(Date.parse(latest.published_at) / 1000) })}`}</p>
      {latest.notes ? <Notes text={latest.notes} /> : <p>{t('The notes for this version are on GitHub.')}</p>}
      {status.phase === 'downloading' && <div className="update-progress"><progress max={100} value={status.progress ?? 0} /><span>{t('Downloading and checking… {percent}%', { percent: status.progress ?? 0 })}</span></div>}
      {status.phase === 'ready' && <p className="test-ok">{t('Downloaded. The file matches the SHA-256 GitHub published for it.')}</p>}
      {status.phase === 'installing' && <p className="test-ok">{t('Starting the installer…')}</p>}
      {status.phase === 'error' && status.error && <div role="alert" className="test-fail"><strong>{t('The update stopped')}</strong><pre>{status.error}</pre></div>}
      {!status.installable && <p className="hint">{t('This installation updates by hand: download the new version from its page.')}</p>}
      {status.installable && !admin && <p className="hint">{t('Only an administrator can install updates.')}</p>}
    </div>
    <footer className="modal-foot">
      <button className="button ghost" onClick={later}>{t('Later')}</button>
      <a className="button" href={latest.page} target="_blank" rel="noreferrer">{t('Version page')}</a>
      {status.installable && admin && (status.phase === 'ready'
        ? <button className="button primary" disabled={busy} onClick={() => void install()}>{t('Install and restart')}</button>
        : <button className="button primary" disabled={busy || status.phase !== 'available' && status.phase !== 'error'} onClick={() => void download()}>{status.phase === 'downloading' ? t('Downloading…') : t('Download update')}</button>)}
    </footer>
  </Modal>
}

/** Settings block: this version and a manual check. */
export function UpdateSettings({ token, admin }: { token: string; admin: boolean }) {
  const { status, setStatus } = useUpdates(token)
  const [busy, setBusy] = useState(false)
  if (!status) return null
  const check = async () => {
    setBusy(true)
    try { setStatus(await post<UpdateStatus>(token, '/v1/updates/check')) } catch { /* shown below */ }
    finally { setBusy(false) }
  }
  const outcome = status.phase === 'current' ? t('You have the latest version.')
    : status.latest ? t('Version {version} is available. Open it from the menu.', { version: status.latest.version })
    : status.phase === 'error' ? status.error : null
  return <section className="block" aria-labelledby="s-updates"><div className="block-head"><h2 id="s-updates">{t('Updates')}</h2><p>{t('Heimdall checks GitHub for new versions every 6 hours. Installing always asks you first.')}</p></div>
    <p>{t('Installed version: {version}', { version: status.current })}{status.checked_at && <span className="muted"> · {t('checked {date}', { date: date(status.checked_at) })}</span>}</p>
    {outcome && <p className="hint">{outcome}</p>}
    {admin && <button className="button" disabled={busy || status.phase === 'checking'} onClick={() => void check()}>{busy ? t('Checking…') : t('Check for updates')}</button>}
  </section>
}
