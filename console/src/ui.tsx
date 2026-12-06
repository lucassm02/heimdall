import { useEffect, useRef, useState, type ReactNode } from 'react'
import { label, sqlTokens, type Command } from './format'
import { t } from './i18n'

export function Badge({ state }: { state: string }) {
  return <span className={`state state-${state}`}>{label(state)}</span>
}

/** Low, moderate or high, from the agent's own assessment or Heimdall's template review. */
export function RiskLevel({ level }: { level: string }) {
  const tone = level === 'low' ? 'low' : level === 'high' ? 'high' : 'moderate'
  const name = level === 'low' ? t('Low risk') : level === 'high' ? t('High risk') : level === 'moderate' || level === 'medium' ? t('Moderate risk') : label(level)
  return <span className={`risk risk-${tone}`}>{name}</span>
}

export function CommandView({ value, loading }: { value: Command | null; loading?: boolean }) {
  if (loading) return <pre className="command command-loading" aria-busy="true">{t('Loading query…')}</pre>
  if (!value) return <pre className="command command-empty">{t('Query unavailable for this request.')}</pre>
  return <figure className="command-wrap" title={value.exact ? undefined : t('Equivalent form, built from the approved template')}>
    <pre className="command" tabIndex={0} aria-label={t('Command that will run')}><code>{value.text.split('\n').map((line, i) => <span className="line" key={i}>{value.language === 'sql' || line.trimStart().startsWith('//') ? sqlTokens(line).map((token, j) => <span key={j} className={`t-${token.kind}`}>{token.text}</span>) : line}{'\n'}</span>)}</code></pre>
  </figure>
}

export function Copy({ text, labelText = t('Copy') }: { text: string; labelText?: string }) {
  const [done, setDone] = useState(false)
  return <button type="button" className="button ghost small" onClick={() => { void navigator.clipboard.writeText(text).then(() => { setDone(true); window.setTimeout(() => setDone(false), 1600) }) }}>{done ? t('Copied') : labelText}</button>
}

export function Snippet({ title, text, note }: { title: string; text: string; note?: ReactNode }) {
  return <div className="snippet"><div className="snippet-head"><span>{title}</span><Copy text={text} /></div><pre>{text}</pre>{note && <p className="hint">{note}</p>}</div>
}

export function Modal({ title, onClose, children, wide }: { title: string; onClose: () => void; children: ReactNode; wide?: boolean }) {
  const box = useRef<HTMLDivElement>(null)
  const close = useRef(onClose)
  useEffect(() => { close.current = onClose })
  // Runs once on open: callers pass a new onClose every render, and re-running would pull focus back to the first field.
  useEffect(() => {
    // Only the top-most dialog reacts, so Escape never closes the onboarding behind a modal.
    const key = (event: KeyboardEvent) => { if (event.key === 'Escape' && box.current === [...document.querySelectorAll('[role=dialog]')].pop()) close.current() }
    window.addEventListener('keydown', key)
    box.current?.querySelector<HTMLElement>('input, select, textarea, button:not(.close)')?.focus()
    return () => window.removeEventListener('keydown', key)
  }, [])
  return <div className="scrim" onMouseDown={onClose}>
    <div ref={box} className={`modal ${wide ? 'modal-wide' : ''}`} role="dialog" aria-modal="true" aria-label={title} onMouseDown={event => event.stopPropagation()}>
      <header className="modal-head"><h2>{title}</h2><button className="close" onClick={onClose} aria-label={t('Close')}>×</button></header>
      {children}
    </div>
  </div>
}

export function Field({ title, value, change, type = 'text', required = true, hint, placeholder }: { title: string; value: string; change: (value: string) => void; type?: string; required?: boolean; hint?: string; placeholder?: string }) {
  return <label className="field"><span>{title}{!required && <em> {t('optional')}</em>}</span><input required={required} type={type} value={value} placeholder={placeholder} onChange={event => change(event.target.value)} />{hint && <small>{hint}</small>}</label>
}

export function Empty({ title, children }: { title: string; children?: ReactNode }) {
  return <div className="empty"><h3>{title}</h3>{children}</div>
}

/** Parameter values as the agent sent them. Variable references show the name only. */
export function Parameters({ values }: { values: Record<string, unknown> | null | undefined }) {
  const entries = Object.entries(values ?? {})
  if (!entries.length) return null
  return <dl className="params">{entries.map(([name, value]) => {
    const variable = value && typeof value === 'object' && !Array.isArray(value) && typeof (value as Record<string, unknown>).$var === 'string' ? (value as Record<string, string>).$var : null
    return <div key={name}><dt>{name}</dt><dd>{variable ? <><code>${variable}</code> <span className="hint">{t('variable, value hidden')}</span></> : <code>{JSON.stringify(value)}</code>}</dd></div>
  })}</dl>
}

// Tabler icons (MIT), outline, drawn with currentColor.
const iconPaths = {
  inbox: ['M4 6a2 2 0 0 1 2 -2h12a2 2 0 0 1 2 2v12a2 2 0 0 1 -2 2h-12a2 2 0 0 1 -2 -2z', 'M4 13h3l3 3h4l3 -3h3'],
  plug: ['M7 12l5 5l-1.5 1.5a3.536 3.536 0 1 1 -5 -5l1.5 -1.5z', 'M17 12l-5 -5l1.5 -1.5a3.536 3.536 0 1 1 5 5l-1.5 1.5z', 'M3 21l2.5 -2.5', 'M18.5 5.5l2.5 -2.5', 'M10 11l-2 2', 'M13 14l-2 2'],
  settings: ['M10.325 4.317c.426 -1.756 2.924 -1.756 3.35 0a1.724 1.724 0 0 0 2.573 1.066c1.543 -.94 3.31 .826 2.37 2.37a1.724 1.724 0 0 0 1.065 2.572c1.756 .426 1.756 2.924 0 3.35a1.724 1.724 0 0 0 -1.066 2.573c.94 1.543 -.826 3.31 -2.37 2.37a1.724 1.724 0 0 0 -2.572 1.065c-.426 1.756 -2.924 1.756 -3.35 0a1.724 1.724 0 0 0 -2.573 -1.066c-1.543 .94 -3.31 -.826 -2.37 -2.37a1.724 1.724 0 0 0 -1.065 -2.572c-1.756 -.426 -1.756 -2.924 0 -3.35a1.724 1.724 0 0 0 1.066 -2.573c-.94 -1.543 .826 -3.31 2.37 -2.37c1 .608 2.296 .07 2.572 -1.065z', 'M9 12a3 3 0 1 0 6 0a3 3 0 0 0 -6 0'],
  logout: ['M14 8v-2a2 2 0 0 0 -2 -2h-7a2 2 0 0 0 -2 2v12a2 2 0 0 0 2 2h7a2 2 0 0 0 2 -2v-2', 'M9 12h12l-3 -3', 'M18 15l3 -3'],
  collapse: ['M4 6a2 2 0 0 1 2 -2h12a2 2 0 0 1 2 2v12a2 2 0 0 1 -2 2h-12a2 2 0 0 1 -2 -2z', 'M9 4v16', 'M15 10l-2 2l2 2'],
  expand: ['M4 6a2 2 0 0 1 2 -2h12a2 2 0 0 1 2 2v12a2 2 0 0 1 -2 2h-12a2 2 0 0 1 -2 -2z', 'M9 4v16', 'M14 10l2 2l-2 2'],
}

export function Icon({ name }: { name: keyof typeof iconPaths }) {
  return <svg className="icon" viewBox="0 0 24 24" width="17" height="17" fill="none" stroke="currentColor" strokeWidth="1.75" strokeLinecap="round" strokeLinejoin="round" aria-hidden="true">{iconPaths[name].map(d => <path key={d} d={d} />)}</svg>
}
