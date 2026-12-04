import { useEffect, useRef, useState, type ReactNode } from 'react'
import { label, sqlTokens, type Command } from './format'

export function Badge({ state }: { state: string }) {
  return <span className={`state state-${state}`}>{label(state)}</span>
}

export function CommandView({ value, loading }: { value: Command | null; loading?: boolean }) {
  if (loading) return <pre className="command command-loading" aria-busy="true">Carregando consulta…</pre>
  if (!value) return <pre className="command command-empty">Consulta indisponível para este pedido.</pre>
  return <figure className="command-wrap" title={value.exact ? undefined : 'Forma equivalente, montada a partir do template aprovado'}>
    <pre className="command" tabIndex={0} aria-label="Consulta que será executada"><code>{value.text.split('\n').map((line, i) => <span className="line" key={i}>{value.language === 'sql' || line.trimStart().startsWith('//') ? sqlTokens(line).map((token, j) => <span key={j} className={`t-${token.kind}`}>{token.text}</span>) : line}{'\n'}</span>)}</code></pre>
  </figure>
}

export function Copy({ text, labelText = 'Copiar' }: { text: string; labelText?: string }) {
  const [done, setDone] = useState(false)
  return <button type="button" className="button ghost small" onClick={() => { void navigator.clipboard.writeText(text).then(() => { setDone(true); window.setTimeout(() => setDone(false), 1600) }) }}>{done ? 'Copiado' : labelText}</button>
}

export function Snippet({ title, text, note }: { title: string; text: string; note?: ReactNode }) {
  return <div className="snippet"><div className="snippet-head"><span>{title}</span><Copy text={text} /></div><pre>{text}</pre>{note && <p className="hint">{note}</p>}</div>
}

export function Modal({ title, onClose, children, wide }: { title: string; onClose: () => void; children: ReactNode; wide?: boolean }) {
  const box = useRef<HTMLDivElement>(null)
  useEffect(() => {
    // Only the top-most dialog reacts, so Escape never closes the onboarding behind a modal.
    const key = (event: KeyboardEvent) => { if (event.key === 'Escape' && box.current === [...document.querySelectorAll('[role=dialog]')].pop()) onClose() }
    window.addEventListener('keydown', key)
    box.current?.querySelector<HTMLElement>('input, select, textarea, button:not(.close)')?.focus()
    return () => window.removeEventListener('keydown', key)
  }, [onClose])
  return <div className="scrim" onMouseDown={onClose}>
    <div ref={box} className={`modal ${wide ? 'modal-wide' : ''}`} role="dialog" aria-modal="true" aria-label={title} onMouseDown={event => event.stopPropagation()}>
      <header className="modal-head"><h2>{title}</h2><button className="close" onClick={onClose} aria-label="Fechar">×</button></header>
      {children}
    </div>
  </div>
}

export function Field({ title, value, change, type = 'text', required = true, hint, placeholder }: { title: string; value: string; change: (value: string) => void; type?: string; required?: boolean; hint?: string; placeholder?: string }) {
  return <label className="field"><span>{title}{!required && <em> opcional</em>}</span><input required={required} type={type} value={value} placeholder={placeholder} onChange={event => change(event.target.value)} />{hint && <small>{hint}</small>}</label>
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
    return <div key={name}><dt>{name}</dt><dd>{variable ? <><code>${variable}</code> <span className="hint">variável, valor oculto</span></> : <code>{JSON.stringify(value)}</code>}</dd></div>
  })}</dl>
}
