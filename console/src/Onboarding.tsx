import { useState } from 'react'
import type { Connection } from './api'
import { CreateConnection } from './Connections'
import { connectorName } from './connectors'
import { McpSetup, TokenCreator } from './Settings'
import { t } from './i18n'

const steps = [t('Add a connection'), t('Connect your MCP client'), t('Done')]

type Props = { notify: (message: string) => void; token: string; connections: Connection[]; added: (record: Connection) => void; finish: () => void }

export function Onboarding({ token, connections, added, finish, notify }: Props) {
  const [step, setStep] = useState(0)
  const [creating, setCreating] = useState(false)
  const [clientToken, setClientToken] = useState('')
  const active = connections.filter(item => !item.revoked)
  return <div className="onboarding" role="dialog" aria-modal="true" aria-labelledby="onboarding-title">
    <div className="onboarding-card">
      <header className="onboarding-head">
        <img src="/console/logo.png" alt="" width="28" height="28" />
        <div><h1 id="onboarding-title">{t('Set up Heimdall')}</h1><p className="muted">{t('Three steps so your agent asks and you approve.')}</p></div>
        <button className="button ghost small" onClick={finish}>{t('Skip')}</button>
      </header>
      <ol className="stepper">{steps.map((title, index) => <li key={title} className={index === step ? 'current' : index < step ? 'done' : ''}><button onClick={() => setStep(index)} aria-current={index === step ? 'step' : undefined}><span className="step-n">{index + 1}</span>{title}</button></li>)}</ol>

      <div className="onboarding-body">
        {step === 0 && <>
          <h2>{t('Add what the agent will use')}</h2>
          <p>{t('A connection points to a database, API or queue. Passwords and variables stay in the vault; the agent sees only the names.')}</p>
          {active.length > 0 && <ul className="mini-list">{active.map(item => <li key={item.id}>{item.name} <span className="muted">{connectorName(item.kind)}</span></li>)}</ul>}
          <button className="button primary" onClick={() => setCreating(true)}>{active.length ? t('New connection') : t('Create connection')}</button>
          <p className="hint">{t('The agent writes the commands itself. Each new command waits for your approval in Requests.')}</p>
        </>}
        {step === 1 && <>
          <h2>{t('Connect Claude Code or Codex')}</h2>
          <p>{t('Create a token for the client and paste the command in the terminal.')}</p>
          {clientToken ? <McpSetup agentToken={clientToken} /> : <TokenCreator token={token} created={(_, secret) => setClientToken(secret)} />}
        </>}
        {step === 2 && <>
          <h2>{t('All set')}</h2>
          <p>{t('When the agent asks for something that needs your approval, the request shows up in Requests with the command, and the app lets you know through the tray.')}</p>
        </>}
      </div>
      <footer className="onboarding-foot">
        {step > 0 ? <button className="button ghost" onClick={() => setStep(step - 1)}>{t('Back')}</button> : <span />}
        {step < steps.length - 1 ? <button className="button primary" onClick={() => setStep(step + 1)}>{t('Continue')}</button> : <button className="button primary" onClick={finish}>{t('Go to requests')}</button>}
      </footer>
    </div>
    {creating && <CreateConnection token={token} notify={notify} close={() => setCreating(false)} created={record => { added(record); setCreating(false) }} />}
  </div>
}
