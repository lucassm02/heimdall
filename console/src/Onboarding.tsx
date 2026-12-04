import { useState } from 'react'
import type { Connection } from './api'
import { CreateConnection } from './Connections'
import { connectorName } from './connectors'
import { McpSetup, TokenCreator } from './Settings'

const steps = ['Cadastre uma conexão', 'Conecte seu cliente MCP', 'Pronto']

type Props = { token: string; connections: Connection[]; added: (record: Connection) => void; finish: () => void }

export function Onboarding({ token, connections, added, finish }: Props) {
  const [step, setStep] = useState(0)
  const [creating, setCreating] = useState(false)
  const [clientToken, setClientToken] = useState('')
  const active = connections.filter(item => !item.revoked)
  return <div className="onboarding" role="dialog" aria-modal="true" aria-labelledby="onboarding-title">
    <div className="onboarding-card">
      <header className="onboarding-head">
        <img src="/console/favicon.svg" alt="" width="28" height="28" />
        <div><h1 id="onboarding-title">Configurar o Sentry</h1><p className="muted">Três passos para seu agente pedir e você aprovar.</p></div>
        <button className="button ghost small" onClick={finish}>Pular</button>
      </header>
      <ol className="stepper">{steps.map((title, index) => <li key={title} className={index === step ? 'current' : index < step ? 'done' : ''}><button onClick={() => setStep(index)} aria-current={index === step ? 'step' : undefined}><span className="step-n">{index + 1}</span>{title}</button></li>)}</ol>

      <div className="onboarding-body">
        {step === 0 && <>
          <h2>Cadastre o que o agente vai usar</h2>
          <p>Uma conexão aponta para um banco, API ou fila. Senhas e variáveis ficam no cofre; o agente vê só os nomes.</p>
          {active.length > 0 && <ul className="mini-list">{active.map(item => <li key={item.id}>{item.name} <span className="muted">{connectorName(item.kind)}</span></li>)}</ul>}
          <button className="button primary" onClick={() => setCreating(true)}>{active.length ? 'Nova conexão' : 'Criar conexão'}</button>
          <p className="hint">Depois, em Conexões, cadastre as operações: a consulta exata que o agente pode pedir.</p>
        </>}
        {step === 1 && <>
          <h2>Conecte o Claude Code ou o Codex</h2>
          <p>Crie um token para o cliente e cole o comando no terminal.</p>
          {clientToken ? <McpSetup agentToken={clientToken} /> : <TokenCreator token={token} created={(_, secret) => setClientToken(secret)} />}
        </>}
        {step === 2 && <>
          <h2>Tudo pronto</h2>
          <p>Quando o agente pedir algo que precisa da sua aprovação, o pedido aparece em Pedidos com a consulta e os parâmetros, e o app avisa pela bandeja.</p>
        </>}
      </div>
      <footer className="onboarding-foot">
        {step > 0 ? <button className="button ghost" onClick={() => setStep(step - 1)}>Voltar</button> : <span />}
        {step < steps.length - 1 ? <button className="button primary" onClick={() => setStep(step + 1)}>Continuar</button> : <button className="button primary" onClick={finish}>Ir para os pedidos</button>}
      </footer>
    </div>
    {creating && <CreateConnection token={token} close={() => setCreating(false)} created={record => { added(record); setCreating(false) }} />}
  </div>
}
