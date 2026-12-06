# Heimdall · Funcionalidades previstas

O catálogo reúne as 21 capacidades planejadas para o gateway. A sequência de entrega está no [planejamento](PLANEJAMENTO.md).

| Funcionalidade | Responsabilidade |
|---|---|
| Universal Gateway | Comunicação via MCP, REST e SDK. |
| Credential Vault | Proteção das credenciais. |
| Connection Manager | Configuração gráfica de conexões. |
| Approval Center | Aprovação e recusa de operações. |
| Trusted Operations | Catálogo de comandos pré-aprovados. |
| Operation Templates | Operações parametrizadas confiáveis. |
| Policy Engine | Regras determinísticas de autorização. |
| Risk Analyzer | Análise de riscos e impactos. |
| Execution Monitor | Monitoramento em tempo real. |
| Cancellation Manager | Cancelamento de operações. |
| Session Manager | Supervisão por tarefa e agente. |
| Resource Budget | Controle de consumo de recursos. |
| Circuit Breaker | Proteção contra sobrecarga. |
| Loop Detection | Detecção de operações repetitivas. |
| Result Inspector | Proteção de dados retornados. |
| Operation Editor | Correção de operações antes da execução. |
| Sandbox | Simulação controlada de operações. |
| Audit Center | Rastreabilidade e histórico. |
| Notification Center | Notificações de eventos e aprovações. |
| Kill Switch | Suspensão emergencial de execuções. |
| Connector SDK | Desenvolvimento de novas integrações. |

## Como a pré-aprovação funciona

Uma equipe pode cadastrar uma consulta de pedidos que aceita o identificador do cliente como parâmetro. O catálogo guarda a estrutura aprovada, os parâmetros admitidos e a versão da regra. Ao receber a consulta, o motor verifica o escopo e os parâmetros. Uma mudança na estrutura exige nova avaliação. Quando houver revisão humana, o operador pode aprovar uma única execução, conceder autorização temporária ou cadastrar uma regra permanente.

## O que deve aparecer no histórico

Para cada solicitação, vincule agente, sessão, operação e parâmetros, com proteção dos valores sensíveis. Registre a versão da política aplicada, a identidade de quem aprovou ou cadastrou a regra, o horário, a duração, o volume de dados e o desfecho. Erros e cancelamentos fazem parte da mesma trilha. Assim, o operador consegue explicar posteriormente por que uma execução foi permitida.
