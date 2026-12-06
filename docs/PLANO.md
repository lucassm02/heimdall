# Heimdall · Plano de desenvolvimento até 1.0

**AI Execution Gateway** · *Confie no agente. Controle a execução.*

O Heimdall recebe uma intenção do agente, verifica identidade e política, obtém aprovação quando exigida, executa com credenciais do cofre e entrega somente o resultado permitido. O operador consegue reconstruir por que cada pedido avançou, parou ou falhou. Este documento é o índice de implementação. As caixas das especificações representam trabalho planejado.

## Origem e decisões

O escopo vem de README.md, PLANEJAMENTO.md, FUNCIONALIDADES.md e identidade/BRAND.md do Sentry-completo.zip (nome anterior do projeto) e das decisões desta conversa. O planejamento original menciona um anexo técnico de 16 seções que não acompanha o pacote. Preservamos os 21 módulos, as seis fases originais e todas as tecnologias de conexão listadas. Como proposta de escopo, a homologação de todos os conectores entra na 1.0 e pode dominar o cronograma. Os marcos abaixo indicam ordem, sem estimativas de calendário.

Rust e Tower são a decisão de backend do usuário. Tauri é o console desktop discutido anteriormente. A proposta mantém React/Vite para a interface web compartilhada, Tokio para execução assíncrona, Axum para HTTP, SQLite embarcado para metadados, auditoria e fila durável, SSE para progresso, Docker Compose como opção de distribuição e OpenTelemetry para observabilidade. Essas escolhas complementares podem ser revistas mediante evidência. O binário de serviço pode rodar localmente ou em servidor sem janela. Começar com monólito modular e workers em processos isolados. [Tower](https://docs.rs/tower/latest/tower/) · [Axum](https://docs.rs/axum/latest/axum/) · [Tauri](https://v2.tauri.app/concept/process-model/)

O perfil inicial prevê uma instância do gateway com o arquivo SQLite em disco local. O serviço é o único componente com acesso direto ao arquivo. Os workers recebem trabalhos do serviço e enviam eventos de volta. Consultas pesadas rodam no destino conectado e seus resultados passam pelo worker em fluxo. O SQLite interno recebe decisões, transições de estado e contadores agregados por execução. Essa divisão evita gravar cada linha retornada no histórico. O primeiro alvo externo do piloto é PostgreSQL.

## Plano de execução

| Fase original | Spec e incremento | Dependências |
| --- | --- | --- |
| 0 | [00 · Fundação e contratos](specs/00.md) | — |
| 0 | [01 · Identidades, conexões e cofre](specs/01.md) | 00 |
| 0 | [02 · Operações, políticas e auditoria](specs/02.md) | 01 |
| 1 | [03 · Worker PostgreSQL e cancelamento](specs/03.md) | 02 |
| 1 | [04 · Inspeção e mascaramento em fluxo](specs/04.md) | 03 |
| 1 | [05 · Pré-processamento e orçamento de tokens](specs/05.md) | 04 |
| 1 | [06 · Interfaces MCP, REST e SDK cliente](specs/06.md) | 03–05 |
| 1 | [07 · Console web e desktop Tauri](specs/07.md) | 01–06 |
| 2 | [08 · Catálogo, risco e simulação](specs/08.md) | 02, 03, 07 |
| 2 | [09 · SQL Server e HTTP](specs/09.md) | 03–08 |
| 3 | [10 · SQLite, MongoDB, Redis, Memcached e Elasticsearch](specs/10.md) | 09 |
| 4 | [11 · Sessões, orçamentos e proteção contra sobrecarga](specs/11.md) | 03–07, 10 |
| 5 | [12 · SDK de conectores e integrações restantes](specs/12.md) | 08–11 |
| Release | [13 · Homologação e release 1.0](specs/13.md) | 00–12 |

**Primeira demonstração técnica.** Ao concluir a spec 03, demonstrar aprovação, recusa, template mínimo e cancelamento em PostgreSQL. O recorte inicial usa uma projeção permitida e limitada. O catálogo administrável completo chega na spec 08.

**Primeiro piloto de uso.** Ao concluir a spec 07, um agente solicita uma consulta real via MCP, o operador aprova no console, e o agente recebe um resultado mascarado dentro do orçamento. O mesmo pedido pode ser acompanhado via REST.

**Candidata e 1.0.** Ao concluir a spec 12, congelar o escopo da candidata. A spec 13 verifica a instalação, a recuperação e o desempenho antes da publicação.

## Contratos comuns

- **Pedido.** Identidade autenticada, sessão, conexão, operação, revisão, parâmetros tipados, finalidade da transformação e chave de idempotência. O servidor resolve as permissões a partir da identidade.
- **Autorização.** Vincular a decisão à revisão completa, ao destino e à versão da política. Editar cria outra revisão. Credenciais ficam no cofre. Falhas de segurança bloqueiam a execução.
- **Ciclo de vida.** Recebida → em avaliação → aguardando aprovação, recusada ou autorizada → em fila → executando → concluída, falha, cancelada confirmada ou desfecho desconhecido. Registrar cancelamento solicitado como evento próprio. Rastrear entrega parcial separadamente do desfecho no serviço externo.
- **Resultado.** Esquema, dados permitidos, modo de transformação, política aplicada, completude, linhas lidas/emitidas quando conhecidas, bytes, tokens medidos ou estimados e cursor quando disponível. Não incluir valores originais em campos de diagnóstico.
- **Persistência.** Entidades mínimas incluem identidade, sessão, conexão, referência a segredo, operação/revisão, versão de política, decisão, trabalho na fila, tentativa e evento de auditoria. Usar o mesmo identificador de correlação em todos os canais.
- **Limites de responsabilidade.** Tower controla admissão e concorrência na borda. O orçamento acompanha o trabalho na fila, o worker, o conector e a entrega. Expirar uma requisição HTTP não comprova interrupção no banco.

## Protocolo de desempenho e economia de tokens

Executar já no primeiro conector e repetir nas specs 04, 05, 11 e 13. Usar dados sintéticos e uma consulta curta indexada concorrendo com leituras longas. Registrar plano de consulta, hardware, memória disponível, rede, versões, pool e política. Separar tempo de aprovação humana das medições de execução.

| Experimento | Comparação e evidência esperada |
| --- | --- |
| Custo do gateway | Comparar cliente direto, gateway com projeção mínima e gateway com mascaramento completo. Usar a mesma consulta, banco, volume e velocidade de consumo. Medir p50/p95/p99 da primeira linha segura e do término, linhas/s, MiB/s, CPU e pico de RSS por processo. |
| Volume e consumidores lentos | Aumentar de 100 mil para 1 milhão e 10 milhões de linhas com distribuição documentada. Repetir com JSON aninhado e campo grande. Com orçamento e concorrência fixos, RSS deve estabilizar dentro do teto definido para a máquina. Medir também o trabalho que prossegue no banco após truncar a saída. |
| Concorrência e controle | Misturar consultas longas e curtas, consumidor lento e cancelamento. Medir p95 das curtas, espera em fila, tempo até confirmação de cancelamento e consumo por sessão. Medir p95 da gravação de decisões no SQLite, espera por escrita, ocorrências de SQLITE_BUSY e crescimento do WAL. Verificar que o console consegue aprovar e cancelar durante saturação. |
| Pré-processamento | Comparar linhas mascaradas e resumo autorizado que responde à mesma pergunta. Conferir a resposta com referência calculada no banco. Registrar tokens de entrada ao modelo nos dois formatos, tokenizador, bytes, custo de CPU e redução percentual. |
| Falha durante streaming | Desconectar cliente, derrubar worker, exceder prazo e revogar autorização antes de despacho. Registrar último lote seguro, desfecho externo e liberação de recursos. |

**Metas iniciais propostas para o piloto.** Em máquina de referência registrada na spec 03, começar com quatro leituras longas simultâneas, orçamento de 64 MiB de buffers de aplicação por execução, resposta de até 4.000 tokens com tokenizador conhecido e p95 das consultas curtas sob carga de até 2× o p95 das mesmas consultas via gateway ocioso. Para a fixture de total por status, exigir resultado exato e pelo menos 90% de redução frente à listagem mascarada completa. Buffers não representam o RSS total. Medir também memória do driver e estabelecer teto de RSS, vazão mínima e latência de cancelamento com o primeiro benchmark. Fixar máquina e limites antes da candidata, registrar qualquer revisão e reprovar regressões contra esses limites. São alvos de engenharia a validar.

## Suíte de conformidade de conectores

Cada ficha declara versão do serviço e driver, operações de leitura e escrita admitidas, autenticação, escopos, paginação ou streaming, tamanho máximo, efeitos externos, repetição segura e semântica de cancelamento. Executar ao menos um caso permitido, um recusado sem contato com o alvo, um com credencial revogada, um com limite de volume e um com falha após despacho. Cobrir cancelamento confirmado, apenas local ou indisponível conforme a capacidade. Provar isolamento de credenciais, inspeção de resultados e trilha auditável. Marcar capacidades sem suporte explicitamente na API e no console. Evitar que um conector aceite operação sem política correspondente.

## Rastreabilidade do catálogo

| Capacidades do documento original | Specs |
| --- | --- |
| Universal Gateway | 00, 06 |
| Credential Vault e Connection Manager | 01, 07 |
| Approval Center e Operation Editor | 02, 07, 08 |
| Trusted Operations e Operation Templates | 02, 08 |
| Policy Engine e Risk Analyzer | 02, 08, 12 |
| Execution Monitor e Cancellation Manager | 03, 07, 11 |
| Session Manager e Resource Budget | 02, 05, 11 |
| Circuit Breaker e Loop Detection | 11 |
| Result Inspector | 04, 05 |
| Sandbox | 08 |
| Audit Center e Notification Center | 02, 07 |
| Kill Switch | 11 |
| Connector SDK | 12 |

## Como usar as specs

Começar pela spec 00. Usar cada identificador de tarefa como unidade de acompanhamento. Uma spec termina quando seus critérios têm evidência reproduzível. Guardar limitações de cada integração junto à matriz de capacidades. Nenhuma implementação, medição ou publicação é pressuposta por este plano.
