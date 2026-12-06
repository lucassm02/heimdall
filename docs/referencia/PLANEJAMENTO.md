# Heimdall · Planejamento do produto

**AI Execution Gateway**
*Trust the agent. Control the execution.*

Esta edição consolida o conteúdo disponível na conversa de definição do produto. A arquitetura, as tecnologias e as fases são propostas para desenvolvimento. O anexo técnico original de 16 seções não estava disponível para inclusão.

## 1. Visão do produto

Desenvolver uma plataforma própria, self-hosted, independente de protocolo e sem dependência de plataformas de automação, que permita aos agentes de IA acessar serviços externos de maneira controlada.

O supervisor será responsável pela segurança e pelo controle de todo o ciclo de vida das operações, sem interferir na autonomia do agente para realizar suas tarefas.

## 2. Arquitetura consolidada

```mermaid
flowchart TD
    A[Agente de IA] --> B[Gateway MCP / REST / SDK]
    B --> C[Autenticação e autorização]
    C --> D[Análise da operação]
    D --> E{Motor de políticas}
    E -->|Pré-aprovada| G[Fila de execução]
    E -->|Desconhecida| F[Aprovação humana]
    E -->|Bloqueada| R[Recusa]
    F -->|Aprovar| G
    F -->|Recusar| R
    G --> H[Execution Engine]
    V[Cofre de credenciais] --> H
    H --> I[Conectores]
    I --> J[Serviços externos]
    H --> K[Monitoramento e cancelamento]
    K --> I
    H --> L[Inspeção de resultados]
    L --> A
    R --> A
    C --> M[Auditoria centralizada]
    F --> M
    H --> M
    K --> M
```

## 3. Escopo funcional

Consulte o [catálogo das 21 funcionalidades](FUNCIONALIDADES.md).

## 4. Conectores previstos

| Categoria | Tecnologias |
|---|---|
| SQL | SQL Server, PostgreSQL, SQLite, MySQL, MariaDB e Oracle |
| NoSQL | MongoDB, Cassandra e DynamoDB |
| Cache | Redis e Memcached |
| Search Engine | Elasticsearch e OpenSearch |
| APIs | REST, GraphQL, SOAP e gRPC |
| Barramentos | RabbitMQ, Kafka e SQS |
| Storage | S3, MinIO e SFTP |

A arquitetura permitirá adicionar conectores sem modificar o núcleo do supervisor.

## 5. Modelo de aprovação

| Classificação | Comportamento |
|---|---|
| Pré-aprovada | Executa automaticamente. |
| Parametrizada | Executa dentro dos parâmetros autorizados. |
| Temporária | Executa durante determinado período. |
| Condicional | Executa se respeitar as políticas. |
| Desconhecida | Solicita aprovação, dentro do escopo permitido. |
| Aprovação obrigatória | Sempre solicita aprovação. |
| Bloqueada | Impede a execução. |

**Todas as classificações estão sujeitas à auditoria, monitoramento e limites operacionais.**

## 6. Stack tecnológica recomendada

| Componente | Tecnologia |
|---|---|
| Backend | Node.js + TypeScript |
| Framework | NestJS |
| Frontend | React + Vite |
| Interface | shadcn/ui |
| Banco interno | PostgreSQL |
| ORM | Prisma |
| Fila | PostgreSQL ou BullMQ + Redis |
| Tempo real | SSE / WebSocket |
| MCP | SDK oficial TypeScript |
| Observabilidade | OpenTelemetry |
| Infraestrutura | Docker Compose |
| Testes | Testcontainers |

Arquitetura inicial de **monólito modular com workers de execução isolados**, evitando a complexidade desnecessária de microsserviços.

## 7. Roadmap

| Fase | Entrega |
|---|---|
| 0 | Fundação arquitetural e segurança |
| 1 | PostgreSQL e ciclo completo de supervisão |
| 2 | SQL Server, HTTP e operações pré-aprovadas |
| 3 | SQLite, MongoDB, Redis, Memcached e Elasticsearch |
| 4 | Sessões, circuit breaker e governança avançada |
| 5 | Análise inteligente, SDK e expansão de conectores |

## 8. Princípios inegociáveis

- O agente nunca recebe as credenciais dos serviços.
- Nenhuma operação executada fica invisível.
- Pré-aprovação não elimina supervisão.
- A IA não é autoridade de autorização.
- Cancelamento solicitado não significa cancelamento confirmado.
- Operações desconhecidas nunca são autorizadas automaticamente.
- Políticas e aprovações possuem versionamento.
- Falhas de segurança devem bloquear a execução.
- O sistema deve ser extensível e independente de protocolo.

## 9. Validação da primeira entrega

Demonstre o ciclo completo com PostgreSQL. Um agente solicita uma operação nova dentro do seu escopo. O operador revisa o comando e os parâmetros e aprova uma execução. O worker executa com a credencial do cofre, o resultado passa por inspeção e a decisão fica vinculada à execução no histórico.

Repita o cenário com uma operação recusada e com um template pré-aprovado. Confira que a recusa impede a execução, que o template respeita seus limites e que ambos deixam registros. Em uma operação longa, registre separadamente o pedido de cancelamento e a resposta do conector.
