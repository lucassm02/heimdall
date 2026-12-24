# Batch sends

One message, or one API call, per row of a query result, approved once. It works on RabbitMQ, Kafka, SQS, HTTP, GraphQL, SOAP and gRPC connections.

## How the agent asks

`heimdall_run_batch` takes the ID of a finished request of the same agent and a command where `{{column}}` stands for a value of the row:

```json
{
  "connection_id": "…",
  "source_request_id": "…",
  "command": {"action": "publish", "queue": "orders.retry", "body": {"order": "{{id}}", "customer": "{{name}}"}},
  "purpose": "Reprocess the December orders left without an invoice",
  "risk": {"level": "moderate", "reason": "Each message reprocesses one order"}
}
```

Heimdall writes the messages itself, so the rows do not travel through the agent. A `{{column}}` alone keeps its type; inside a text it becomes text. `{{address.city}}` reaches into a nested value. Values are escaped for the place they go to: JSON, XML, a URL or a form.

| Connection | Same for the whole batch | May have `{{column}}` |
| --- | --- | --- |
| RabbitMQ | `queue`, `exchange`, `routing_key` | `body` |
| Kafka | `topic` | `value`, `key` |
| SQS | `QueueUrl` | the rest of `payload` |
| HTTP | `method` | `path`, `headers`, `body` |
| GraphQL | `query` | `variables` |
| SOAP | `action` | `envelope` |
| gRPC | `method` | `message`, `metadata` |
| A registered call | `call` | `params` |

## Limits

- Up to 1,000 messages, 16 KB each and 4 MB together. A larger result goes in parts, with `from_row` and `to_row`.
- Nothing is left out silently. Heimdall refuses the batch when the result is incomplete, a column is missing, a value was cut, or a value that is part of an address is empty.

## Approval

A batch always waits for the operator. It cannot be allowed for good, is not part of **Approve all**, and an agent cannot approve it, even with agent approval on. The approval covers exactly the messages shown. A call the operator blocked cannot be in a batch, and a call that runs without asking still asks here.

The card shows every command, with search, and what Heimdall checked: repeated messages, empty values, a production connection, and whether the same batch was sent before. The risk is never shown as low.

## Sending

- The first message goes alone. After it, RabbitMQ and Kafka send groups of 100, SQS groups of 10, and an API one call at a time, up to 10 per second.
- A queue stops at the first failure. An API stops after 5 errors in a row.
- When an API answers 429, Heimdall waits as long as it asks (up to 5 minutes, 5 times for each call) and sends that call again. Nothing else is ever sent twice.
- A cancel takes effect between groups.
- While a batch runs, other commands on the same connection wait.

Each row ends in one of four states:

| State | Meaning |
| --- | --- |
| `confirmed` | The target said it took it. |
| `failed` | The target refused it, or it never left. |
| `uncertain` | It left and there was no clear answer: a dropped connection, a timeout or most HTTP 5xx. Check the target before sending it again. |
| `not_sent` | The batch stopped before it. |

If the sending process is lost midway, the answers received until then are kept. `resume_from_row` is the first row that was not sent.
