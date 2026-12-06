import { createServer } from 'node:http'
import { buildSchema, graphql } from 'graphql'

const port = Number(process.env.HEIMDALL_TEST_GRAPHQL_PORT || 18084)
const token = process.env.HEIMDALL_TEST_GRAPHQL_TOKEN || 'heimdall-graphql-token'
const schema = buildSchema(`
  type Order { status: String!, paid: Boolean! }
  type Query { orders(customer_id: Int!, limit: Int!): [Order!]! }
`)
const orders = [
  { customer_id: 7, status: 'paid', paid: true },
  { customer_id: 7, status: 'pending', paid: false },
  { customer_id: 8, status: 'paid', paid: true },
  { customer_id: 9, status: 'x'.repeat(70000), paid: false },
]
const rootValue = {
  orders: ({ customer_id, limit }) => {
    if (customer_id === 88) throw new Error('synthetic resolver failure')
    return orders.filter((item) => item.customer_id === customer_id).slice(0, limit)
  },
}

createServer(async (request, response) => {
  if (request.url === '/health' && request.method === 'GET') {
    response.writeHead(200, { 'content-type': 'application/json' })
    response.end('{"ok":true}')
    return
  }
  if (request.url !== '/graphql' || request.method !== 'POST' || request.headers.authorization !== `Bearer ${token}`) {
    response.writeHead(403)
    response.end()
    return
  }
  let body = ''
  for await (const chunk of request) {
    body += chunk
    if (body.length > 65536) {
      response.writeHead(413)
      response.end()
      return
    }
  }
  try {
    const input = JSON.parse(body)
    const result = await graphql({
      schema,
      source: input.query,
      rootValue,
      variableValues: input.variables,
      operationName: input.operationName,
    })
    response.writeHead(200, { 'content-type': 'application/graphql-response+json' })
    response.end(JSON.stringify(result))
  } catch {
    response.writeHead(400)
    response.end()
  }
}).listen(port, '127.0.0.1')
