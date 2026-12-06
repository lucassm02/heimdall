#!/usr/bin/env python3
"""Real gRPC server for the versioned synthetic order contract."""
import os
import time
from concurrent import futures

import grpc
from google.protobuf import descriptor_pb2, descriptor_pool, message_factory

file = descriptor_pb2.FileDescriptorProto()
file.name = 'orders.proto'
file.package = 'heimdall.orders.v1'
file.syntax = 'proto3'


def message(name, fields):
    item = file.message_type.add()
    item.name = name
    for number, field_name, kind, label, type_name in fields:
        field = item.field.add()
        field.number = number
        field.name = field_name
        field.type = kind
        field.label = label
        if type_name:
            field.type_name = type_name


optional = descriptor_pb2.FieldDescriptorProto.LABEL_OPTIONAL
repeated = descriptor_pb2.FieldDescriptorProto.LABEL_REPEATED
integer = descriptor_pb2.FieldDescriptorProto.TYPE_INT32
unsigned = descriptor_pb2.FieldDescriptorProto.TYPE_UINT32
string = descriptor_pb2.FieldDescriptorProto.TYPE_STRING
boolean = descriptor_pb2.FieldDescriptorProto.TYPE_BOOL
nested = descriptor_pb2.FieldDescriptorProto.TYPE_MESSAGE
message('ListRequest', [(1, 'customer_id', integer, optional, None), (2, 'limit', unsigned, optional, None)])
message('Order', [(1, 'status', string, optional, None), (2, 'paid', boolean, optional, None)])
message('ListReply', [(1, 'orders', nested, repeated, '.heimdall.orders.v1.Order')])
pool = descriptor_pool.DescriptorPool()
pool.Add(file)
ListRequest = message_factory.GetMessageClass(pool.FindMessageTypeByName('heimdall.orders.v1.ListRequest'))
ListReply = message_factory.GetMessageClass(pool.FindMessageTypeByName('heimdall.orders.v1.ListReply'))


def list_orders(request, context):
    if dict(context.invocation_metadata()).get('authorization') != 'Bearer heimdall-grpc-token':
        context.abort(grpc.StatusCode.PERMISSION_DENIED, 'unauthorized')
    if not 1 <= request.limit <= 1000:
        context.abort(grpc.StatusCode.INVALID_ARGUMENT, 'invalid limit')
    if request.customer_id == 88:
        context.abort(grpc.StatusCode.INTERNAL, 'synthetic error')
    if request.customer_id == 77:
        time.sleep(1)
    reply = ListReply()
    rows = [('paid', True), ('pending', False)] if request.customer_id == 7 else []
    if request.customer_id == 9:
        rows = [('x' * 70000, False)]
    for status, paid in rows[:request.limit]:
        row = reply.orders.add()
        row.status = status
        row.paid = paid
    return reply


server = grpc.server(futures.ThreadPoolExecutor(max_workers=4), options=[('grpc.max_receive_message_length', 1048576), ('grpc.max_send_message_length', 1048576)])
handler = grpc.method_handlers_generic_handler('heimdall.orders.v1.OrderService', {
    'ListOrders': grpc.unary_unary_rpc_method_handler(
        list_orders,
        request_deserializer=ListRequest.FromString,
        response_serializer=lambda reply: reply.SerializeToString(),
    ),
})
server.add_generic_rpc_handlers((handler,))
port = int(os.environ.get('HEIMDALL_TEST_GRPC_PORT', '18086'))
if server.add_insecure_port(f'127.0.0.1:{port}') == 0:
    raise SystemExit('failed to bind gRPC fixture')
server.start()
server.wait_for_termination()
