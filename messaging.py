import json
import os
from uuid import UUID

import pika


REQUESTS_QUEUE = "requests.create"
EQUIPMENT_QUEUE = "equipment.search"
EQUIPMENT_RESULTS_QUEUE = "equipment.results"
MAX_QUANTITY = 2**63 - 1


def decode_json(body):
    try:
        payload = json.loads(body.decode("utf-8"))
    except ValueError as error:
        raise ValueError("Ожидается корректный JSON в UTF-8") from error
    if not isinstance(payload, dict):
        raise ValueError("Ожидается JSON-объект")
    return payload


def equipment_fields(payload):
    equipment_type = payload.get("equipment_type")
    if not isinstance(equipment_type, str) or not equipment_type.strip():
        raise ValueError("Укажите тип оборудования в поле equipment_type")
    try:
        equipment_type.encode("utf-8")
    except UnicodeEncodeError as error:
        raise ValueError("Тип оборудования содержит недопустимые символы") from error

    quantity = payload.get("quantity")
    if type(quantity) is not int or not 1 <= quantity <= MAX_QUANTITY:
        raise ValueError("quantity должно быть целым числом от 1 до 9223372036854775807")
    return {"equipment_type": equipment_type.strip(), "quantity": quantity}


def connect():
    url = os.environ.get("AMQP_URL", "amqp://guest:guest@localhost:5672/%2F")
    parameters = pika.URLParameters(url)
    parameters.socket_timeout = 3
    parameters.stack_timeout = 5
    parameters.blocked_connection_timeout = 5
    return pika.BlockingConnection(parameters)


def prepare_publisher(channel, queue):
    # Объявляем очередь до публикации, чтобы получатель мог подключиться позднее
    channel.queue_declare(queue=queue, durable=True)
    channel.confirm_delivery()


def publish(channel, queue, payload, *, correlation_id=None, reply_to=None):
    channel.basic_publish(
        exchange="",
        routing_key=queue,
        body=json.dumps(payload, ensure_ascii=False).encode("utf-8"),
        properties=pika.BasicProperties(
            content_type="application/json",
            delivery_mode=pika.DeliveryMode.Persistent,
            message_id=payload.get("request_id"),
            correlation_id=correlation_id,
            reply_to=reply_to,
        ),
        mandatory=True,
    )


def consume(channel, queue, process, *, respond=None):
    def on_delivery(channel, method, properties, body):
        request_id = None
        try:
            payload = decode_json(body)
            received_id = payload.get("request_id")
            if not isinstance(received_id, str):
                raise ValueError("Отсутствует идентификатор заявки")
            request_id = str(UUID(received_id))
            request = {"request_id": request_id, **equipment_fields(payload)}
        except ValueError as error:
            print(f"Отклонено некорректное сообщение из {queue}. {error}", flush=True)
            if respond is not None and properties.reply_to:
                respond({
                    "request_id": request_id,
                    "status": "invalid_request",
                    "error": str(error),
                }, properties)
            channel.basic_reject(delivery_tag=method.delivery_tag, requeue=False)
            return

        result = process(request)
        if respond is not None:
            respond(result, properties)
        # Подтверждаем сообщение после обработки, чтобы RabbitMQ мог доставить его повторно при сбое
        channel.basic_ack(delivery_tag=method.delivery_tag)

    channel.queue_declare(queue=queue, durable=True)
    channel.basic_qos(prefetch_count=1)
    channel.basic_consume(queue=queue, on_message_callback=on_delivery)
    print(f"Ожидание сообщений из {queue}")
    channel.start_consuming()
