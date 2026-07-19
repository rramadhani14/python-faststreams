import asyncio
import math
import pprint
import uuid

from faststream.rabbit import RabbitBroker, RabbitMessage, RabbitQueue, RabbitExchange, ExchangeType
from faststream import FastStream
from pydantic import BaseModel, Field

class Data(BaseModel):
    id: str = Field("")
    text: str = Field("")

broker = RabbitBroker("amqp://guest:guest@localhost:5672")
app = FastStream(broker)


@broker.subscriber(RabbitQueue("input", arguments={
    "x-dead-letter-exchange": "retry.exchange"
}))
async def subscriber(data: Data, msg: RabbitMessage):
    print("Subscribing")
    pprint.pprint(data.model_dump_json(indent=2))
    print(msg.headers.get("x-death"))
    print(msg.headers.get("x-death", [{"count": 0}])[0]["count"])
    if msg.headers.get("x-death", [{"count": 0}])[0]["count"] < 3:
        print("Nack")
        await msg.nack(requeue=False)
    else:
        # fanning out message
        await broker.publish("Hello world!", exchange=RabbitExchange("fanout.exchange"))


@broker.subscriber(RabbitQueue("response-queue-1"), exchange=RabbitExchange("fanout.exchange", type=ExchangeType.FANOUT))
async def response(data: str, msg: RabbitMessage):
    print("Response-1")
    pprint.pprint(data)

@broker.subscriber(RabbitQueue("response-queue-2"), exchange=RabbitExchange("fanout.exchange", type=ExchangeType.FANOUT))
async def response(data: str, msg: RabbitMessage):
    print("Response-2")
    pprint.pprint(data)

# This is still registering a listener that consume message
# @broker.subscriber(RabbitQueue("input.retry",
#                                routing_key="input",
#                                arguments={
#     "x-message-ttl": 5000,
#     "x-dead-letter-exchange": "",
#     "x-dead-letter-routing-key": "input",
# }), exchange="retry.exchange")
# async def retry(msg: RabbitMessage):
#     # await msg.nack(requeue=False)
#     pass

@app.after_startup
async def publish():
    # create queue without listener, that move message to input after 5 seconds
    queue = await broker.declare_queue(RabbitQueue("input.retry",
                               routing_key="input",
                               arguments={
    "x-message-ttl": 5000,
    "x-dead-letter-exchange": "",
    "x-dead-letter-routing-key": "input",
}, ))
    exchange = await broker.declare_exchange(RabbitExchange("retry.exchange"))
    await queue.bind(exchange)

    # create fan out exchange
    # exchange = await broker.declare_exchange(RabbitExchange("fanout.exchange", type=ExchangeType.FANOUT))

    print("Publishing")
    # for i in range(0, 500):
    #     await asyncio.sleep(0.5)
    #     if i % 5 == 0 and i > 0:
    #         req = []
    #         for j in range(math.floor(i / 5) * 10):
    #             req.append(broker.publish(Data(id=str(uuid.uuid4()), text="Hi"), "input"))
    #         await asyncio.gather(*req)
    #     else:
    #         await broker.publish(Data(id=str(uuid.uuid4()), text="Hello"), "input")
    await broker.publish(Data(id=str(uuid.uuid4()), text="Hello"), "input")
    # using reply_to will always send message to the reply queue even if the destination queue doesn't publish a message
    # await broker.publish(Data(id=str(uuid.uuid4()), text="Hello"), "input", reply_to="response-queue-1", exchange="fanout.exchange")

if __name__ == "__main__":
    asyncio.run(app.run(), debug=True)

