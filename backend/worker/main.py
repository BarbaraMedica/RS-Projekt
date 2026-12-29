import os
import json
import asyncio
import aio_pika
from dotenv import load_dotenv

load_dotenv()

RABBITMQ_URL = os.getenv("RABBITMQ_URL")
QUEUE_NAME = "report_queue"


async def process_message(message):
    async with message.process():
        data = json.loads(message.body.decode())

        report_id = data.get("report_id")
        description = data.get("description")

        print(f"Obrađujem prijavu: {report_id}")
        print(f"Opis: {description}")
        print(f"Prijava {report_id} uspješno obrađena.")


async def main():
    if not RABBITMQ_URL:
        raise RuntimeError("RABBITMQ_URL nije postavljen.")

    connection = await aio_pika.connect_robust(RABBITMQ_URL)

    async with connection:
        channel = await connection.channel()
        await channel.set_qos(prefetch_count=1)

        queue = await channel.declare_queue(
            QUEUE_NAME,
            durable=True
        )

        await queue.consume(process_message)

        print("Processing Worker je pokrenut.")
        await asyncio.Future()


if __name__ == "__main__":
    asyncio.run(main())