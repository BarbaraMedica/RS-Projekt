import os
import json
import asyncio
import aio_pika
import asyncpg
from dotenv import load_dotenv

load_dotenv()

RABBITMQ_URL = os.getenv("RABBITMQ_URL")
DATABASE_URL = os.getenv("DATABASE_URL")
QUEUE_NAME = "report_queue"

db_pool = None


def classify_problem(description):
    text = description.lower()

    if any(word in text for word in ["rupa", "kolnik", "kolovoza", "oštećen", "ostecen"]):
        return "Oštećenje kolnika"

    if any(word in text for word in ["znak", "signalizacija"]):
        return "Prometna signalizacija"

    if any(word in text for word in ["rasvjeta", "svjetlo", "svjetiljka"]):
        return "Neispravna rasvjeta"

    return "Ostalo"


def determine_priority(description, category, similar_reports):
    text = description.lower()

    urgent_words = [
        "velika",
        "duboka",
        "opasna",
        "opasno",
        "hitno",
        "neprohodna"
    ]

    if any(word in text for word in urgent_words):
        return "Visok"

    if category == "Ostalo":
        priority = "Nizak"
    else:
        priority = "Srednji"

    if similar_reports >= 2:
        if priority == "Nizak":
            priority = "Srednji"
        elif priority == "Srednji":
            priority = "Visok"

    return priority


async def process_message(message):
    async with message.process(requeue=True):
        data = json.loads(message.body.decode())

        report_id = int(data["report_id"])

        async with db_pool.acquire() as connection:
            existing = await connection.fetchrow(
                "SELECT report_id FROM report_processing WHERE report_id = $1",
                report_id
            )

            if existing:
                print(f"Prijava {report_id} već je obrađena.")
                return

            report = await connection.fetchrow(
                """
                SELECT id, description, latitude, longitude
                FROM reports
                WHERE id = $1
                """,
                report_id
            )

            if not report:
                raise ValueError(f"Prijava {report_id} ne postoji u bazi.")

            description = report["description"]
            category = classify_problem(description)

            nearby_reports = await connection.fetch(
                """
                SELECT description
                FROM reports
                WHERE latitude = $1
                AND longitude = $2
                AND id <> $3
                """,
                report["latitude"],
                report["longitude"],
                report_id
            )

            similar_reports = sum(
                1 for item in nearby_reports
                if classify_problem(item["description"]) == category
            )

            priority = determine_priority(
                description,
                category,
                similar_reports
            )

            await connection.execute(
                """
                INSERT INTO report_processing
                (report_id, category, priority, similar_reports)
                VALUES ($1, $2, $3, $4)
                ON CONFLICT (report_id) DO NOTHING
                """,
                report_id,
                category,
                priority,
                similar_reports
            )

        print(f"Obrađena prijava: {report_id}")
        print(f"Vrsta problema: {category}")
        print(f"Prioritet: {priority}")
        print(f"Slične prijave na lokaciji: {similar_reports}")


async def main():
    global db_pool

    if not RABBITMQ_URL or not DATABASE_URL:
        raise RuntimeError("Nedostaje RABBITMQ_URL ili DATABASE_URL.")

    db_pool = await asyncpg.create_pool(DATABASE_URL)

    async with db_pool.acquire() as connection:
        await connection.execute(
            """
            CREATE TABLE IF NOT EXISTS report_processing (
                report_id INTEGER PRIMARY KEY REFERENCES reports(id),
                category TEXT NOT NULL,
                priority TEXT NOT NULL,
                similar_reports INTEGER NOT NULL,
                processed_at TIMESTAMPTZ DEFAULT NOW()
            )
            """
        )

    connection = await aio_pika.connect_robust(RABBITMQ_URL)

    try:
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
    finally:
        await db_pool.close()


if __name__ == "__main__":
    asyncio.run(main())