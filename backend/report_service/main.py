
import os
import json
import asyncio

from uuid import UUID
from contextlib import asynccontextmanager

import aio_pika
import asyncpg

from dotenv import load_dotenv
from fastapi import FastAPI, HTTPException, Response
from pydantic import BaseModel, Field

load_dotenv()

DATABASE_URL = os.getenv("DATABASE_URL")
RABBITMQ_URL = os.getenv("RABBITMQ_URL")

QUEUE_NAME = "report_queue"


# ==========================================
# OUTBOX PUBLISHER
# ==========================================

async def outbox_publisher(app: FastAPI):
    while True:
        connection = None

        try:
            # Povezivanje s RabbitMQ-om
            connection = await aio_pika.connect_robust(
                RABBITMQ_URL
            )

            channel = await connection.channel(
                publisher_confirms=True
            )

            # Osiguravanje postojanja trajnog reda
            await channel.declare_queue(
                QUEUE_NAME,
                durable=True
            )

            print("Outbox Publisher povezan s RabbitMQ-om.")

            while True:

                # Dohvaćanje događaja koji još nisu poslani
                async with app.state.db.acquire() as db:
                    events = await db.fetch("""
                        SELECT id, event_payload
                        FROM report_outbox
                        WHERE published_at IS NULL
                        ORDER BY id
                        LIMIT 50
                    """)

                # Ako nema događaja, čekamo dvije sekunde
                if not events:
                    await asyncio.sleep(2)
                    continue

                for event in events:

                    payload = event["event_payload"]

                    # PostgreSQL JSONB može vratiti tekst ili objekt
                    if isinstance(payload, str):
                        payload = json.loads(payload)

                    message = aio_pika.Message(
                        body=json.dumps(payload).encode("utf-8"),
                        content_type="application/json",
                        delivery_mode=aio_pika.DeliveryMode.PERSISTENT,
                        message_id=str(event["id"])
                    )

                    # Slanje poruke i čekanje potvrde RabbitMQ-a
                    await channel.default_exchange.publish(
                        message,
                        routing_key=QUEUE_NAME,
                        mandatory=True
                    )

                    # Označavanje događaja kao poslanog
                    async with app.state.db.acquire() as db:
                        await db.execute("""
                            UPDATE report_outbox
                            SET published_at = CURRENT_TIMESTAMP
                            WHERE id = $1
                              AND published_at IS NULL
                        """, event["id"])

                    print(
                        f"Događaj {event['id']} uspješno poslan u RabbitMQ."
                    )

        except asyncio.CancelledError:
            raise

        except Exception as error:
            print(f"Outbox Publisher greška: {error}")
            print("Ponovni pokušaj povezivanja za 5 sekundi.")

        finally:
            if connection is not None and not connection.is_closed:
                await connection.close()

        # Ponovni pokušaj ako veza nije uspjela
        await asyncio.sleep(5)


# ==========================================
# LIFESPAN
# ==========================================

@asynccontextmanager
async def lifespan(app: FastAPI):

    # Povezivanje s PostgreSQL bazom
    app.state.db = await asyncpg.create_pool(DATABASE_URL)

    async with app.state.db.acquire() as connection:

        # Kreiranje tablice prijava
        await connection.execute("""
            CREATE TABLE IF NOT EXISTS reports (
                id SERIAL PRIMARY KEY,
                description TEXT NOT NULL,
                latitude DOUBLE PRECISION NOT NULL,
                longitude DOUBLE PRECISION NOT NULL,
                image_url TEXT,
                status VARCHAR(50) NOT NULL DEFAULT 'Zaprimljena',
                created_at TIMESTAMP WITH TIME ZONE DEFAULT CURRENT_TIMESTAMP
            )
        """)

        # Dodavanje jedinstvenog ID-a zahtjeva
        await connection.execute("""
            ALTER TABLE reports
            ADD COLUMN IF NOT EXISTS request_id UUID
        """)

        await connection.execute("""
            UPDATE reports
            SET request_id = gen_random_uuid()
            WHERE request_id IS NULL
        """)

        await connection.execute("""
            ALTER TABLE reports
            ALTER COLUMN request_id SET NOT NULL
        """)

        await connection.execute("""
            DO $$
            BEGIN
                IF NOT EXISTS (
                    SELECT 1
                    FROM pg_constraint
                    WHERE conname = 'reports_request_id_unique'
                ) THEN
                    ALTER TABLE reports
                    ADD CONSTRAINT reports_request_id_unique
                    UNIQUE (request_id);
                END IF;
            END
            $$
        """)

        # Kreiranje outbox tablice
        await connection.execute("""
            CREATE TABLE IF NOT EXISTS report_outbox (
                id SERIAL PRIMARY KEY,
                report_id INTEGER NOT NULL REFERENCES reports(id),
                event_payload JSONB NOT NULL,
                created_at TIMESTAMP WITH TIME ZONE DEFAULT CURRENT_TIMESTAMP,
                published_at TIMESTAMP WITH TIME ZONE
            )
        """)

    # Pokretanje publishera u pozadini
    app.state.publisher_task = asyncio.create_task(
        outbox_publisher(app)
    )

    yield

    # Zaustavljanje publishera
    app.state.publisher_task.cancel()

    try:
        await app.state.publisher_task
    except asyncio.CancelledError:
        pass

    # Zatvaranje PostgreSQL veze
    await app.state.db.close()


# ==========================================
# FASTAPI APLIKACIJA
# ==========================================

app = FastAPI(
    title="CestaPatrol - Report Service",
    description="Usluga za zaprimanje i upravljanje prijavama problema na cestama.",
    version="1.0.0",
    lifespan=lifespan
)


# ==========================================
# MODEL PRIJAVE
# ==========================================

class ReportCreate(BaseModel):
    request_id: UUID
    description: str = Field(min_length=5)
    latitude: float = Field(ge=-90, le=90)
    longitude: float = Field(ge=-180, le=180)
    image_url: str | None = None


# ==========================================
# RUTE
# ==========================================

@app.get("/")
async def home():
    return {
        "message": "CestaPatrol Report Service radi."
    }


@app.post("/reports", status_code=201)
async def create_report(report: ReportCreate, response: Response):

    async with app.state.db.acquire() as connection:

        async with connection.transaction():

            # Spremanje nove prijave
            row = await connection.fetchrow(
                """
                INSERT INTO reports (
                    request_id,
                    description,
                    latitude,
                    longitude,
                    image_url
                )
                VALUES ($1, $2, $3, $4, $5)
                ON CONFLICT (request_id) DO NOTHING
                RETURNING *
                """,
                report.request_id,
                report.description,
                report.latitude,
                report.longitude,
                report.image_url
            )

            # Provjera postoji li prijava već u bazi
            if row is None:

                row = await connection.fetchrow(
                    """
                    SELECT *
                    FROM reports
                    WHERE request_id = $1
                    """,
                    report.request_id
                )

                response.status_code = 200

            else:

                # Podaci događaja za RabbitMQ
                event_payload = {
                    "event": "report_created",
                    "report_id": row["id"],
                    "request_id": str(row["request_id"]),
                    "description": row["description"],
                    "latitude": row["latitude"],
                    "longitude": row["longitude"],
                    "image_url": row["image_url"]
                }

                # Spremanje događaja u outbox
                await connection.execute(
                    """
                    INSERT INTO report_outbox (
                        report_id,
                        event_payload
                    )
                    VALUES ($1, $2::jsonb)
                    """,
                    row["id"],
                    json.dumps(event_payload)
                )

    return dict(row)


@app.get("/reports")
async def get_reports():

    async with app.state.db.acquire() as connection:
        rows = await connection.fetch(
            "SELECT * FROM reports ORDER BY created_at DESC"
        )

    return [dict(row) for row in rows]


@app.get("/reports/{report_id}")
async def get_report(report_id: int):

    async with app.state.db.acquire() as connection:
        row = await connection.fetchrow(
            "SELECT * FROM reports WHERE id = $1",
            report_id
        )

    if row is None:
        raise HTTPException(
            status_code=404,
            detail="Prijava nije pronađena."
        )

    return dict(row)
