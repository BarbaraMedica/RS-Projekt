
import os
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

    # Povezivanje s RabbitMQ-om
    app.state.rabbitmq_connection = await aio_pika.connect_robust(
        RABBITMQ_URL
    )

    app.state.rabbitmq_channel = (
        await app.state.rabbitmq_connection.channel()
    )

    # Kreiranje trajnog reda poruka
    app.state.report_queue = (
        await app.state.rabbitmq_channel.declare_queue(
            QUEUE_NAME,
            durable=True
        )
    )

    yield

    # Zatvaranje veza
    await app.state.rabbitmq_connection.close()
    await app.state.db.close()


app = FastAPI(
    title="CestaPatrol - Report Service",
    description="Usluga za zaprimanje i upravljanje prijavama problema na cestama.",
    version="1.0.0",
    lifespan=lifespan
)


class ReportCreate(BaseModel):
    request_id: UUID
    description: str = Field(min_length=5)
    latitude: float = Field(ge=-90, le=90)
    longitude: float = Field(ge=-180, le=180)
    image_url: str | None = None


@app.get("/")
async def home():
    return {"message": "CestaPatrol Report Service radi."}


@app.post("/reports", status_code=201)
async def create_report(report: ReportCreate, response: Response):

    async with app.state.db.acquire() as connection:

        async with connection.transaction():

            # Pokušaj spremanja nove prijave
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

            # Ako prijava već postoji, vraća se postojeća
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
                # Podaci događaja koji će se kasnije poslati u RabbitMQ
                event_payload = {
                    "event": "report_created",
                    "report_id": row["id"],
                    "request_id": str(row["request_id"]),
                    "description": row["description"],
                    "latitude": row["latitude"],
                    "longitude": row["longitude"],
                    "image_url": row["image_url"]
                }

                # Spremanje događaja u outbox tablicu
                await connection.execute(
                    """
                    INSERT INTO report_outbox (
                        report_id,
                        event_payload
                    )
                    VALUES ($1, $2::jsonb)
                    """,
                    row["id"],
                    __import__("json").dumps(event_payload)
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
