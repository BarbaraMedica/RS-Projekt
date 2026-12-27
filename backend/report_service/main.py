
import os
from uuid import UUID
from contextlib import asynccontextmanager

import asyncpg
from dotenv import load_dotenv
from fastapi import FastAPI, HTTPException, Response
from pydantic import BaseModel, Field

load_dotenv()

DATABASE_URL = os.getenv("DATABASE_URL")

@asynccontextmanager
async def lifespan(app: FastAPI):
    app.state.db = await asyncpg.create_pool(DATABASE_URL)

    async with app.state.db.acquire() as connection:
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

    yield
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
        raise HTTPException(status_code=404, detail="Prijava nije pronađena.")

    return dict(row)