import os
import httpx

from dotenv import load_dotenv
from fastapi import FastAPI, HTTPException, Request
from fastapi.responses import JSONResponse

load_dotenv()

REPORT_SERVICE_URL = os.getenv(
    "REPORT_SERVICE_URL",
    "http://127.0.0.1:8001"
)

app = FastAPI(
    title="CestaPatrol - API Gateway",
    description="Ulazna točka za komunikaciju s backend servisima.",
    version="1.0.0"
)


@app.get("/")
async def home():
    return {"message": "CestaPatrol API Gateway radi."}


@app.post("/reports")
async def create_report(request: Request):
    try:
        data = await request.json()

        async with httpx.AsyncClient(timeout=3.0) as client:
            response = await client.post(
                f"{REPORT_SERVICE_URL}/reports",
                json=data
            )

        return JSONResponse(
            content=response.json(),
            status_code=response.status_code
        )

    except httpx.TimeoutException:
        raise HTTPException(
            status_code=504,
            detail="Usluga prijava nije odgovorila unutar 3 sekunde."
        )

    except httpx.RequestError:
        raise HTTPException(
            status_code=502,
            detail="Nije moguće povezati se s uslugom prijava."
        )


@app.get("/reports")
async def get_reports():
    try:
        async with httpx.AsyncClient(timeout=3.0) as client:
            response = await client.get(
                f"{REPORT_SERVICE_URL}/reports"
            )

        return JSONResponse(
            content=response.json(),
            status_code=response.status_code
        )

    except httpx.TimeoutException:
        raise HTTPException(
            status_code=504,
            detail="Usluga prijava nije odgovorila unutar 3 sekunde."
        )

    except httpx.RequestError:
        raise HTTPException(
            status_code=502,
            detail="Nije moguće povezati se s uslugom prijava."
        )


@app.get("/reports/{report_id}")
async def get_report(report_id: int):
    try:
        async with httpx.AsyncClient(timeout=3.0) as client:
            response = await client.get(
                f"{REPORT_SERVICE_URL}/reports/{report_id}"
            )

        return JSONResponse(
            content=response.json(),
            status_code=response.status_code
        )

    except httpx.TimeoutException:
        raise HTTPException(
            status_code=504,
            detail="Usluga prijava nije odgovorila unutar 3 sekunde."
        )

    except httpx.RequestError:
        raise HTTPException(
            status_code=502,
            detail="Nije moguće povezati se s uslugom prijava."
        )
