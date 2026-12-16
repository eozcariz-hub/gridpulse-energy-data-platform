"""Exploración de volumen, cobertura y calidad de datos horarios de EIA.

Script auxiliar de diagnóstico para noviembre de 2024. Consulta la API con
paginación, conserva las respuestas en memoria y presenta estadísticas en
la terminal. No escribe archivos ni bases de datos y no integra el DAG.
"""

import math
import os
import time
from collections import Counter
from datetime import datetime, timedelta

import requests
from dotenv import load_dotenv


def main() -> None:
    """Descargar y analizar los registros horarios del mes de referencia.

    Consulta la API con la credencial del entorno y páginas de hasta 5000
    registros. Evalúa duplicados de la clave de negocio, cobertura global,
    valores no numéricos o no finitos, negativos, unidades y cantidad de
    registros por combinación región-indicador. Imprime los resultados.

    La cobertura por combinación utiliza conteos, no horas únicas: no
    garantiza continuidad por serie y no detecta series totalmente ausentes.
    Los valores nulos se contabilizan como inválidos en este diagnóstico,
    a diferencia de la política de preservación del pipeline principal.

    Raises:
        ValueError: Si falta la credencial EIA_API_KEY.
        RuntimeError: Si llega una página vacía antes del total informado.
        requests.RequestException: Si falla la consulta HTTP.
    """

    load_dotenv()
    api_key = os.getenv("EIA_API_KEY")

    if not api_key:
        raise ValueError("No se encontró EIA_API_KEY en .env")

    url = "https://api.eia.gov/v2/electricity/rto/region-data/data/"

    # Período histórico de prueba: noviembre de 2024
    fecha_inicio = "2024-11-01T00"
    fecha_fin = "2024-11-30T23"

    params = {
        "api_key": api_key,
        "frequency": "hourly",
        "data[0]": "value",
        "start": fecha_inicio,
        "end": fecha_fin,
        "length": 5000,
        "offset": 0,
        "sort[0][column]": "period",
        "sort[0][direction]": "asc",
        "sort[1][column]": "respondent",
        "sort[1][direction]": "asc",
        "sort[2][column]": "type",
        "sort[2][direction]": "asc",
    }

    registros = []
    paginas = 0
    inicio = time.perf_counter()

    with requests.Session() as session:
        while True:
            print(f"Consultando offset={params['offset']}...")

            response = session.get(
                url,
                params=params,
                timeout=(10, 60),
            )
            response.raise_for_status()

            resultado = response.json()["response"]
            pagina = resultado["data"]
            total = int(resultado["total"])

            if not pagina:
                if len(registros) < total:
                    raise RuntimeError("Página vacía antes de completar la extracción.")
                break

            registros.extend(pagina)
            paginas += 1

            print(f"Recibidos: {len(registros)} / {total}")

            if len(registros) >= total:
                break
