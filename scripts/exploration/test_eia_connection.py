"""Diagnóstico exploratorio de la conexión a la API de EIA.

Consulta demanda eléctrica horaria de ERCO durante una semana fija de 2023
para comprobar la comunicación, medir la latencia y observar la calidad de
la respuesta. No escribe archivos ni interviene en el pipeline principal.
Ejecutar manualmente con la configuración EIA_API_KEY disponible en el entorno.
"""

import math
import time
import os

import requests
from dotenv import load_dotenv


def main() -> None:
    """Consultar y evaluar una muestra histórica de demanda horaria.

    Carga la credencial desde el entorno, realiza una solicitud HTTP con
    límites de espera y muestra el estado de la respuesta, la duración,
    los períodos duplicados y los valores de demanda inválidos.

    La consulta abarca del 10 al 16 de noviembre de 2023, con un máximo
    de 168 registros. El control de continuidad solo evalúa las 24 horas
    del primer día, por lo que no demuestra la cobertura de toda la semana.
    Los valores nulos se contabilizan como inválidos en este diagnóstico.

    Returns:
        None: muestra los resultados en la terminal, sin persistir datos.

    Raises:
        ValueError: si falta EIA_API_KEY. Otros errores no capturados,
            como una respuesta JSON inválida, pueden propagarse.
    """

    # 1. Cargar la API key desde el archivo .env
    load_dotenv()

    api_key = os.getenv("EIA_API_KEY")

    if not api_key:
        raise ValueError("No se encontró EIA_API_KEY.")

    # 2. Definir el endpoint de EIA
    url = "https://api.eia.gov/v2/electricity/rto/region-data/data/"

    # 3. Configurar los parámetros de la consulta
    params = {
        "api_key": api_key,
        "frequency": "hourly",
        "data[0]": "value",
        "facets[respondent][]": "ERCO",
        "facets[type][]": "D",
        "start": "2023-11-10T00",
        "end": "2023-11-16T23",
        "length": 168,
    }

    # 4. Realizar la solicitud HTTP y medir su duración
    try:
        inicio = time.perf_counter()

        response = requests.get(
            url,
            params=params,
            timeout=(10, 60),
        )

        duracion = time.perf_counter() - inicio

        print(f"Tiempo de respuesta: {duracion:.2f} segundos")

    except requests.exceptions.Timeout:
        print("Error: EIA no respondió dentro del tiempo establecido.")
        return

    except requests.exceptions.ConnectionError:
        print("Error: no fue posible establecer comunicación con EIA.")
        return

    # 5. Verificar el estado HTTP
    print("Estado HTTP:", response.status_code)

    if not response.ok:
        print("La API devolvió un error. Código:", response.status_code)
        return

    # 6. Convertir la respuesta JSON
    resultado = response.json()

    # 7. Extraer los registros
    registros = resultado.get("response", {}).get("data", [])

    print("Cantidad de registros:", len(registros))
