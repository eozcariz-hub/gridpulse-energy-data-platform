import math
import time
import os

import requests
from dotenv import load_dotenv


def main() -> None:
    """Consultar un registro horario de demanda eléctrica en EIA."""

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

    # 8. Validar que no existan períodos horarios duplicados
    periodos = [registro["period"] for registro in registros]

    periodos_unicos = set(periodos)

    print("Registros recibidos:", len(periodos))
    print("Períodos únicos:", len(periodos_unicos))

    if len(periodos) == len(periodos_unicos):
        print("Validación OK: no hay períodos duplicados.")
    else:
        print("Error: existen períodos duplicados.")
  
  
    # 9. Validar que no falten períodos horarios
    fecha_consulta = params["start"][:10]

    horas_esperadas = {
        f"{fecha_consulta}T{hora:02d}"
        for hora in range(24)
    }

    horas_faltantes = horas_esperadas - periodos_unicos

    if not horas_faltantes:
        print("Validación OK: no faltan períodos horarios.")
    else:
        print("Error: faltan los siguientes períodos:")
        print(sorted(horas_faltantes))

    # 10. Validar que los valores de demanda sean numéricos y no negativos
    valores_invalidos = []

    for registro in registros:
        try:
            demanda = float(registro["value"])

            if not math.isfinite(demanda) or demanda < 0:
                valores_invalidos.append(registro["period"])

        except (ValueError, TypeError, KeyError):
            valores_invalidos.append(registro["period"])

    if not valores_invalidos:
        print("Validación OK: todos los valores de demanda son válidos.")
    else:
        print("Error: valores de demanda inválidos en:")
        print(valores_invalidos)


if __name__ == "__main__":
    main()