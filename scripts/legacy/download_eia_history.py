
# GridPulse - Extractor histórico Legacy.
# Primera implementación de la extracción de datos EIA.
# Descarga y valida los registros de noviembre de 2024.
# Conservado como antecedente del desarrollo del proyecto.
# Sustituido por src/ingestion/eia_extractor.py.
# No forma parte del pipeline principal ni del DAG de Airflow.
# Su ejecución puede sobrescribir archivos Raw existentes.

import gzip
import json
import math
import os
from collections import Counter
from datetime import datetime, timedelta
from pathlib import Path

import requests
from dotenv import load_dotenv


# ==================================================
# 1. CONFIGURACIÓN
# ==================================================

load_dotenv()

URL = os.getenv("EIA_API_URL")
API_KEY = os.getenv("EIA_API_KEY")

if not URL:
    raise ValueError("No se encontró EIA_API_URL en .env")

if not API_KEY:
    raise ValueError("No se encontró EIA_API_KEY en .env")

OUTPUT_DIR = Path("data/raw/eia")

START = "2024-11-01T00"
END = "2024-11-30T23"

PAGE_SIZE = 5000

# Crear la carpeta de destino si no existe
OUTPUT_DIR.mkdir(parents=True, exist_ok=True)

# Definir archivos de salida
archivo_final = OUTPUT_DIR / "eia_2024-11.jsonl.gz"
archivo_temporal = OUTPUT_DIR / "eia_2024-11.jsonl.gz.part"


# ==================================================
# 2. PARÁMETROS DE LA API
# ==================================================

params = {
    "api_key": API_KEY,
    "frequency": "hourly",
    "data[0]": "value",
    "start": START,
    "end": END,
    "length": PAGE_SIZE,
    "offset": 0,

    # Ordenamiento estable
    "sort[0][column]": "period",
    "sort[0][direction]": "asc",
    "sort[1][column]": "respondent",
    "sort[1][direction]": "asc",
    "sort[2][column]": "type",
    "sort[2][direction]": "asc",
}


# ==================================================
# 3. DESCARGA CON PAGINACIÓN
# ==================================================

print("Iniciando descarga de noviembre de 2024...")

total_descargados = 0
total_esperado = None

with requests.Session() as session:

    with gzip.open(
        archivo_temporal,
        "wt",
        encoding="utf-8"
    ) as archivo:

        while True:

            response = session.get(
                URL,
                params=params,
                timeout=(10, 60)
            )

            response.raise_for_status()

            resultado = response.json()["response"]

            pagina = resultado["data"]
            total = int(resultado["total"])

            if total_esperado is None:
                total_esperado = total

            if total != total_esperado:
                raise RuntimeError(
                    "El total informado por EIA cambió durante la descarga."
                )

            if not pagina and total_descargados < total_esperado:
                raise RuntimeError(
                    "La API devolvió una página vacía."
                )

            for registro in pagina:
                archivo.write(
                    json.dumps(
                        registro,
                        ensure_ascii=False
                    ) + "\n"
                )

            total_descargados += len(pagina)

            print(
                f"Descargados: {total_descargados:,} "
                f"/ {total_esperado:,}"
            )

            if total_descargados >= total_esperado:
                break

            params["offset"] = total_descargados


# ==================================================
# 4. VALIDACIÓN DEL ARCHIVO
# ==================================================

print("\nValidando archivo descargado...")

registros_validados = 0
claves = set()
duplicados = 0
valores_invalidos = 0

horas = set()
regiones = set()
indicadores = Counter()
unidades = Counter()
negativos = Counter()

with gzip.open(
    archivo_temporal,
    "rt",
    encoding="utf-8"
) as archivo:

    for linea in archivo:

        registro = json.loads(linea)
        registros_validados += 1

        # Clave de negocio
        clave = (
            registro["period"],
            registro["respondent"],
            registro["type"]
        )

        if clave in claves:
            duplicados += 1

        claves.add(clave)

        # Cobertura
        horas.add(registro["period"])
        regiones.add(registro["respondent"])
        indicadores[registro["type"]] += 1
        unidades[registro.get("value-units")] += 1

        # Calidad del valor numérico
        try:
            valor = float(registro["value"])

            if not math.isfinite(valor):
                valores_invalidos += 1

            elif valor < 0:
                negativos[registro["type"]] += 1

        except (TypeError, ValueError):
            valores_invalidos += 1


# ==================================================
# 5. VALIDAR COBERTURA TEMPORAL
# ==================================================

formato = "%Y-%m-%dT%H"

inicio = datetime.strptime(START, formato)
fin = datetime.strptime(END, formato)

horas_esperadas = set()

actual = inicio

while actual <= fin:
    horas_esperadas.add(actual.strftime(formato))
    actual += timedelta(hours=1)

horas_faltantes = horas_esperadas - horas
horas_inesperadas = horas - horas_esperadas


# ==================================================
# 6. COMPROBACIONES FINALES
# ==================================================

if registros_validados != total_esperado:
    raise RuntimeError(
        "La cantidad de registros guardados no coincide con EIA."
    )

if duplicados > 0:
    raise RuntimeError(
        f"Se encontraron {duplicados} claves duplicadas."
    )

if horas_faltantes or horas_inesperadas:
    raise RuntimeError(
        "La cobertura temporal global no coincide con el período solicitado."
    )

if valores_invalidos > 0:
    raise RuntimeError(
        f"Se encontraron {valores_invalidos} valores inválidos."
    )

if set(indicadores) - {"D", "DF", "NG", "TI"}:
    raise RuntimeError(
        "Se encontraron indicadores no esperados."
    )

if set(unidades) != {"megawatthours"}:
    raise RuntimeError(
        "Se encontraron unidades de medida inesperadas."
    )

# Publicar archivo definitivo
archivo_temporal.replace(archivo_final)


# ==================================================
# 7. RESULTADOS
# ==================================================

print("\n========== DESCARGA COMPLETADA ==========")

print("Período:", START, "a", END)
print("Registros guardados:", registros_validados)
print("Regiones encontradas:", len(regiones))
print("Horas encontradas:", len(horas))
print("Indicadores:", dict(indicadores))
print("Claves duplicadas:", duplicados)
print("Valores inválidos:", valores_invalidos)
print("Valores negativos:", dict(negativos))
print("Unidades:", dict(unidades))

print("\nArchivo generado:")
print(archivo_final.resolve())

print("\nValidación final: CORRECTA")
