
import gzip
import json
import calendar
from collections import defaultdict
from datetime import datetime, timedelta
from pathlib import Path

carpeta = Path("data/raw/eia/historical")
archivos = sorted(carpeta.glob("eia_????-??.jsonl.gz"))

total_registros = 0
total_incompletas = 0

print("MES | REGISTROS | HORAS | SERIES COMPLETAS | INCOMPLETAS | HORAS FALTANTES")

for archivo in archivos:
    mes = archivo.name[4:11]
    anio, numero_mes = map(int, mes.split("-"))

    cantidad_horas = calendar.monthrange(anio, numero_mes)[1] * 24
    inicio = datetime(anio, numero_mes, 1)

    horas_esperadas = {
        (inicio + timedelta(hours=h)).strftime("%Y-%m-%dT%H")
        for h in range(cantidad_horas)
    }

    horas_globales = set()
    series = defaultdict(set)
    registros = 0

    with gzip.open(archivo, "rt", encoding="utf-8") as f:
        for linea in f:
            dato = json.loads(linea)
            hora = dato["period"]
            clave = (dato["respondent"], dato["type"])

            horas_globales.add(hora)
            series[clave].add(hora)
            registros += 1

    completas = sum(
        horas == horas_esperadas
        for horas in series.values()
    )

    incompletas = len(series) - completas

    faltantes = sum(
        len(horas_esperadas - horas)
        for horas in series.values()
    )

    cobertura_global = len(horas_globales & horas_esperadas)

    total_registros += registros
    total_incompletas += incompletas

    print(
        f"{mes} | {registros} | "
        f"{cobertura_global}/{cantidad_horas} | "
        f"{completas} | {incompletas} | {faltantes}"
    )

print()
print("Archivos analizados:", len(archivos))
print("Total registros:", total_registros)
print("Series-mes incompletas:", total_incompletas)
