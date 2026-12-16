"""Auditoría exploratoria de cobertura horaria de los archivos históricos EIA.

Lee los archivos Raw mensuales JSONL.GZ desde data/raw/eia/historical y
compara las horas observadas con el calendario esperado de cada mes UTC.
Informa cantidad de registros, cobertura global, series completas e
incompletas y horas faltantes por serie (región e indicador).

La cobertura global considera la presencia de al menos un registro por hora.
Una serie se considera completa si su conjunto de horas coincide exactamente
con el calendario esperado. Las series totalmente ausentes no se evalúan.
El conteo de registros incluye las filas repetidas, pero los conjuntos de
horas no las cuentan más de una vez.

Ejecutar desde la raíz del repositorio. El script es de diagnóstico, no
modifica los archivos ni forma parte del DAG incremental. Si no encuentra
archivos, imprime totales en cero sin comprobar la existencia del histórico.
"""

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

    # Construir el calendario completo del mes, incluidas las horas sin datos.
    cantidad_horas = calendar.monthrange(anio, numero_mes)[1] * 24
    inicio = datetime(anio, numero_mes, 1)

    horas_esperadas = {
        (inicio + timedelta(hours=h)).strftime("%Y-%m-%dT%H")
        for h in range(cantidad_horas)
    }

    horas_globales = set()
    series = defaultdict(set)
    registros = 0

    # Leer el archivo de forma progresiva y agrupar horas únicas por serie.
    with gzip.open(archivo, "rt", encoding="utf-8") as f:
        for linea in f:
            dato = json.loads(linea)
            hora = dato["period"]
            clave = (dato["respondent"], dato["type"])

            horas_globales.add(hora)
            series[clave].add(hora)
            registros += 1

    # La igualdad de conjuntos exige coincidencia exacta con el calendario.
    completas = sum(
        horas == horas_esperadas
        for horas in series.values()
    )

    incompletas = len(series) - completas

    # Una misma hora ausente en varias series se cuenta una vez por serie.
    faltantes = sum(
        len(horas_esperadas - horas)
        for horas in series.values()
    )

    # Cobertura global: horas esperadas presentes en al menos una serie.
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
