


import math
import os
import time
from collections import Counter
from datetime import datetime, timedelta

import requests
from dotenv import load_dotenv


def main() -> None:
    """Evaluar volumen, cobertura y calidad de un mes de datos EIA."""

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

            params["offset"] += len(pagina)

    duracion = time.perf_counter() - inicio

    # 1. Validación de claves únicas
    claves = [
        (r["period"], r["respondent"], r["type"])
        for r in registros
    ]

    duplicados = len(claves) - len(set(claves))

    # 2. Validación de cobertura temporal global
    formato = "%Y-%m-%dT%H"

    inicio_dt = datetime.strptime(fecha_inicio, formato)
    fin_dt = datetime.strptime(fecha_fin, formato)

    horas_esperadas = set()
    actual = inicio_dt

    while actual <= fin_dt:
        horas_esperadas.add(actual.strftime(formato))
        actual += timedelta(hours=1)

    horas_reales = {r["period"] for r in registros}

    horas_faltantes = horas_esperadas - horas_reales
    horas_inesperadas = horas_reales - horas_esperadas

    # 3. Validación de valores numéricos
    invalidos = 0
    negativos = Counter()
    unidades = Counter()

    for registro in registros:
        valor_original = registro.get("value")
        indicador = registro.get("type")
        unidades[registro.get("value-units")] += 1

        try:
            valor = float(valor_original)

            if not math.isfinite(valor):
                invalidos += 1
                continue

            if valor < 0:
                negativos[indicador] += 1

        except (TypeError, ValueError):
            invalidos += 1

    # 4. Cobertura por región e indicador
    cobertura = Counter(
        (r["respondent"], r["type"])
        for r in registros
    )

    incompletas = {
        clave: cantidad
        for clave, cantidad in cobertura.items()
        if cantidad < len(horas_esperadas)
    }

    regiones = {r["respondent"] for r in registros}
    indicadores = {r["type"] for r in registros}
    conteo = Counter(r["type"] for r in registros)

    # 5. Reporte final
    print("\n========== RESULTADOS ==========")
    print("Período:", fecha_inicio, "a", fecha_fin)
    print("Registros totales:", len(registros))
    print("Páginas descargadas:", paginas)
    print("Regiones encontradas:", len(regiones))
    print("Indicadores:", sorted(indicadores))
    print("Claves duplicadas:", duplicados)
    print(f"Tiempo total: {duracion:.2f} segundos")

    print("\n========== COBERTURA TEMPORAL ==========")
    print("Horas esperadas:", len(horas_esperadas))
    print("Horas encontradas:", len(horas_reales))
    print("Horas globales faltantes:", len(horas_faltantes))
    print("Horas fuera del período:", len(horas_inesperadas))

    print("\n========== CALIDAD DE DATOS ==========")
    print("Valores inválidos:", invalidos)
    print("Unidades encontradas:", dict(unidades))
    print("Valores negativos por indicador:", dict(negativos))

    print("\n========== REGISTROS POR INDICADOR ==========")
    for indicador, cantidad in sorted(conteo.items()):
        print(f"{indicador}: {cantidad}")

    print("\n========== COBERTURA POR COMBINACIÓN ==========")
    print("Combinaciones región-indicador:", len(cobertura))
    print("Combinaciones con menos de 720 registros:", len(incompletas))

    print("\nPrimeras 10 combinaciones incompletas:")
    for clave, cantidad in list(sorted(incompletas.items()))[:10]:
        print(f"{clave[0]} / {clave[1]}: {cantidad} horas")


if __name__ == "__main__":
    main()
