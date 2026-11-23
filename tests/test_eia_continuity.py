
import pytest
from src.quality.eia_continuity import detectar_horas_faltantes


def test_detectar_hora_faltante():
    """Comprobar que se detecta una hora ausente."""

    registros = [
        {"period": "2026-11-10T00", "respondent": "ERCO", "type": "D"},
        {"period": "2026-11-10T02", "respondent": "ERCO", "type": "D"},
    ]

    resultado = detectar_horas_faltantes(
        registros,
        "2026-11-10T00",
        "2026-11-10T02",
    )

    assert resultado == {
        ("ERCO", "D"): ["2026-11-10T01"]
    }



def test_continuidad_por_serie():
    """Comprobar la continuidad de cada serie por separado."""

    registros = [
        {"period": "2026-11-10T00", "respondent": "ERCO", "type": "D"},
        {"period": "2026-11-10T02", "respondent": "ERCO", "type": "D"},
        {"period": "2026-11-10T00", "respondent": "ERCO", "type": "DF"},
        {"period": "2026-11-10T01", "respondent": "ERCO", "type": "DF"},
    ]

    resultado = detectar_horas_faltantes(
        registros,
        "2026-11-10T00",
        "2026-11-10T02",
    )

    assert resultado == {
        ("ERCO", "D"): ["2026-11-10T01"],
        ("ERCO", "DF"): ["2026-11-10T02"],
    }



def test_serie_completa():
    """Comprobar que una serie completa no tiene faltantes."""

    registros = [
        {"period": "2026-11-10T00", "respondent": "ERCO", "type": "D"},
        {"period": "2026-11-10T01", "respondent": "ERCO", "type": "D"},
        {"period": "2026-11-10T02", "respondent": "ERCO", "type": "D"},
    ]

    resultado = detectar_horas_faltantes(
        registros,
        "2026-11-10T00",
        "2026-11-10T02",
    )

    assert resultado == {}


def test_periodo_invalido():
    """Comprobar que se rechaza un período invertido."""

    registros = []

    with pytest.raises(
        ValueError,
        match="El período final es anterior al inicial",
    ):
        detectar_horas_faltantes(
            registros,
            "2026-11-10T03",
            "2026-11-10T00",
        )



def test_valor_nulo_no_es_hora_faltante():
    """Comprobar que un valor nulo no implica una hora ausente."""

    registros = [
        {
            "period": "2026-11-10T00",
            "respondent": "ERCO",
            "type": "D",
            "value": "52503",
        },
        {
            "period": "2026-11-10T01",
            "respondent": "ERCO",
            "type": "D",
            "value": None,
        },
        {
            "period": "2026-11-10T02",
            "respondent": "ERCO",
            "type": "D",
            "value": "53000",
        },
    ]

    resultado = detectar_horas_faltantes(
        registros,
        "2026-11-10T00",
        "2026-11-10T02",
    )

    assert resultado == {}
