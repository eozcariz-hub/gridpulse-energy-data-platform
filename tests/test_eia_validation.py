import pytest

from src.ingestion.eia_extractor import validar_registro

def test_registro_valido():
    """Comprobar que se acepta un registro válido."""

    registro = {
        "period": "2026-11-10T12",
        "respondent": "ERCO",
        "type": "D",
        "value": "52503",
        "value-units": "megawatthours",
    }

    clave = ("2026-11-10T12", "ERCO", "D")
    claves = set()

    resultado = validar_registro(
        registro,
        clave,
        claves,
        "2026-11-10T00",
        "2026-11-10T23",
    )


    assert resultado == 52503.0


def test_valor_nulo():
    """Comprobar que se conserva un valor nulo."""

    registro = {
        "period": "2026-11-10T12",
        "respondent": "ERCO",
        "type": "D",
        "value": None,
        "value-units": "megawatthours",
    }

    clave = ("2026-11-10T12", "ERCO", "D")
    claves = set()

    resultado = validar_registro(
        registro,
        clave,
        claves,
        "2026-11-10T00",
        "2026-11-10T23",
    )

    assert resultado is None


def test_registro_duplicado():
    """Comprobar que se rechaza una clave duplicada."""

    registro = {
        "period": "2026-11-10T12",
        "respondent": "ERCO",
        "type": "D",
        "value": "52503",
        "value-units": "megawatthours",
    }

    clave = ("2026-11-10T12", "ERCO", "D")
    claves = {clave}

    with pytest.raises(RuntimeError, match="Registro duplicado"):
        validar_registro(
            registro,
            clave,
            claves,
            "2026-11-10T00",
            "2026-11-10T23",
        )

def test_valor_no_numerico():
    """Comprobar que se rechazan valores no numéricos."""

    registro = {
        "period": "2026-11-10T12",
        "respondent": "ERCO",
        "type": "D",
        "value": "abc",
        "value-units": "megawatthours",
    }

    clave = ("2026-11-10T12", "ERCO", "D")
    claves = set()

    with pytest.raises(ValueError, match="Valor no numérico"):
        validar_registro(
            registro,
            clave,
            claves,
            "2026-11-10T00",
            "2026-11-10T23",
        )



def test_indicador_invalido():
    """Comprobar que se rechazan indicadores desconocidos."""

    registro = {
        "period": "2026-11-10T12",
        "respondent": "ERCO",
        "type": "XYZ",
        "value": "52503",
        "value-units": "megawatthours",
    }

    clave = ("2026-11-10T12", "ERCO", "XYZ")
    claves = set()

    with pytest.raises(ValueError, match="Indicador inesperado"):
        validar_registro(
            registro,
            clave,
            claves,
            "2026-11-10T00",
            "2026-11-10T23",
        )



def test_periodo_fuera_de_rango():
    """Comprobar que se rechazan fechas fuera del período."""

    registro = {
        "period": "2026-11-11T00",
        "respondent": "ERCO",
        "type": "D",
        "value": "52503",
        "value-units": "megawatthours",
    }

    clave = ("2026-11-11T00", "ERCO", "D")
    claves = set()

    with pytest.raises(ValueError, match="Registro fuera del período"):
        validar_registro(
            registro,
            clave,
            claves,
            "2026-11-10T00",
            "2026-11-10T23",
        )



def test_valor_no_finito():
    """Comprobar que se rechazan valores NaN."""

    registro = {
        "period": "2026-11-10T12",
        "respondent": "ERCO",
        "type": "D",
        "value": "NaN",
        "value-units": "megawatthours",
    }

    clave = ("2026-11-10T12", "ERCO", "D")
    claves = set()

    with pytest.raises(ValueError, match="Valor no finito"):
        validar_registro(
            registro,
            clave,
            claves,
            "2026-11-10T00",
            "2026-11-10T23",
        )



def test_campo_value_ausente():
    """Comprobar que se rechaza un registro sin value."""

    registro = {
        "period": "2026-11-10T12",
        "respondent": "ERCO",
        "type": "D",
        "value-units": "megawatthours",
    }

    clave = ("2026-11-10T12", "ERCO", "D")
    claves = set()

    with pytest.raises(ValueError, match="Falta el campo value"):
        validar_registro(
            registro,
            clave,
            claves,
            "2026-11-10T00",
            "2026-11-10T23",
        )


def test_demanda_negativa():
    """Comprobar que se rechaza una demanda negativa."""

    registro = {
        "period": "2026-11-10T12",
        "respondent": "ERCO",
        "type": "D",
        "value": "-100",
        "value-units": "megawatthours",
    }

    clave = ("2026-11-10T12", "ERCO", "D")
    claves = set()

    with pytest.raises(ValueError, match="Demanda negativa"):
        validar_registro(
            registro,
            clave,
            claves,
            "2026-11-10T00",
            "2026-11-10T23",
        )



def test_intercambio_negativo_permitido():
    """Comprobar que TI permite valores negativos."""

    registro = {
        "period": "2026-11-10T12",
        "respondent": "ERCO",
        "type": "TI",
        "value": "-100",
        "value-units": "megawatthours",
    }

    clave = ("2026-11-10T12", "ERCO", "TI")
    claves = set()

    resultado = validar_registro(
        registro,
        clave,
        claves,
        "2026-11-10T00",
        "2026-11-10T23",
    )

    assert resultado == -100.0
