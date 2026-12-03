from pathlib import Path

import pytest

from infra.ira_demo import NOMBRES, generar, validar


def test_fixtures_sinteticos_reproducibles(tmp_path):
    generar(tmp_path)
    repo = Path(__file__).resolve().parents[1]
    for nombre in NOMBRES:
        assert (tmp_path / nombre).read_bytes() == (repo / "demo" / "fixtures" / nombre).read_bytes()
    claves_ensayo, total_ensayo = validar(tmp_path / NOMBRES[0])
    claves_demo, total_demo = validar(tmp_path / NOMBRES[1])
    assert claves_ensayo == claves_demo
    assert len(claves_demo) == 192
    assert {k[1] for k in claves_demo} == {2021, 2022, 2023, 2024}
    assert total_demo - total_ensayo == 864


def test_rechaza_clave_duplicada_y_procedencia_incompatible(tmp_path):
    generar(tmp_path)
    ruta = tmp_path / NOMBRES[0]
    texto = ruta.read_text(encoding="utf-8")
    ruta.write_text(texto + texto.splitlines()[1] + "\n", encoding="utf-8")
    with pytest.raises(ValueError, match="claves únicas"):
        validar(ruta)

    ruta.write_text(texto.replace("DEMO_SINTETICA", "OFICIAL"), encoding="utf-8")
    with pytest.raises(ValueError, match="sintético"):
        validar(ruta)
