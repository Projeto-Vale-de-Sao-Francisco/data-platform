import json
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "extrator"))
import extrator as ex  # noqa: E402


def test_medicao_backend_vira_payload_padrao():
    m = {"sensor_id": 1, "data_hora": "2026-10-12T22:23:59.000Z", "temperatura": 27.5, "umidade": 62.2,
         "umidade_solo": None, "sensor": {"dispositivo": {"codigo": "ESP32-TALHAO-01"}}}
    p = ex.medicao_backend_para_payload(m)
    assert p == {"device": "ESP32-TALHAO-01", "ts": "2026-10-12T22:23:59.000Z", "temperatura": 27.5, "umidade": 62.2}


def test_medicao_sem_dispositivo_usa_id_do_sensor():
    assert ex.medicao_backend_para_payload({"sensor_id": 7, "data_hora": "x"})["device"] == "SENSOR-7"


def test_feed_thingspeak_converte_texto_e_ignora_vazios():
    p = ex.feed_thingspeak_para_payload({"created_at": "2026-11-24T10:00:00Z", "field1": "31.4", "field2": ""}, "ESP32-T1")
    assert p == {"device": "ESP32-T1", "ts": "2026-11-24T10:00:00Z", "temperatura": 31.4}
    json.dumps(p)


def test_tipos_postgres_conhecidos():
    assert ex.TIPOS_PG["DOUBLE"] == "double precision" and ex.TIPOS_PG["DATE"] == "date"


def test_fonte_com_erro_http_nao_derruba_as_outras(monkeypatch):
    import io
    import urllib.error

    def falha():
        raise urllib.error.HTTPError("u", 400, "Bad Request", {}, io.BytesIO(b"-1"))

    r, erro = ex._fonte("thingspeak", falha)
    assert r == [] and erro == "thingspeak: HTTP 400"
    r, erro = ex._fonte("backend", lambda: [{"payload": "{}"}])
    assert len(r) == 1 and erro is None


def test_feed_thingspeak_le_os_cinco_campos():
    f = {"created_at": "2026-11-24T21:00:00Z", "field1": "30.1", "field2": "48", "field3": "41.5", "field4": "52000",
         "field5": "0", "field6": "ignorado"}
    assert ex.feed_thingspeak_para_payload(f, "SN-101") == {
        "device": "SN-101", "ts": "2026-11-24T21:00:00Z", "temperatura": 30.1, "umidade": 48.0, "umidade_solo": 41.5,
        "luminosidade": 52000.0, "precipitacao": 0.0}


def test_feed_thingspeak_valor_nao_numerico_vira_ausente():
    assert "temperatura" not in ex.feed_thingspeak_para_payload({"created_at": "x", "field1": "nan?"}, "SN-101")


def test_entrada_backend_usa_chave_de_servico(monkeypatch):
    chamadas = []
    monkeypatch.setenv("BACKEND_URL", "https://api.exemplo")
    monkeypatch.setenv("PIPELINE_API_KEY", " chave-teste \n")
    monkeypatch.setattr(ex, "http", lambda metodo, url, corpo=None, headers=None, **kw: chamadas.append(headers) or [])
    import datetime as dt
    assert ex._backend(dt.datetime(2026, 11, 28, tzinfo=dt.timezone.utc)) == []
    assert chamadas == [{"x-pipeline-key": "chave-teste"}]


def test_leitura_parcial_de_sonda_de_solo_nao_inventa_campos():
    m = {"sensor_id": 2, "data_hora": "2026-11-29T21:00:00.000Z", "temperatura": None, "umidade": None,
         "umidade_solo": 41.2, "luminosidade": None, "precipitacao": None,
         "sensor": {"dispositivo": {"codigo": "SN-102"}}}
    p = ex.medicao_backend_para_payload(m)
    assert p == {"device": "SN-102", "ts": "2026-11-29T21:00:00.000Z", "umidade_solo": 41.2}
    assert "temperatura" not in json.dumps(p) and "umidade\"" not in json.dumps(p)


def test_zero_e_um_valor_valido_e_nao_e_descartado():
    p = ex.medicao_backend_para_payload({"sensor_id": 1, "data_hora": "x", "precipitacao": 0.0, "temperatura": 0.0,
                                         "sensor": {"dispositivo": {"codigo": "SN-101"}}})
    assert p["precipitacao"] == 0.0 and p["temperatura"] == 0.0


def test_backend_pagina_para_tras_ate_pagina_incompleta(monkeypatch):
    import datetime as dt
    from urllib.parse import parse_qs, urlparse
    monkeypatch.setenv("BACKEND_URL", "https://api.exemplo")
    monkeypatch.delenv("PIPELINE_API_KEY", raising=False)
    monkeypatch.setattr(ex, "PAGINA_BACKEND", 3)
    base = dt.datetime(2026, 11, 30, 12, tzinfo=dt.timezone.utc)
    todas = [{"sensor_id": 1, "data_hora": (base - dt.timedelta(minutes=i)).isoformat().replace("+00:00", "Z"),
              "temperatura": 30.0, "sensor": {"dispositivo": {"codigo": "SN-101"}}} for i in range(7)]
    consultas = []

    def falso_http(metodo, url, corpo=None, headers=None, **kw):
        q = parse_qs(urlparse(url).query)
        consultas.append(q)
        fim = dt.datetime.fromisoformat(q["dataFim"][0]) if "dataFim" in q else None
        sel = [m for m in todas if fim is None or dt.datetime.fromisoformat(m["data_hora"].replace("Z", "+00:00")) <= fim]
        return sel[: int(q["limit"][0])]

    monkeypatch.setattr(ex, "http", falso_http)
    linhas = ex._backend(base)
    assert len(linhas) == 7 and len(consultas) == 3
    assert len({json.loads(l["payload"])["ts"] for l in linhas}) == 7


def test_janela_do_backend_pode_ser_ampliada(monkeypatch):
    import datetime as dt
    from urllib.parse import parse_qs, urlparse
    monkeypatch.setenv("BACKEND_URL", "https://api.exemplo")
    monkeypatch.setenv("JANELA_BACKEND_HORAS", "768")
    urls = []
    monkeypatch.setattr(ex, "http", lambda m, url, corpo=None, headers=None, **kw: urls.append(url) or [])
    agora = dt.datetime(2026, 12, 1, 22, tzinfo=dt.timezone.utc)
    ex._backend(agora)
    inicio = dt.datetime.fromisoformat(parse_qs(urlparse(urls[0]).query)["dataInicio"][0])
    assert agora - inicio == dt.timedelta(hours=768)
