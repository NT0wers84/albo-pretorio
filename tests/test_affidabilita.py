"""
Test sui casi di guasto: una lettura incompleta o un invio fallito devono
risultare come errori, non come "nessuna novità" o "invio riuscito".
Nessuna chiamata di rete reale: portale e Telegram sono simulati.
"""

import json
import sys
from pathlib import Path

import pytest
import requests

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "scripts"))

import scraper  # noqa: E402
import publisher_telegram  # noqa: E402


PAGINA_ALBO = """
<table>
  <tr><th>Numero</th><th>Tipo</th><th>Oggetto</th><th>Periodo pubblicazione</th></tr>
  <tr><td>2026/1</td><td>DETERMINAZIONE</td><td>Oggetto uno</td><td>01/12/2026 - 15/12/2026</td></tr>
</table>
<div class="pagination pagination-centered"><a href="/pagina2">Avanti</a></div>
"""


@pytest.fixture
def archivio(tmp_path, monkeypatch):
    """Sposta data/ in una cartella temporanea e restituisce il percorso di atti.json."""
    monkeypatch.setattr(scraper, "DATA_DIR", tmp_path)
    monkeypatch.setattr(scraper, "ATTI_JSON", tmp_path / "atti.json")
    monkeypatch.setattr(scraper, "NUOVI_ATTI_JSON", tmp_path / "nuovi_atti.json")
    monkeypatch.setattr(scraper.time, "sleep", lambda *_: None)
    return tmp_path / "atti.json"


def _portale(risposte):
    """Simula _fetch: ogni chiamata consuma la risposta successiva (testo o eccezione)."""
    coda = list(risposte)

    def fetch(url):
        r = coda.pop(0)
        if isinstance(r, Exception):
            raise r
        return r
    return fetch


# ── Scraper ───────────────────────────────────────────────────────────────────

def test_errore_http_prima_pagina_fa_fallire(archivio, monkeypatch):
    monkeypatch.setattr(scraper, "_fetch", _portale([requests.ConnectionError("giù")]))
    with pytest.raises(scraper.ScansioneIncompleta):
        scraper.scrape_lista_atti()


def test_errore_http_seconda_pagina_non_restituisce_parziali(archivio, monkeypatch):
    monkeypatch.setattr(scraper, "_fetch", _portale([PAGINA_ALBO, requests.ConnectionError("giù")]))
    with pytest.raises(scraper.ScansioneIncompleta):
        scraper.scrape_lista_atti()


def test_prima_pagina_senza_tabella_fa_fallire(archivio, monkeypatch):
    monkeypatch.setattr(scraper, "_fetch", _portale(["<html>Manutenzione</html>"]))
    with pytest.raises(scraper.ScansioneIncompleta):
        scraper.scrape_lista_atti()


def test_archivio_illeggibile_non_viene_sovrascritto(archivio):
    contenuto = '<<<<<<< HEAD\n[{"numero_raw": "2026/1"}]\n=======\n[]\n>>>>>>> x\n'
    archivio.write_text(contenuto, encoding="utf-8")
    with pytest.raises(RuntimeError):
        scraper.salva_risultati([])
    assert archivio.read_text(encoding="utf-8") == contenuto


def test_main_con_portale_giu_e_archivio_valido_non_tocca_nulla(archivio, monkeypatch):
    archivio.write_text(json.dumps([{"numero_raw": "2026/1", "oggetto": "x"}]), encoding="utf-8")
    prima = archivio.read_text(encoding="utf-8")
    monkeypatch.setattr(scraper, "_init_sessione", lambda: None)
    monkeypatch.setattr(scraper, "_fetch", _portale([requests.ConnectionError("giù")]))
    monkeypatch.setattr(sys, "argv", ["scraper.py"])
    with pytest.raises(scraper.ScansioneIncompleta):
        scraper.main()
    assert archivio.read_text(encoding="utf-8") == prima
    assert not (archivio.parent / "nuovi_atti.json").exists()


def test_main_con_archivio_illeggibile_si_ferma_prima_del_portale(archivio, monkeypatch):
    archivio.write_text("<<<<<<< HEAD\n", encoding="utf-8")
    monkeypatch.setattr(scraper, "_init_sessione", lambda: None)
    chiamate = []
    monkeypatch.setattr(scraper, "_fetch", lambda url: chiamate.append(url))
    monkeypatch.setattr(sys, "argv", ["scraper.py"])
    with pytest.raises(RuntimeError):
        scraper.main()
    assert chiamate == []
    assert archivio.read_text(encoding="utf-8") == "<<<<<<< HEAD\n"


def test_salva_risultati_aggiunge_in_testa(archivio):
    archivio.write_text(json.dumps([{"numero_raw": "2026/1", "oggetto": "vecchio"}]), encoding="utf-8")
    scraper.salva_risultati([{"numero_raw": "2026/2", "oggetto": "nuovo"}])
    salvato = json.loads(archivio.read_text(encoding="utf-8"))
    assert [a["oggetto"] for a in salvato] == ["nuovo", "vecchio"]


# ── Publisher ─────────────────────────────────────────────────────────────────

class _Risposta:
    def __init__(self, data, status=200):
        self._data = data
        self.status_code = status
        self.text = json.dumps(data)

    def json(self):
        return self._data


@pytest.fixture
def nuovi_atti(tmp_path, monkeypatch):
    f = tmp_path / "nuovi_atti.json"
    f.write_text(json.dumps([
        {"numero_raw": "2026/1", "oggetto": "Uno", "tipo_norm": "determinazione"},
        {"numero_raw": "2026/2", "oggetto": "Due", "tipo_norm": "delibera"},
    ]), encoding="utf-8")
    monkeypatch.setattr(publisher_telegram, "NUOVI_ATTI_JSON", f)
    monkeypatch.setattr(publisher_telegram.time, "sleep", lambda *_: None)
    monkeypatch.setenv("TELEGRAM_BOT_TOKEN", "test")
    monkeypatch.setenv("TELEGRAM_CHANNEL_ID", "@test")
    return f


def test_telegram_esce_con_errore_se_un_invio_fallisce(nuovi_atti, monkeypatch):
    risposte = iter([
        _Risposta({"ok": True}),                                   # intro
        _Risposta({"ok": True}),                                   # atto 1
        _Risposta({"ok": False, "description": "Bad Request"}),    # atto 2, Markdown
        _Risposta({"ok": False, "description": "Bad Request"}),    # atto 2, testo semplice
    ])
    monkeypatch.setattr(publisher_telegram.requests, "post", lambda *a, **k: next(risposte))
    with pytest.raises(SystemExit) as e:
        publisher_telegram.main()
    assert e.value.code == 1


def test_telegram_riprova_dopo_429(nuovi_atti, monkeypatch):
    risposte = iter([
        _Risposta({"ok": True}),
        _Risposta({"ok": False, "error_code": 429, "parameters": {"retry_after": 3}}),
        _Risposta({"ok": True}),
        _Risposta({"ok": True}),
    ])
    monkeypatch.setattr(publisher_telegram.requests, "post", lambda *a, **k: next(risposte))
    publisher_telegram.main()  # nessun SystemExit: tutto consegnato


def test_telegram_tutto_ok_non_esce_con_errore(nuovi_atti, monkeypatch):
    monkeypatch.setattr(publisher_telegram.requests, "post", lambda *a, **k: _Risposta({"ok": True}))
    publisher_telegram.main()

