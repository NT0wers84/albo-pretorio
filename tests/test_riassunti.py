"""
Test sui riassunti mancanti: recupero dal testo archiviato in docs/testi/
(gli atti scaduti non sono più sul portale) e rispetto del limite di token
di Groq. Nessuna chiamata reale a Groq o al portale.
"""

import gzip
import json
import sys
from pathlib import Path
from types import SimpleNamespace

import pytest

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "scripts"))

import scraper  # noqa: E402

PAGINA_ALBO = """
<table>
  <tr><th>Numero</th><th>Tipo</th><th>Oggetto</th><th>Periodo pubblicazione</th></tr>
  <tr><td>2026/9</td><td>DETERMINAZIONE</td><td>Oggetto</td>
      <td>01/12/2026 - 15/12/2026</td></tr>
</table>
"""
ID_ATTO = "determinazione-9-2026"


@pytest.fixture
def ambiente(tmp_path, monkeypatch):
    """Archivio temporaneo con un solo atto, senza riassunto."""
    testi = tmp_path / "testi"
    testi.mkdir()
    monkeypatch.setattr(scraper, "DATA_DIR", tmp_path)
    monkeypatch.setattr(scraper, "ATTI_JSON", tmp_path / "atti.json")
    monkeypatch.setattr(scraper, "NUOVI_ATTI_JSON", tmp_path / "nuovi_atti.json")
    monkeypatch.setattr(scraper, "TESTI_DIR", testi)
    monkeypatch.setattr(scraper.time, "sleep", lambda *_: None)
    monkeypatch.setattr(scraper, "_init_sessione", lambda: None)
    monkeypatch.setattr(scraper, "_fetch", lambda url: PAGINA_ALBO)
    monkeypatch.setattr(scraper, "genera_riassunto", lambda a: "Riassunto di: " + a["testo_combinato"])
    monkeypatch.setattr(sys, "argv", ["scraper.py"])
    _scrivi_atto(tmp_path)
    return tmp_path


def _scrivi_atto(cartella, **extra):
    atto = {
        "numero_raw": "2026/9", "numero": "9", "anno": 2026, "tipo": "DETERMINAZIONE",
        "tipo_norm": "determinazione", "oggetto": "Oggetto", "data_inizio": "2026-12-01",
        "data_fine": "2026-12-15", "url_dettaglio": "https://esempio.test/9",
        "id_atto": ID_ATTO, "riassunto": "", "n_allegati_totali": 3,
        "pdf_versione": scraper.PDF_VERSIONE_CORRENTE, **extra,
    }
    (cartella / "atti.json").write_text(json.dumps([atto]), encoding="utf-8")


def _archivia(cartella, testo):
    with gzip.open(cartella / "testi" / f"{ID_ATTO}.txt.gz", "wt", encoding="utf-8") as f:
        f.write(testo)


def _salvato(cartella):
    return json.loads((cartella / "atti.json").read_text(encoding="utf-8"))[0]


def _portale(monkeypatch, testo):
    visite = []

    def elabora(atto):
        visite.append(atto["numero_raw"])
        atto["testo_combinato"] = testo
        return atto
    monkeypatch.setattr(scraper, "elabora_atto", elabora)
    return visite


# ── Recupero dal testo archiviato ─────────────────────────────────────────────

def test_recupero_usa_il_testo_archiviato_senza_portale(ambiente, monkeypatch):
    _archivia(ambiente, "testo archiviato")
    visite = _portale(monkeypatch, "")
    scraper.main()
    assert _salvato(ambiente)["riassunto"] == "Riassunto di: testo archiviato"
    assert _salvato(ambiente)["n_allegati_totali"] == 3
    assert visite == []


@pytest.mark.parametrize("rovinato", [False, True])
def test_recupero_va_sul_portale_se_archivio_assente_o_rovinato(ambiente, monkeypatch, rovinato):
    if rovinato:
        (ambiente / "testi" / f"{ID_ATTO}.txt.gz").write_bytes(b"non e' un gzip")
    visite = _portale(monkeypatch, "testo dal portale")
    scraper.main()
    assert visite == ["2026/9"]
    assert _salvato(ambiente)["riassunto"] == "Riassunto di: testo dal portale"


@pytest.mark.parametrize("dal_portale,atteso", [("nuovo", "nuovo"), ("", "archiviato")])
def test_versione_obsoleta_prova_prima_il_portale(ambiente, monkeypatch, dal_portale, atteso):
    _scrivi_atto(ambiente, pdf_versione=scraper.PDF_VERSIONE_CORRENTE - 1)
    _archivia(ambiente, "archiviato")
    visite = _portale(monkeypatch, dal_portale)
    scraper.main()
    assert visite == ["2026/9"]
    assert _salvato(ambiente)["riassunto"] == f"Riassunto di: {atteso}"


# ── Limite di token e risposte vuote ──────────────────────────────────────────

@pytest.fixture
def groq_finto(monkeypatch):
    """Sostituisce Groq: registra le richieste e restituisce le risposte in coda."""
    stato = SimpleNamespace(richieste=[], risposte=[])

    def create(**kw):
        stato.richieste.append(kw)
        contenuto, motivo = stato.risposte.pop(0)
        return SimpleNamespace(choices=[SimpleNamespace(
            message=SimpleNamespace(content=contenuto), finish_reason=motivo)])

    client = SimpleNamespace(chat=SimpleNamespace(completions=SimpleNamespace(create=create)))
    monkeypatch.setattr(scraper, "Groq", lambda api_key: client)
    monkeypatch.setattr(scraper.time, "sleep", lambda *_: None)
    monkeypatch.setenv("GROQ_API_KEY", "chiave-finta")
    return stato


def test_richiesta_sta_nel_limite_di_groq(groq_finto):
    groq_finto.risposte = [("Riassunto", "stop")]
    testo = "INIZIO " + "x" * 40_000 + " DECISIONE"
    scraper.genera_riassunto({"oggetto": "o" * 500, "testo_combinato": testo, "n_allegati_totali": 3})
    richiesta = groq_finto.richieste[0]
    prompt = richiesta["messages"][0]["content"]
    # 2,5 caratteri per token è il caso peggiore misurato sull'archivio
    assert len(prompt) / 2.5 + richiesta["max_tokens"] <= 8_000
    assert "INIZIO" in prompt and "DECISIONE" in prompt
    assert "parte centrale omessa" in prompt


def test_testo_corto_non_viene_accorciato():
    testo = "a" * scraper.TESTO_MAX_CHARS
    assert scraper._accorcia_testo(testo) == testo
    assert len(scraper._accorcia_testo(testo + "b")) == scraper.TESTO_MAX_CHARS


def test_risposta_vuota_viene_ritentata(groq_finto):
    groq_finto.risposte = [("", "length"), ("Riassunto", "stop")]
    assert scraper.genera_riassunto({"testo_combinato": "testo"}) == "Riassunto"


def test_due_risposte_vuote_lasciano_il_riassunto_da_recuperare(groq_finto):
    groq_finto.risposte = [("", "length"), (None, "length")]
    assert scraper.genera_riassunto({"testo_combinato": "testo"}) == ""
    assert len(groq_finto.richieste) == 2
