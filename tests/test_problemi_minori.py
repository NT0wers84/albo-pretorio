"""
Test su: pulizia del markdown nei riassunti, pdf_versione sui nuovi atti
(niente doppio download), link al portale dopo la fine della pubblicazione,
testi con caratteri HTML nel sito.
"""

import json
import sys
from datetime import date, timedelta
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "scripts"))

import scraper  # noqa: E402
import genera_rss  # noqa: E402
from genera_sito import genera_html  # noqa: E402


# ── Markdown nei riassunti ────────────────────────────────────────────────────

def test_pulisci_markdown_grassetto_titoli_elenchi():
    testo = "### Sintesi\nImpegno di **€ 12.500,00** a favore di __Alfa S.r.l.__:\n- primo punto\n* secondo punto"
    assert scraper.pulisci_markdown(testo) == (
        "Sintesi\nImpegno di € 12.500,00 a favore di Alfa S.r.l.:\n• primo punto\n• secondo punto"
    )


def test_pulisci_markdown_non_tocca_testo_normale():
    testo = "Importo di € 1.000,00 - IVA inclusa. Durata 2026-2027."
    assert scraper.pulisci_markdown(testo) == testo


def test_archivio_senza_markdown():
    atti = json.loads((ROOT / "data" / "atti.json").read_text(encoding="utf-8"))
    assert not [a["numero_raw"] for a in atti if "**" in (a.get("riassunto") or "")]


# ── Nessun doppio download ────────────────────────────────────────────────────

PAGINA_ALBO = """
<table>
  <tr><th>Numero</th><th>Tipo</th><th>Oggetto</th><th>Periodo pubblicazione</th></tr>
  <tr><td>2026/9</td><td>DETERMINAZIONE</td><td>Oggetto nuovo</td>
      <td>01/12/2026 - 15/12/2026</td></tr>
</table>
"""


def test_nuovi_atti_hanno_pdf_versione_e_non_vengono_riprocessati(tmp_path, monkeypatch):
    monkeypatch.setattr(scraper, "DATA_DIR", tmp_path)
    monkeypatch.setattr(scraper, "ATTI_JSON", tmp_path / "atti.json")
    monkeypatch.setattr(scraper, "NUOVI_ATTI_JSON", tmp_path / "nuovi_atti.json")
    monkeypatch.setattr(scraper.time, "sleep", lambda *_: None)
    monkeypatch.setattr(scraper, "_init_sessione", lambda: None)
    monkeypatch.setattr(scraper, "_fetch", lambda url: PAGINA_ALBO)
    monkeypatch.setattr(scraper, "genera_riassunto", lambda atto: "Riassunto")
    monkeypatch.setattr(sys, "argv", ["scraper.py"])
    (tmp_path / "atti.json").write_text("[]", encoding="utf-8")

    elaborati = []

    def elabora(atto):
        elaborati.append(atto["numero_raw"])
        atto["id_atto"] = "determinazione-009-2026"
        return atto
    monkeypatch.setattr(scraper, "elabora_atto", elabora)

    scraper.main()  # primo giorno: l'atto è nuovo
    salvato = json.loads((tmp_path / "atti.json").read_text(encoding="utf-8"))
    assert salvato[0]["pdf_versione"] == scraper.PDF_VERSIONE_CORRENTE

    scraper.main()  # giorno dopo: nessun nuovo download
    assert elaborati == ["2026/9"]


# ── Link al portale dopo la fine della pubblicazione ─────────────────────────

def _atto(**extra):
    base = {
        "tipo": "ATTI AMMINISTRATIVI/DETERMINAZIONE",
        "tipo_norm": "determinazione",
        "numero_raw": "2026/100",
        "oggetto": "Oggetto",
        "data_inizio": date.today().isoformat(),
        "url_dettaglio": "https://portale.example/atto?p_auth=x&a=1",
        "riassunto": "Riassunto.",
        "id_atto": "determinazione-100-2026",
    }
    base.update(extra)
    return base


def test_rss_link_portale_solo_se_in_pubblicazione():
    domani = (date.today() + timedelta(days=1)).isoformat()
    ieri = (date.today() - timedelta(days=1)).isoformat()
    vivo = genera_rss.genera_item(_atto(data_fine=domani))
    scaduto = genera_rss.genera_item(_atto(data_fine=ieri))
    assert "portale.example" in vivo
    assert "portale.example" not in scaduto
    assert f"<link>{genera_rss.SITO_URL}</link>" in scaduto


def test_sito_passa_data_fine_al_browser():
    html_out = genera_html([_atto(data_fine="2026-12-15")])
    assert '"fine": "2026-12-15"' in html_out
    assert "function scaduto(a)" in html_out


# ── Caratteri HTML nei testi ──────────────────────────────────────────────────

def test_sito_testo_con_chiusura_script_non_rompe_la_pagina():
    html_out = genera_html([_atto(oggetto="Atto </script><b>x</b> & altro")])
    # Un solo </script> per blocco script: il testo dell'atto non ne aggiunge.
    assert "Atto </script>" not in html_out
    assert "Atto <\\/script>" in html_out


def test_sito_escape_nelle_schede():
    html_out = genera_html([_atto()])
    assert "function esc(s)" in html_out
    assert "${esc(a.oggetto)}" in html_out
    assert "${esc(short)}" in html_out


# ── Sintassi dello script della pagina ────────────────────────────────────────

@pytest.mark.skipif(not __import__("shutil").which("node"), reason="node non installato")
def test_script_della_pagina_e_javascript_valido(tmp_path):
    import re
    import subprocess
    html_out = genera_html([_atto(), _atto(riassunto="", oggetto="Senza riassunto")])
    script = re.search(r"<script>(.*?)</script>", html_out, re.S).group(1)
    f = tmp_path / "pagina.js"
    f.write_text(script, encoding="utf-8")
    esito = subprocess.run(["node", "--check", str(f)], capture_output=True, text=True)
    assert esito.returncode == 0, esito.stderr
