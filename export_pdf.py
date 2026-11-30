"""Exporta un notebook ya ejecutado a PDF: nbconvert -> HTML -> Chrome headless (sin necesidad de LaTeX).

Uso:  python export_pdf.py <carpeta_proyecto> <nombre_notebook_sin_extension>
"""
import subprocess
import sys
from pathlib import Path

import nbformat
from nbconvert import HTMLExporter

ROOT = Path(__file__).resolve().parent
carpeta, nombre = sys.argv[1], sys.argv[2]
nb_path = ROOT / carpeta / f"{nombre}.ipynb"
html_path = ROOT / carpeta / f"{nombre}.html"
pdf_path = ROOT / carpeta / f"{nombre}.pdf"

nb = nbformat.read(nb_path, as_version=4)
exp = HTMLExporter(template_name="classic")
body, _ = exp.from_notebook_node(nb)

css = """
<style>
@page { size: A4; margin: 12mm; }
body { font-size: 11px; }
div.container, #notebook-container { width: 100% !important; max-width: 100% !important; box-shadow: none !important; padding: 0 !important; }
div.output_area pre, div.input_area pre, pre { white-space: pre-wrap !important; word-break: break-all; font-size: 9.5px !important; }
div.output_subarea { max-width: 100% !important; }
table { font-size: 9px; }
div.cell { page-break-inside: auto; }
.output_stderr { display: none !important; }   /* ruido de log4j/WARN de Spark */
</style>
"""
body = body.replace("</head>", css + "</head>", 1)
html_path.write_text(body, encoding="utf-8")

subprocess.run(
    ["google-chrome", "--headless=new", "--disable-gpu", "--no-pdf-header-footer",
     "--virtual-time-budget=30000", f"--print-to-pdf={pdf_path}", html_path.as_uri()],
    check=True, capture_output=True, timeout=300,
)
print("PDF:", pdf_path, f"({pdf_path.stat().st_size/1024:.0f} KB)")
