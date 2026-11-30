"""Etapa «1 Ingreso» del workflow: valida las entradas, trae el PDF de la rama entradas,
lo guarda en bronze con su SHA-256 y descarga la vista gold del release.

Lee REQUEST_ID, PDF_PATH y GOLD_TAG de variables de entorno (el workflow nunca interpola
las entradas dentro de los comandos). Escribe RUN_DIR en $GITHUB_ENV para los siguientes steps.
"""
import hashlib
import json
import os
import re
import shutil
import subprocess
import sys
import zipfile
from datetime import datetime, timedelta, timezone
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

from src.comun import rutas  # noqa: E402
from src.comun.run_log import carpeta_corrida, etapa  # noqa: E402

PATRON_ID = re.compile(r"^[A-Za-z0-9_-]{6,64}$")
MAX_BYTES = 10 * 1024 * 1024
LIMA = timezone(timedelta(hours=-5))


def validar_entradas(request_id: str, pdf_path: str) -> None:
    if not PATRON_ID.match(request_id or ""):
        raise SystemExit("request_id inválido")
    if pdf_path != f"inbox/{request_id}.pdf":
        raise SystemExit("pdf_path debe ser inbox/<request_id>.pdf")


def traer_pdf(pdf_path: str) -> bytes:
    subprocess.run(["git", "fetch", "--depth=1", "origin", "entradas"], check=True)
    return subprocess.run(["git", "show", f"FETCH_HEAD:{pdf_path}"], check=True, capture_output=True).stdout


def descargar_release(tag: str) -> str:
    destino = Path("release_descarga")
    destino.mkdir(exist_ok=True)
    r = subprocess.run(["gh", "release", "download", tag, "--dir", str(destino), "--clobber"])
    if r.returncode != 0:
        print(f"::warning::No se pudo descargar el release {tag}; la corrida sigue sin perfil ni modelo.")
        return "sin_release"
    raiz = Path(rutas.raiz())
    for z in destino.glob("*.zip"):
        with zipfile.ZipFile(z) as zf:
            zf.extractall(raiz)
    return tag


def main():
    request_id, pdf_path = os.environ.get("REQUEST_ID", ""), os.environ.get("PDF_PATH", "")
    validar_entradas(request_id, pdf_path)
    with etapa(request_id, "1 Ingreso") as c:
        c.entrada = 1
        contenido = traer_pdf(pdf_path)
        if not contenido.startswith(b"%PDF") or len(contenido) > MAX_BYTES:
            raise ValueError("El archivo no es un PDF válido o supera 10 MB")
        sha = hashlib.sha256(contenido).hexdigest()
        llegada = datetime.now(LIMA)
        carpeta_bronze = Path(rutas.ruta("actas", f"fecha={llegada:%Y-%m-%d}"))
        carpeta_bronze.mkdir(parents=True, exist_ok=True)
        (carpeta_bronze / f"{sha}.pdf").write_bytes(contenido)          # original, sin modificar
        run_dir = carpeta_corrida(request_id)
        shutil.copy2(carpeta_bronze / f"{sha}.pdf", run_dir / "entrada.pdf")  # copia de trabajo (no se publica)
        release = descargar_release(os.environ.get("GOLD_TAG", "gold-v1"))
        info = {"request_id": request_id, "sha256_pdf": sha, "bytes": len(contenido),
                "llegada": llegada.isoformat(timespec="seconds"),
                "bronze": f"bronze/actas/fecha={llegada:%Y-%m-%d}/{sha}.pdf", "release_gold": release}
        (run_dir / "ingreso.json").write_text(json.dumps(info, indent=2), encoding="utf-8")
        c.salida = 1
        c.detalle = f"sha256={sha[:16]}; release={release}"
    if os.environ.get("GITHUB_ENV"):
        with open(os.environ["GITHUB_ENV"], "a") as f:
            f.write(f"RUN_DIR={run_dir}\n")
    print(json.dumps(info, indent=2))


if __name__ == "__main__":
    main()
