"""Empaqueta la vista batch para publicarla como release gold-vN (la descarga la capa de velocidad).

Genera en release/:
  perfil_proveedor.zip  → gold/perfil_proveedor
  sunat.zip             → gold/sunat_servicio guardado como silver/sunat (RUC 10 seudonimizado, sin nombres)
  modelos.zip           → gold/modelos (modelos MLlib, clasificador de rubro y umbrales)
Las rutas dentro del zip son relativas a la raíz del lago, así en Actions se descomprimen en lake/.

Uso: python -m src.batch.empaquetar_gold      (después: gh release create gold-v1 release/*.zip)
"""
import shutil
import subprocess
import sys
import tempfile
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

from src.comun import rutas  # noqa: E402

# paquete → [(tabla de origen, tabla cuya ruta relativa se usa dentro del zip)]
# sunat.zip lleva gold/sunat_servicio (sin nombres) en la ruta de silver/sunat, que es la que lee Actions.
PAQUETES = {"perfil_proveedor": [("perfil_proveedor", "perfil_proveedor")],
            "sunat": [("sunat_servicio", "sunat")],
            "modelos": [("modelos", "modelos")]}


def traer(tabla: str, destino: Path, como: str | None = None) -> bool:
    origen = rutas.ruta(tabla)
    relativo = rutas.cargar_config()["tablas"][como or tabla]
    local = destino / relativo
    local.parent.mkdir(parents=True, exist_ok=True)
    if rutas.es_remoto(origen):
        r = subprocess.run(["hdfs", "dfs", "-get", origen, str(local)])
        return r.returncode == 0
    if not Path(origen).exists():
        return False
    shutil.copytree(origen, local)
    return True


def main():
    salida = rutas.ruta_local("release")
    salida.mkdir(parents=True, exist_ok=True)
    for nombre, tablas in PAQUETES.items():
        with tempfile.TemporaryDirectory() as tmp:
            tmp = Path(tmp)
            ok = [t for t, como in tablas if traer(t, tmp, como)]
            if not ok:
                print(f"Se omite {nombre}.zip: no existe todavía.")
                continue
            for crc in tmp.rglob("*.crc"):
                crc.unlink()
            archivo = shutil.make_archive(str(salida / nombre), "zip", root_dir=tmp)
            print(f"{archivo}  {Path(archivo).stat().st_size / 1_000_000:.1f} MB")


if __name__ == "__main__":
    main()
