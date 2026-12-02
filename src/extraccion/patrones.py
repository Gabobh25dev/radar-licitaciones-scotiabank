"""Expresiones regulares del acta de otorgamiento de la buena pro.

Están en un solo lugar para ajustarlas con actas reales del SEACE: si un campo no se
extrae bien, se corrige o se agrega una alternativa en la lista de ese campo. Se prueba
cada patrón en orden y gana el primero que encuentra algo.
Todas se aplican sobre el texto normalizado (espacios simples, sin saltos de página).
"""
import re

FLAGS = re.IGNORECASE | re.MULTILINE | re.DOTALL   # DOTALL: «.» cruza saltos de línea en las ventanas acotadas

PATRONES = {
    "nomenclatura": [
        r"nomenclatura\s*(?:del\s+procedimiento)?\s*[:\-]\s*(?P<v>[A-Z0-9][A-Z0-9\-/\.]{5,60})",
        r"\b(?P<v>(?:AS|LP|CP|SIE|SM|CD|ADS|AMC|SCI|CPI|LPI)-[A-Z0-9\-/\.]{4,60})",
    ],
    "entidad": [
        r"^[ \t]*(?P<v>UNIDAD[ \t]+DE[ \t]+GESTI[ÓO]N[ \t]+EDUCATIVA[ \t]+LOCAL[ \t]+[^\n]{2,100})[ \t]*$",
        r"entidad\s*(?:contratante|convocante)?\s*[:\-]\s*(?P<v>[^\n]{5,150}?)(?:\s{2,}|\n|$)",
        r"(?P<v>(?:MUNICIPALIDAD|GOBIERNO REGIONAL|UNIVERSIDAD|HOSPITAL|PROGRAMA|PROYECTO ESPECIAL|SEGURO SOCIAL|MINISTERIO)[^\n]{3,120}?)(?:\s{2,}|\n|$)",
    ],
    "item": [
        r"[íi]tem\s*(?:n[°ºo\.]*)?\s*[:\-]?\s*(?P<v>\d{1,4})",
    ],
    "ruc_ganador": [
        r"(?:postor\s+ganador|adjudicad[oa]\s+a|otorga(?:r)?\s+la\s+buena\s+pro\s+a)[^\n]{0,200}?r\.?\s*u\.?\s*c\.?\s*(?:n[°ºo\.]*)?\s*[:\-]?\s*(?P<v>\d{11})",
        # antes del respaldo genérico: el primer RUC después de «buena pro» (la cabecera suele traer el RUC de la entidad)
        r"buena\s+pro.{0,600}?(?<!\d)(?P<v>(?:10|15|16|17|20)\d{9})(?!\d)",
        r"r\.?\s*u\.?\s*c\.?\s*(?:n[°ºo\.]*)?\s*[:\-]?\s*(?P<v>\d{11})",
    ],
    "razon_social": [
        r"otorgar\s+la\s+buena\s+pro.{0,1500}?\bal\s+postor\s+(?P<v>[^\n]{3,150}?)\s*,?\s+con\s+r\.?\s*u\.?\s*c\.?\s*(?:n[°ºo\.]*)?\s*[:\-]?\s*\d{11}",
        r"(?:postor\s+ganador|adjudicad[oa]\s+a|otorga(?:r)?\s+la\s+buena\s+pro\s+a)(?:\s+el\s+postor)?\s*[:\-]?\s*(?P<v>[^\n]{3,150}?)\s*(?:,|con\s+)?\s*r\.?\s*u\.?\s*c",
        r"(?:raz[óo]n\s+social|postor)\s*[:\-]\s*(?P<v>[^\n]{3,150}?)(?:\s{2,}|\n|$)",
    ],
    "monto": [
        r"monto\s+(?:adjudicado|total\s+adjudicado|ofertado)\s*[:\-]?\s*(?P<moneda>S/\.?|US\$|\$)?\s*(?P<v>[\d][\d\s.,]*\d)",
        # antes del respaldo genérico: el primer importe después de «buena pro» (antes suele ir el valor estimado)
        r"buena\s+pro.{0,600}?(?P<moneda>S/\.?|US\$)\s*(?P<v>[\d][\d\s.,]*\d)",
        r"(?P<moneda>S/\.?|US\$)\s*(?P<v>[\d][\d\s.,]*\d)",
    ],
    "fecha_buena_pro": [
        r"(?:d[ií]a|fecha(?:\s+de\s+otorgamiento)?)\s*:?\s*(?P<v>\d{1,2}\s+de\s+[a-záéíóú]+\s+del?\s+\d{4})",
        r"fecha\s+(?:de\s+(?:otorgamiento|la\s+buena\s+pro|adjudicaci[óo]n))\s*[:\-]?\s*(?P<v>\d{1,2}[/\-]\d{1,2}[/\-]\d{4})",
        r"(?P<v>\d{1,2}[/\-]\d{1,2}[/\-]\d{4})",
    ],
    "descripcion": [
        r"\bobjeto\s+de\s+convocatoria\s+es\s+(?:la\s+|el\s+)?(?P<v>.{5,1000}?)(?=,\s*a\s+efectos\b)",
        r"(?:descripci[óo]n\s+del\s+objeto|objeto\s+de\s+la\s+contrataci[óo]n|objeto\s+del\s+procedimiento)\s*[:\-]\s*(?P<v>[^\n]{5,400}?)(?:\s{2,}|\n|$)",
        r"(?:contrataci[óo]n\s+de(?:l)?|adquisici[óo]n\s+de)\s+(?P<v>[^\n]{5,400}?)(?:\s{2,}|\n|$)",
    ],
}

COMPILADOS = {campo: [re.compile(p, FLAGS) for p in lista] for campo, lista in PATRONES.items()}
