"""Extracción y saneamiento de credenciales PostgreSQL usando únicamente stdlib."""

import re
from urllib.parse import unquote, urlsplit


_RE_URI_CREDENCIAL = re.compile(r"(postgres(?:ql)?://[^:/@\s]+:)([^@\s]+)(@)", re.IGNORECASE)
_RE_KV_PASSWORD = re.compile(r"(\b(?:password|PGPASSWORD)\s*=\s*)(?:'[^']*'|\"[^\"]*\"|\S+)", re.IGNORECASE)
_RE_KV_PASSWORD_CAPTURA = re.compile(r"\bpassword\s*=\s*(?:'([^']*)'|\"([^\"]*)\"|(\S+))", re.IGNORECASE)


def extraer_secretos_dsn(dsn: str | None) -> tuple[str, ...]:
    """Extrae posibles contraseñas presentes en un DSN URI o key=value para redacción posterior."""
    if not isinstance(dsn, str) or not dsn:
        return ()
    hallados = []
    try:
        partes = urlsplit(dsn.strip())
        if partes.password:
            hallados.append(partes.password)
            decodificada = unquote(partes.password)
            if decodificada != partes.password:
                hallados.append(decodificada)
    except ValueError:
        pass
    for coincidencia in _RE_URI_CREDENCIAL.finditer(dsn):
        cruda = coincidencia.group(2)
        hallados.append(cruda)
        decodificada = unquote(cruda)
        if decodificada != cruda:
            hallados.append(decodificada)
    for coincidencia in _RE_KV_PASSWORD_CAPTURA.finditer(dsn):
        valor = next((g for g in coincidencia.groups() if g), None)
        if valor:
            hallados.append(valor)
    # Ordenar de mayor a menor longitud evita reemplazos parciales si hay subcadenas.
    unicos = sorted({s for s in hallados if s}, key=len, reverse=True)
    return tuple(unicos)


def sanitizar_secreto(texto: str, *secretos: str | None) -> str:
    """Elimina cualquier contraseña en URIs, pares password= o valores literales conocidos."""
    limpio = str(texto)
    limpio = _RE_URI_CREDENCIAL.sub(r"\1***\3", limpio)
    limpio = _RE_KV_PASSWORD.sub(r"\1***", limpio)
    for secreto in secretos:
        if isinstance(secreto, str) and secreto:
            limpio = limpio.replace(secreto, "***")
    return limpio
