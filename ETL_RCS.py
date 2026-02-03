import os
import csv
import re
import time
import json
import logging
from collections import defaultdict

import pyodbc


"""
O que faz:
- Lê um CSV de RCS (colunas: numero / status, por padrão).
- Normaliza telefone para (DDD, Numero).
- Agrega múltiplos status por telefone e aplica prioridade:
    RESPONDIDO -> R
    LIDO       -> L
    ENTREGUE   -> E
    (outros)   -> F
- Atualiza dbo.Telefone:
    Rcs = 1
    RcsStatus = (R/L/E/F)

Variáveis de ambiente esperadas:

# CSV
RCS_CSV_PATH                 (obrigatória)  Ex.: data/rcs/Geral.csv
RCS_CSV_DELIMITER            (opcional, padrão: ;)
RCS_CSV_COL_NUMERO           (opcional, padrão: numero)
RCS_CSV_COL_STATUS           (opcional, padrão: status)

# SQL Server (BD_INTERNO)
BD_INTERNO_DRIVER            (opcional, padrão: ODBC Driver 18 for SQL Server)
BD_INTERNO_SERVER            (obrigatória)
BD_INTERNO_DATABASE          (obrigatória)
BD_INTERNO_USER              (obrigatória)
BD_INTERNO_PASSWORD          (obrigatória)
BD_INTERNO_TRUST_SERVER_CERTIFICATE (opcional, padrão: yes)

# Execução / performance
SQL_QUERY_TIMEOUT_SECONDS    (opcional, padrão: 300)
COMMIT_LOTE                  (opcional, padrão: 5000)  (commit em lotes no UPDATE)
"""


# ======================================================
# UTILITÁRIOS: .env (opcional) + leitura segura de env
# ======================================================

def _load_dotenv(dotenv_path: str = ".env") -> None:
    """
    Carrega variáveis de um .env simples (KEY=VALUE) se existir.
    Não utiliza dependência externa (python-dotenv).
    """
    if not os.path.exists(dotenv_path):
        return
    try:
        with open(dotenv_path, "r", encoding="utf-8") as f:
            for raw in f:
                line = raw.strip()
                if not line or line.startswith("#") or "=" not in line:
                    continue
                k, v = line.split("=", 1)
                k = k.strip()
                v = v.strip().strip('"').strip("'")
                os.environ.setdefault(k, v)
    except Exception:
        return


_load_dotenv()


def _env_required(name: str) -> str:
    v = os.getenv(name)
    if v is None or str(v).strip() == "":
        raise RuntimeError(f"Variável de ambiente obrigatória não definida: {name}")
    return str(v)


def _env_int(name: str, default: int) -> int:
    v = os.getenv(name)
    if v is None or str(v).strip() == "":
        return int(default)
    return int(str(v).strip())


def _env_str(name: str, default: str) -> str:
    v = os.getenv(name)
    if v is None or str(v).strip() == "":
        return default
    return str(v)


# ======================================================
# LOGGING ESTRUTURADO (JSON) + MÁSCARAS
# ======================================================

class JSONFormatter(logging.Formatter):
    def format(self, record):
        payload = {
            "level": record.levelname,
            "message": record.getMessage(),
            "logger": record.name,
        }
        if hasattr(record, "extra") and isinstance(record.extra, dict):
            payload.update(record.extra)
        return json.dumps(payload, ensure_ascii=False)


logger = logging.getLogger("etl_rcs")
logger.setLevel(logging.INFO)
handler = logging.StreamHandler()
handler.setFormatter(JSONFormatter())
logger.handlers.clear()
logger.addHandler(handler)


def log_info(msg: str, **extra):
    logger.info(msg, extra={"extra": extra})


def log_warn(msg: str, **extra):
    logger.warning(msg, extra={"extra": extra})


def log_error(msg: str, **extra):
    logger.error(msg, extra={"extra": extra})


def _only_digits(v) -> str:
    if v is None:
        return ""
    s = str(v)
    return "".join(ch for ch in s if ch.isdigit())


def mask_phone(ddd: str | None, numero: str | None) -> str:
    d = _only_digits(ddd)
    n = _only_digits(numero)
    if not d and not n:
        return ""
    last4 = n[-4:] if len(n) >= 4 else n
    return f"({d})*****{last4}" if d else f"*****{last4}"


def mask_host(host: str) -> str:
    """
    Mascara IP/host para evitar expor rede no log.
    Ex.: 172.16.4.135,1433 -> 172.16.4.xxx:1433
    """
    if not host:
        return ""
    s = str(host)
    parts = s.split(",")
    addr = parts[0].strip()
    port = parts[1].strip() if len(parts) > 1 else ""
    octets = addr.split(".")
    if len(octets) == 4 and all(o.isdigit() for o in octets):
        addr = ".".join(octets[:3] + ["xxx"])
    if port:
        return f"{addr}:{port}"
    return addr


# ======================================================
# CONFIG (ENV)
# ======================================================

RCS_CSV_PATH = _env_required("RCS_CSV_PATH")
RCS_CSV_DELIMITER = _env_str("RCS_CSV_DELIMITER", ";")
CSV_COL_NUMERO = _env_str("RCS_CSV_COL_NUMERO", "numero")
CSV_COL_STATUS = _env_str("RCS_CSV_COL_STATUS", "status")

SQL_QUERY_TIMEOUT = _env_int("SQL_QUERY_TIMEOUT_SECONDS", 300)
COMMIT_LOTE = _env_int("COMMIT_LOTE", 5000)


def build_bd_interno_config() -> dict:
    return {
        "driver": os.getenv("BD_INTERNO_DRIVER", "ODBC Driver 18 for SQL Server"),
        "server": _env_required("BD_INTERNO_SERVER"),
        "database": _env_required("BD_INTERNO_DATABASE"),
        "user": _env_required("BD_INTERNO_USER"),
        "password": _env_required("BD_INTERNO_PASSWORD"),
        "trust_server_certificate": os.getenv("BD_INTERNO_TRUST_SERVER_CERTIFICATE", "yes"),
    }


def _conn_str(cfg: dict) -> str:
    return (
        f"DRIVER={{{cfg['driver']}}};"
        f"SERVER={cfg['server']};"
        f"DATABASE={cfg['database']};"
        f"UID={cfg['user']};"
        f"PWD={cfg['password']};"
        f"Encrypt=yes;"
        f"TrustServerCertificate={cfg.get('trust_server_certificate', 'yes')};"
        f"Connection Timeout=30;"
    )


def get_bd_interno_connection():
    cfg = build_bd_interno_config()
    conn = pyodbc.connect(_conn_str(cfg))
    conn.autocommit = False
    cur = conn.cursor()
    try:
        cur.timeout = SQL_QUERY_TIMEOUT
    except Exception:
        pass
    log_info(
        "Conexão SQL Server OK",
        tag="BD_INTERNO",
        server=mask_host(cfg["server"]),
        database=cfg["database"],
    )
    cur.close()
    return conn


# ======================================================
# FUNÇÕES AUXILIARES
# ======================================================

def localizar_coluna(row_dict, nome_logico: str):
    """
    Busca uma coluna no DictReader por nome (case-insensitive).
    """
    alvo = nome_logico.strip().lower()
    for k in row_dict.keys():
        if k is None:
            continue
        if k.strip().lower() == alvo:
            return row_dict[k]
    return None


def normalizar_numero_bruto(num_raw: str):
    """
    - Recebe o campo 'numero' do CSV (pode estar em notação científica, com 55 etc)
    - Mantém somente dígitos
    - Remove prefixo 55 (Brasil) se existir
    - Separa em DDD (2) + Número (últimos 9 dígitos)
    - Retorna (ddd, numero) ou (None, None) se não conseguir.
    """
    if num_raw is None:
        return None, None

    s = str(num_raw).strip()
    digits = re.sub(r"\D", "", s)

    if not digits:
        return None, None

    if digits.startswith("55") and len(digits) > 11:
        digits = digits[2:]

    if len(digits) < 10:
        return None, None

    numero = digits[-9:]
    ddd = digits[-11:-9] if len(digits) >= 11 else digits[:2]

    if len(ddd) != 2 or len(numero) != 9:
        return None, None

    return ddd, numero


def normalizar_status(raw_status: str) -> str:
    if raw_status is None:
        return ""
    return str(raw_status).strip().upper()


def decidir_rcs_status(codigos_status: set[str]) -> str:
    """
    Prioridade:
    - RESPONDIDO -> R
    - LIDO -> L
    - ENTREGUE -> E
    - Senão -> F
    """
    if "RESPONDIDO" in codigos_status:
        return "R"
    if "LIDO" in codigos_status:
        return "L"
    if "ENTREGUE" in codigos_status:
        return "E"
    return "F"


# ======================================================
# LEITURA DO CSV E AGREGAÇÃO
# ======================================================

def carregar_status_rcs_do_csv(caminho_csv: str):
    """
    Lê o CSV completo e monta um dicionário:
    chave = (ddd, numero)
    valor = set de status (strings normalizadas)
    """
    mapa_status: dict[tuple[str, str], set[str]] = defaultdict(set)
    total_linhas = 0
    total_com_numero = 0

    f = None
    for encoding in ("utf-8-sig", "latin-1"):
        try:
            f = open(caminho_csv, "r", encoding=encoding, newline="")
            log_info("CSV aberto", arquivo=os.path.basename(caminho_csv), encoding=encoding)
            break
        except Exception as e:
            log_warn("Falha ao abrir CSV com encoding; tentando próximo", encoding=encoding, erro=str(e))

    if f is None:
        raise RuntimeError("Não foi possível abrir o arquivo CSV em utf-8-sig nem latin-1.")

    with f:
        reader = csv.DictReader(f, delimiter=RCS_CSV_DELIMITER)

        for row in reader:
            total_linhas += 1
            raw_numero = localizar_coluna(row, CSV_COL_NUMERO)
            raw_status = localizar_coluna(row, CSV_COL_STATUS)

            if not raw_numero:
                continue

            ddd, numero = normalizar_numero_bruto(raw_numero)
            if not ddd or not numero:
                continue

            total_com_numero += 1

            status_norm = normalizar_status(raw_status)
            if status_norm:
                mapa_status[(ddd, numero)].add(status_norm)

    log_info(
        "CSV processado",
        linhas_lidas=total_linhas,
        linhas_numero_valido=total_com_numero,
        telefones_distintos=len(mapa_status),
    )
    return mapa_status


# ======================================================
# ATUALIZAÇÃO NA TABELA TELEFONE
# ======================================================

def atualizar_telefone_rcs(conn, mapa_status):
    """
    Para cada (ddd, numero) encontrado no CSV:
      - Rcs = 1
      - RcsStatus = (R, L, E ou F) conforme a prioridade
    """
    cursor = conn.cursor()
    cursor.fast_executemany = True
    try:
        cursor.timeout = SQL_QUERY_TIMEOUT
    except Exception:
        pass

    sql_update = """
        UPDATE dbo.Telefone
           SET Rcs = 1,
               RcsStatus = ?
         WHERE Ddd = ?
           AND Numero = ?
    """

    items = list(mapa_status.items())
    total = len(items)
    log_info("Preparando atualização", telefones=total, commit_lote=COMMIT_LOTE)

    updated_total = 0
    invalid_total = 0

    batch = []
    for i, ((ddd, numero), statuses) in enumerate(items, start=1):
        if not ddd or not numero:
            invalid_total += 1
            continue

        cod_status = decidir_rcs_status(statuses)
        batch.append((cod_status, ddd, numero))

        if len(batch) >= COMMIT_LOTE:
            cursor.executemany(sql_update, batch)
            conn.commit()
            updated_total += len(batch)
            log_info("Progresso", processadas=i, atualizadas_aprox=updated_total, invalidas=invalid_total)
            batch.clear()

    if batch:
        cursor.executemany(sql_update, batch)
        conn.commit()
        updated_total += len(batch)
        batch.clear()

    log_info("Atualização concluída", atualizadas_aprox=updated_total, invalidas=invalid_total)


# ======================================================
# MAIN
# ======================================================

def main():
    log_info("Iniciando ETL RCS", destino="BD_INTERNO")

    mapa_status = carregar_status_rcs_do_csv(RCS_CSV_PATH)
    if not mapa_status:
        log_warn("Nenhum número válido encontrado no CSV. Nada a fazer.")
        return

    conn_bd = get_bd_interno_connection()
    try:
        atualizar_telefone_rcs(conn_bd, mapa_status)
    finally:
        try:
            conn_bd.close()
        except Exception:
            pass
        log_info("Conexão SQL Server fechada", tag="BD_INTERNO")

    log_info("ETL RCS finalizado", telefones_distintos=len(mapa_status))


if __name__ == "__main__":
    main()
