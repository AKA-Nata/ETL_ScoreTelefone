import os
import time
import json
import logging
import pyodbc


"""
O que faz:
- Recalcula ScoreFinal de forma idempotente:
  ScoreFinal = CEILING( Score + bonus(RcsStatus) + bonus(Qualify) )
  - bonus RCS: R=30, L=20, E=10, demais 0
  - bonus Qualify: Q=20, demais 0
  - limita a 100

Variáveis de ambiente esperadas:

# SQL Server (BD_INTERNO)
BD_INTERNO_DRIVER                 (opcional, padrão: ODBC Driver 18 for SQL Server)
BD_INTERNO_SERVER                 (obrigatória)
BD_INTERNO_DATABASE               (obrigatória)
BD_INTERNO_USER                   (obrigatória)
BD_INTERNO_PASSWORD               (obrigatória)
BD_INTERNO_TRUST_SERVER_CERTIFICATE (opcional, padrão: yes)

# Execução
SQL_QUERY_TIMEOUT_SECONDS         (opcional, padrão: 300)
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


# ======================================================
# LOGGING ESTRUTURADO (JSON) + MÁSCARA HOST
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


logger = logging.getLogger("etl_ajuste_score_telefone")
logger.setLevel(logging.INFO)
handler = logging.StreamHandler()
handler.setFormatter(JSONFormatter())
logger.handlers.clear()
logger.addHandler(handler)


def log_info(msg: str, **extra):
    logger.info(msg, extra={"extra": extra})


def log_error(msg: str, **extra):
    logger.error(msg, extra={"extra": extra})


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

SQL_QUERY_TIMEOUT = _env_int("SQL_QUERY_TIMEOUT_SECONDS", 300)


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
# AJUSTE DE SCORE (IDEMPOTENTE, USANDO ScoreFinal)
# ======================================================

def aplicar_ajuste_score(conn):
    cursor = conn.cursor()
    try:
        cursor.timeout = SQL_QUERY_TIMEOUT
    except Exception:
        pass

    log_info("Aplicando ajuste de Score em ScoreFinal (idempotente)", destino="BD_INTERNO")

    sql = """
    SET NOCOUNT ON;

    ;WITH NovoScore AS (
        SELECT
            IdTelefone,
            CAST(
                ISNULL(Score, 0)
                + CASE RcsStatus WHEN 'R' THEN 30 WHEN 'L' THEN 20 WHEN 'E' THEN 10 ELSE 0 END
                + CASE Qualify  WHEN 'Q' THEN 20 ELSE 0 END
            AS DECIMAL(5,2)) AS ScoreCalculado
        FROM dbo.Telefone
    ),
    Final AS (
        SELECT
            IdTelefone,
            CAST(
                CASE WHEN ScoreCalculado > 100 THEN 100 ELSE CEILING(ScoreCalculado) END
            AS DECIMAL(5,2)) AS ScoreFinalNovo
        FROM NovoScore
    )
    UPDATE t
    SET t.ScoreFinal = f.ScoreFinalNovo
    FROM dbo.Telefone t
    JOIN Final f ON f.IdTelefone = t.IdTelefone
    WHERE ISNULL(t.ScoreFinal, -1) <> f.ScoreFinalNovo;

    SELECT @@ROWCOUNT AS LinhasAtualizadas;
    """

    try:
        cursor.execute(sql)
        linhas = cursor.fetchone()[0]
        conn.commit()
        log_info("Ajuste concluído", linhas_atualizadas=int(linhas))
    except Exception as e:
        conn.rollback()
        log_error("Erro ao aplicar ajuste de Score", erro=str(e))
        raise
    finally:
        cursor.close()


# ======================================================
# MAIN
# ======================================================

def main():
    log_info("Iniciando ETL Ajuste Score (ScoreFinal)", destino="BD_INTERNO")

    conn = get_bd_interno_connection()
    try:
        aplicar_ajuste_score(conn)
    finally:
        try:
            conn.close()
        except Exception:
            pass

    log_info("ETL Ajuste Score finalizado com sucesso")


if __name__ == "__main__":
    main()
