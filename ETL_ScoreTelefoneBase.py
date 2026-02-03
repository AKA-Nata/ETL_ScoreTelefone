import os
import re
import time
import json
import logging
import pyodbc


"""
Objetivo:
- Agregar tentativas/ALO/CPC por telefone e atualizar dbo.Telefone:
  - Score
  - Contato (1 se houve qualquer CPC)
  - Discado (1 se o telefone apareceu na base de telefonia)

Variáveis de ambiente esperadas:

# SQL Server (CRM_TELEFONIA_INTERNO)
CRM_TEL_DRIVER (opcional, padrão: ODBC Driver 18 for SQL Server)
CRM_TEL_SERVER
CRM_TEL_DATABASE
CRM_TEL_USER
CRM_TEL_PASSWORD
CRM_TEL_TRUST_SERVER_CERTIFICATE (opcional, padrão: yes)

# SQL Server (BD_INTERNO)
BD_INTERNO_DRIVER (opcional, padrão: ODBC Driver 18 for SQL Server)
BD_INTERNO_SERVER
BD_INTERNO_DATABASE
BD_INTERNO_USER
BD_INTERNO_PASSWORD
BD_INTERNO_TRUST_SERVER_CERTIFICATE (opcional, padrão: yes)

# Parâmetros do ETL (opcionais)
CRM_TEL_CAMPAIGN_IDS          (opcional, padrão: 41,42,43)
SCORE_RECENTE_DIAS            (opcional, padrão: 45)
COMMIT_LOTE                   (opcional, padrão: 500)
SQL_QUERY_TIMEOUT_SECONDS     (opcional, padrão: 300)

"""


# ======================================================
# UTILITÁRIOS: .env (opcional) + leitura segura de env
# ======================================================

def _load_dotenv(dotenv_path: str = ".env") -> None:
    """
    Carrega variáveis de um .env simples (KEY=VALUE) se existir.
    NÃO utiliza dependência externa (python-dotenv).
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


def _parse_int_list(raw: str) -> tuple[int, ...]:
    items: list[int] = []
    for part in str(raw).split(","):
        part = part.strip()
        if not part:
            continue
        items.append(int(part))
    return tuple(items)


def _parse_int_list_env(name: str, default_csv: str) -> tuple[int, ...]:
    return _parse_int_list(os.getenv(name, default_csv))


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


logger = logging.getLogger("etl_crm_telefonia_score")
logger.setLevel(logging.INFO)
handler = logging.StreamHandler()
handler.setFormatter(JSONFormatter())
logger.handlers.clear()
logger.addHandler(handler)


def log_info(msg: str, **extra):
    logger.info(msg, extra={"extra": extra})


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
    Mascara IP/host para não expor detalhe de rede no log.
    Ex.: 172.16.4.120,50000 -> 172.16.4.xxx:50000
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
COMMIT_LOTE = _env_int("COMMIT_LOTE", 500)
SCORE_RECENTE_DIAS = _env_int("SCORE_RECENTE_DIAS", 45)
CAMPAIGN_IDS = _parse_int_list_env("CRM_TEL_CAMPAIGN_IDS", "41,42,43")

# Dispositions (mantidos como constantes para facilitar controle/versão)
# CPC
CPC_DISPOSITION_IDS = (309, 306, 307, 310, 308, 311, 243, 242)
# ALÔ / desconhece (303 está em ALÔ no script original)
ALO_DISPOSITION_IDS = (246, 303, 305, 304, 302)
# "Desconhece" (no original: 303)
DESCONHECE_DISPOSITION_ID = 303


def build_crm_tel_config() -> dict:
    return {
        "driver": os.getenv("CRM_TEL_DRIVER", "ODBC Driver 18 for SQL Server"),
        "server": _env_required("CRM_TEL_SERVER"),
        "database": _env_required("CRM_TEL_DATABASE"),
        "user": _env_required("CRM_TEL_USER"),
        "password": _env_required("CRM_TEL_PASSWORD"),
        "trust_server_certificate": os.getenv("CRM_TEL_TRUST_SERVER_CERTIFICATE", "yes"),
    }


def build_bd_interno_config() -> dict:
    return {
        "driver": os.getenv("BD_INTERNO_DRIVER", "ODBC Driver 18 for SQL Server"),
        "server": _env_required("BD_INTERNO_SERVER"),
        "database": _env_required("BD_INTERNO_DATABASE"),
        "user": _env_required("BD_INTERNO_USER"),
        "password": _env_required("BD_INTERNO_PASSWORD"),
        "trust_server_certificate": os.getenv("BD_INTERNO_TRUST_SERVER_CERTIFICATE", "yes"),
    }


# ======================================================
# CONEXÕES (com retry)
# ======================================================

SQL_CONNECT_RETRY_MAX = 6
SQL_RETRY_BASE_SLEEP = 1.0


def _is_sqlserver_disconnect(exc: Exception) -> bool:
    s = str(exc)
    return any(code in s for code in ("08S01", "08001", "HYT00", "HYT01", "40001"))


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


def connect_sqlserver_with_retry(cfg: dict, tag: str):
    last_err = None
    for attempt in range(1, SQL_CONNECT_RETRY_MAX + 1):
        try:
            conn = pyodbc.connect(_conn_str(cfg))
            conn.autocommit = False
            cur = conn.cursor()
            try:
                cur.timeout = SQL_QUERY_TIMEOUT
            except Exception:
                pass
            log_info(
                "Conexão SQL Server OK",
                tag=tag,
                server=mask_host(cfg["server"]),
                database=cfg["database"],
            )
            return conn, cur
        except Exception as e:
            last_err = e
            if not _is_sqlserver_disconnect(e) and attempt >= 2:
                break
            sleep_s = SQL_RETRY_BASE_SLEEP * (attempt ** 1.2)
            log_error(
                "Falha ao conectar no SQL Server; tentando novamente",
                tag=tag,
                attempt=attempt,
                sleep_s=round(sleep_s, 2),
                erro=str(e),
            )
            time.sleep(sleep_s)

    raise RuntimeError(
        f"Não foi possível conectar no SQL Server (tag={tag}) após {SQL_CONNECT_RETRY_MAX} tentativas. Último erro: {last_err}"
    )


# ======================================================
# HELPERS
# ======================================================

def normalizar_telefone(orig_phone: str):
    """
    - Remove caracteres não numéricos
    - Remove zero inicial (0 + DDD + número)
    - Extrai DDD (2) e Número (8/9 dígitos)
    """
    if orig_phone is None:
        return None, None

    digits = re.sub(r"\D", "", orig_phone or "")
    if not digits:
        return None, None

    if len(digits) >= 11 and digits.startswith("0"):
        digits = digits[1:]

    if len(digits) < 10:
        return None, None

    # se vier com excesso (55 + DDD + número ou prefixos), pegamos os últimos 11
    if len(digits) > 11:
        digits = digits[-11:]

    ddd = digits[:2]
    numero = digits[2:]
    return ddd, numero


def calcular_score(
    qtd_tentativa,
    qtd_cpc_recente,
    qtd_cpc_antigo,
    qtd_alo_recente,
    qtd_alo_antigo,
    qtd_desconhece,
):
    """
    Score base (0 a 40), penalizando 'Desconhece'.
    O bônus de +20 por CPC (cap 75) é aplicado fora.
    """
    qtd_cpc_recente = qtd_cpc_recente or 0
    qtd_cpc_antigo = qtd_cpc_antigo or 0
    qtd_alo_recente = qtd_alo_recente or 0
    qtd_alo_antigo = qtd_alo_antigo or 0
    qtd_tentativa = qtd_tentativa or 0
    qtd_desconhece = qtd_desconhece or 0

    contatos_efetivos = (
        1.20 * qtd_cpc_recente
        + 0.40 * qtd_cpc_antigo
        + 0.70 * qtd_alo_recente
        + 0.20 * qtd_alo_antigo
    )

    extra_tentativas = qtd_desconhece * 2
    qtd_tentativa_ajustada = qtd_tentativa + extra_tentativas

    denom = contatos_efetivos + qtd_tentativa_ajustada
    razao_contato = (contatos_efetivos / denom) if denom > 0 else 0.0

    score_base = razao_contato * 40.0

    if qtd_desconhece > 10:
        fator_desconhece = 0.10
    elif qtd_desconhece >= 6:
        fator_desconhece = 0.30
    elif qtd_desconhece >= 3:
        fator_desconhece = 0.60
    elif qtd_desconhece >= 1:
        fator_desconhece = 0.90
    else:
        fator_desconhece = 1.00

    score = score_base * fator_desconhece
    score = max(0.0, min(score, 40.0))
    return round(score, 2)


def upsert_telefone_score(cur_bd, ddd: str, numero: str, score: float, houve_cpc: bool):
    """
    - Contato = 1 se houve QUALQUER CPC (recente ou antigo), senão 0
    - Discado = 1 para qualquer número que apareceu na base de telefonia
    - Atualiza apenas se Score, Contato ou Discado mudarem
    """
    cur_bd.execute(
        """
        SELECT IdTelefone, Score, Contato, Discado
        FROM Telefone
        WHERE Ddd = ? AND Numero = ?
        """,
        (ddd, numero),
    )
    row = cur_bd.fetchone()

    novo_contato = 1 if houve_cpc else 0
    novo_discado = 1

    if row:
        idtel, oldscore, oldcontato, old_discado = row
        oldcontato = int(oldcontato) if oldcontato is not None else 0
        old_discado = int(old_discado) if old_discado is not None else 0

        if (oldscore != score) or (oldcontato != novo_contato) or (old_discado != novo_discado):
            cur_bd.execute(
                """
                UPDATE Telefone
                   SET Score   = ?,
                       Contato = ?,
                       Discado = ?
                 WHERE IdTelefone = ?
                """,
                (score, novo_contato, novo_discado, idtel),
            )
            return 1  # atualizou
        return 0  # sem mudança

    cur_bd.execute(
        """
        INSERT INTO Telefone (Ddd, Numero, Score, Contato, Discado)
        VALUES (?, ?, ?, ?, ?)
        """,
        (ddd, numero, score, novo_contato, novo_discado),
    )
    return 1  # inseriu


# ======================================================
# ETL PRINCIPAL
# ======================================================

def processar_scores():
    crm_cfg = build_crm_tel_config()
    bd_cfg = build_bd_interno_config()

    log_info(
        "Iniciando ETL ScoreTelefoneBase",
        origem="CRM_TELEFONIA_INTERNO",
        destino="BD_INTERNO",
        campanhas=list(CAMPAIGN_IDS),
        score_recente_dias=SCORE_RECENTE_DIAS,
        commit_lote=COMMIT_LOTE,
    )

    conn_src, cur_src = connect_sqlserver_with_retry(crm_cfg, tag="CRM_TELEFONIA_INTERNO")
    conn_dst, cur_dst = connect_sqlserver_with_retry(bd_cfg, tag="BD_INTERNO")

    # Query parametrizada (evita string injection e facilita manutenção)
    # Observação: Para IN com lista dinâmica, usamos placeholders.
    campaign_placeholders = ",".join(["?"] * len(CAMPAIGN_IDS))
    cpc_placeholders = ",".join(["?"] * len(CPC_DISPOSITION_IDS))
    alo_placeholders = ",".join(["?"] * len(ALO_DISPOSITION_IDS))

    consulta = f"""
        SELECT
            a.OriginalPhoneNumber,

            SUM(CASE WHEN a.DispositionId IN ({cpc_placeholders})
                     AND DATEDIFF(DAY, a.startdate, GETDATE()) <= ?
                     THEN 1 ELSE 0 END) AS QtdCpcRecente,

            SUM(CASE WHEN a.DispositionId IN ({cpc_placeholders})
                     AND DATEDIFF(DAY, a.startdate, GETDATE()) > ?
                     THEN 1 ELSE 0 END) AS QtdCpcAntigo,

            SUM(CASE WHEN a.DispositionId IN ({alo_placeholders})
                     AND DATEDIFF(DAY, a.startdate, GETDATE()) <= ?
                     THEN 1 ELSE 0 END) AS QtdAloRecente,

            SUM(CASE WHEN a.DispositionId IN ({alo_placeholders})
                     AND DATEDIFF(DAY, a.startdate, GETDATE()) > ?
                     THEN 1 ELSE 0 END) AS QtdAloAntigo,

            SUM(CASE WHEN a.DispositionId NOT IN (
                    {cpc_placeholders},
                    {alo_placeholders})
                     THEN 1 ELSE 0 END) AS QtdTentativa,

            SUM(CASE WHEN a.DispositionId = ? THEN 1 ELSE 0 END) AS QtdDesconhece

        FROM AttemptsRawData a
        WHERE a.CampaignId IN ({campaign_placeholders})
        GROUP BY a.OriginalPhoneNumber
    """

    params = (
        *CPC_DISPOSITION_IDS, SCORE_RECENTE_DIAS,
        *CPC_DISPOSITION_IDS, SCORE_RECENTE_DIAS,
        *ALO_DISPOSITION_IDS, SCORE_RECENTE_DIAS,
        *ALO_DISPOSITION_IDS, SCORE_RECENTE_DIAS,
        *CPC_DISPOSITION_IDS,
        *ALO_DISPOSITION_IDS,
        DESCONHECE_DISPOSITION_ID,
        *CAMPAIGN_IDS,
    )

    processed = 0
    rows_changed = 0
    invalid = 0

    try:
        log_info("Executando consulta na origem", tabela="AttemptsRawData")
        cur_src.execute(consulta, params)

        for (
            original_phone,
            qtd_cpc_recente,
            qtd_cpc_antigo,
            qtd_alo_recente,
            qtd_alo_antigo,
            qtd_tentativa,
            qtd_desconhece,
        ) in cur_src:

            ddd, numero = normalizar_telefone(original_phone)
            if not ddd or not numero:
                invalid += 1
                # não loga o número bruto (PII); só conta
                continue

            score_base = calcular_score(
                qtd_tentativa,
                qtd_cpc_recente,
                qtd_cpc_antigo,
                qtd_alo_recente,
                qtd_alo_antigo,
                qtd_desconhece,
            )

            qtd_cpc_total = (qtd_cpc_recente or 0) + (qtd_cpc_antigo or 0)
            houve_cpc = qtd_cpc_total > 0

            if houve_cpc:
                score_final = score_base + 20.0
                score_final = 75.0 if score_final > 75.0 else score_final
            else:
                score_final = score_base

            try:
                rows_changed += upsert_telefone_score(cur_dst, ddd, numero, score_final, houve_cpc)
            except Exception as e:
                log_error(
                    "Erro ao atualizar telefone no destino",
                    phone_mask=mask_phone(ddd, numero),
                    erro=str(e),
                )
                # não dá raise: segue processando demais registros
                continue

            processed += 1
            if processed % COMMIT_LOTE == 0:
                conn_dst.commit()
                log_info("Progresso", processadas=processed, alteradas=rows_changed, invalidas=invalid)

        conn_dst.commit()
        log_info("ETL concluído", processadas=processed, alteradas=rows_changed, invalidas=invalid)

    finally:
        try:
            cur_src.close()
        except Exception:
            pass
        try:
            conn_src.close()
        except Exception:
            pass
        try:
            cur_dst.close()
        except Exception:
            pass
        try:
            conn_dst.close()
        except Exception:
            pass


def main():
    processar_scores()


if __name__ == "__main__":
    main()
