import os
import time
import json
import logging
import threading
from concurrent.futures import ThreadPoolExecutor, as_completed

import pymysql
import pyodbc


"""
Fonte:
- BD_CRM_INTERNO (MySQL/MariaDB)

Destino:
- BD_INTERNO (SQL Server)

Variáveis de ambiente esperadas:

# MySQL / MariaDB (BD_CRM_INTERNO)
MYSQL_HOST
MYSQL_USER
MYSQL_PASSWORD
MYSQL_DATABASE
MYSQL_PORT (opcional, padrão 3306)

# SQL Server (BD_INTERNO)
BD_INTERNO_DRIVER (opcional, padrão: ODBC Driver 18 for SQL Server)
BD_INTERNO_SERVER          (ex.: 172.16.4.135,1433)
BD_INTERNO_DATABASE        (ex.: BD_INTERNO)
BD_INTERNO_USER
BD_INTERNO_PASSWORD
BD_INTERNO_TRUST_SERVER_CERTIFICATE (opcional, padrão: yes)

# Escopo de clientes (opcional)
CODCLI_ALVO (opcional, padrão: 517,518,519)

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
        # silencioso por segurança; erros de config serão tratados na validação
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


def _parse_int_list_env(name: str, default_csv: str) -> tuple[int, ...]:
    raw = os.getenv(name, default_csv)
    items = []
    for part in str(raw).split(","):
        part = part.strip()
        if not part:
            continue
        items.append(int(part))
    return tuple(items)


# ======================================================
# MÁSCARAS (evita PII em logs)
# ======================================================

def _only_digits(v) -> str:
    if v is None:
        return ""
    s = str(v)
    return "".join(ch for ch in s if ch.isdigit())


def mask_cpfcnpj(v) -> str:
    d = _only_digits(v)
    if not d:
        return ""
    last4 = d[-4:] if len(d) >= 4 else d
    return f"***{last4}"


def mask_phone(ddd, numero) -> str:
    ddd_d = _only_digits(ddd)
    num_d = _only_digits(numero)
    if not ddd_d and not num_d:
        return ""
    last4 = num_d[-4:] if len(num_d) >= 4 else num_d
    return f"({ddd_d})*****{last4}" if ddd_d else f"*****{last4}"


def mask_host(host: str) -> str:
    """
    Mascara IP/host para não expor detalhe de rede no log.
    Ex.: 172.16.4.135,1433 -> 172.16.4.xxx:1433
    """
    if not host:
        return ""
    s = str(host)
    # tenta mascarar IPv4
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
# CONFIGURAÇÕES (via ENV)
# ======================================================

def build_mysql_config() -> dict:
    return {
        "host": _env_required("MYSQL_HOST"),
        "user": _env_required("MYSQL_USER"),
        "password": _env_required("MYSQL_PASSWORD"),
        "database": _env_required("MYSQL_DATABASE"),
        "port": _env_int("MYSQL_PORT", 3306),
        "charset": "utf8mb4",
    }


def build_bd_interno_sqlauth() -> dict:
    return {
        "driver": os.getenv("BD_INTERNO_DRIVER", "ODBC Driver 18 for SQL Server"),
        "server": _env_required("BD_INTERNO_SERVER"),
        "database": _env_required("BD_INTERNO_DATABASE"),
        "user": _env_required("BD_INTERNO_USER"),
        "password": _env_required("BD_INTERNO_PASSWORD"),
        "trust_server_certificate": os.getenv("BD_INTERNO_TRUST_SERVER_CERTIFICATE", "yes"),
    }


CODCLI_ALVO = _parse_int_list_env("CODCLI_ALVO", "517,518,519")


# Timeouts / resiliência MySQL
MYSQL_CONNECT_TIMEOUT = 20
# Para streaming grande, read_timeout baixo derruba a conexão.
MYSQL_READ_TIMEOUT = 600
MYSQL_WRITE_TIMEOUT = 120
MYSQL_RETRY_MAX = 8
MYSQL_RETRY_BASE_SLEEP = 1.5
MYSQL_STREAM_RETRY_MAX = 5
MYSQL_FETCH_MANY = 5000

# Commit em lote SQL Server
COMMIT_LOTE_PESSOAS = 1000
COMMIT_LOTE_TELEFONES = 2000

# Vínculos: chunk do MySQL + workers
# (Se sua rede for instável, reduza WORKERS para 1~2 e CHUNK para 1000~3000)
VINCULOS_CHUNK = 5000
VINCULOS_WORKERS = 4

# Resiliência SQL Server
SQL_RETRY_MAX = 6
SQL_RETRY_BASE_SLEEP = 1.0
SQL_CONNECT_RETRY_MAX = 6
SQL_QUERY_TIMEOUT = 300  # timeout de query no cursor

# Retry macro por fase (se cair tudo, refaz a fase inteira — ETL é idempotente)
STAGE_RETRY_MAX = 2
STAGE_RETRY_BASE_SLEEP = 2.0


# ======================================================
# LOGGING ESTRUTURADO (JSON)
# ======================================================

class JSONFormatter(logging.Formatter):
    def format(self, record):
        log_record = {
            "level": record.levelname,
            "message": record.getMessage(),
            "logger": record.name,
        }
        if hasattr(record, "extra") and isinstance(record.extra, dict):
            # nunca logar segredos aqui (apenas contexto operacional)
            log_record.update(record.extra)
        return json.dumps(log_record, ensure_ascii=False)


logger = logging.getLogger("etl_bd_crm_interno")
logger.setLevel(logging.INFO)
handler = logging.StreamHandler()
handler.setFormatter(JSONFormatter())
logger.handlers.clear()
logger.addHandler(handler)


def log_info(msg, **extra):
    logger.info(msg, extra={"extra": extra})


def log_error(msg, **extra):
    logger.error(msg, extra={"extra": extra})


# ======================================================
# CONEXÕES / RESILIÊNCIA
# ======================================================

def _is_mysql_disconnect(exc: Exception) -> bool:
    s = str(exc)
    return any(
        token in s
        for token in (
            "(2006",
            "(2013",
            "(2055",
            "Lost connection",
            "server has gone away",
            "WinError 10054",
            "timed out",
        )
    )


def get_mysql_connection_with_retry():
    last_err = None
    for attempt in range(1, MYSQL_RETRY_MAX + 1):
        try:
            mysql_cfg = build_mysql_config()
            conn = pymysql.connect(
                **mysql_cfg,
                cursorclass=pymysql.cursors.SSCursor,  # streaming
                connect_timeout=MYSQL_CONNECT_TIMEOUT,
                read_timeout=MYSQL_READ_TIMEOUT,
                write_timeout=MYSQL_WRITE_TIMEOUT,
                autocommit=True,  # evita transações penduradas
            )
            return conn
        except Exception as e:
            last_err = e
            if not _is_mysql_disconnect(e) and attempt >= 2:
                break
            sleep_s = MYSQL_RETRY_BASE_SLEEP * (attempt ** 1.2)
            log_error(
                "Falha ao conectar no MySQL; tentando novamente",
                attempt=attempt,
                sleep_s=round(sleep_s, 2),
                erro=str(e),
            )
            time.sleep(sleep_s)

    raise RuntimeError(
        f"Não foi possível conectar no MySQL após {MYSQL_RETRY_MAX} tentativas. Último erro: {last_err}"
    )


def _is_sqlserver_disconnect(exc: Exception) -> bool:
    """
    Códigos comuns ODBC/SQLServer em queda/timeout:
      - 08S01: Communication link failure
      - 08001: Unable to connect
      - HYT00 / HYT01: timeout
      - 40001: deadlock (trata como retry)
    """
    s = str(exc)
    return any(code in s for code in ("08S01", "08001", "HYT00", "HYT01", "40001"))


def get_sqlserver_connection():
    cfg = build_bd_interno_sqlauth()
    conn_str = (
        f"DRIVER={{{cfg['driver']}}};"
        f"SERVER={cfg['server']};"
        f"DATABASE={cfg['database']};"
        f"UID={cfg['user']};"
        f"PWD={cfg['password']};"
        f"Encrypt=yes;"
        f"TrustServerCertificate={cfg.get('trust_server_certificate', 'yes')};"
        f"Connection Timeout=30;"
    )
    conn = pyodbc.connect(conn_str)
    conn.autocommit = False
    return conn


def get_sqlserver_connection_with_retry():
    last_err = None
    for attempt in range(1, SQL_CONNECT_RETRY_MAX + 1):
        try:
            cfg = build_bd_interno_sqlauth()
            conn = get_sqlserver_connection()
            log_info(
                "Conexão SQL Server OK",
                modo="sqlauth",
                server=mask_host(cfg["server"]),
                database=cfg["database"],
            )
            return conn
        except Exception as e:
            last_err = e
            if not _is_sqlserver_disconnect(e) and attempt >= 2:
                break
            sleep_s = SQL_RETRY_BASE_SLEEP * (attempt ** 1.2)
            log_error(
                "Falha ao conectar no SQL Server; tentando novamente",
                attempt=attempt,
                sleep_s=round(sleep_s, 2),
                erro=str(e),
            )
            time.sleep(sleep_s)

    raise RuntimeError(
        f"Não foi possível conectar no SQL Server após {SQL_CONNECT_RETRY_MAX} tentativas. Último erro: {last_err}"
    )


class SqlServerSession:
    """
    Sessão SQL Server resiliente:
    - nunca fica em estado (conn=None/cur=None) e segue rodando
    - execute/commit/rollback reconectam quando necessário
    """

    def __init__(self):
        self.conn = None
        self.cur = None
        self._connect()

    def ensure_connected(self):
        if self.conn is None or self.cur is None:
            self._connect()

    def _connect(self):
        self.close()
        conn = get_sqlserver_connection_with_retry()
        cur = conn.cursor()
        try:
            cur.timeout = SQL_QUERY_TIMEOUT
        except Exception:
            pass
        self.conn = conn
        self.cur = cur

    def close(self):
        try:
            if self.cur is not None:
                self.cur.close()
        except Exception:
            pass
        try:
            if self.conn is not None:
                self.conn.close()
        except Exception:
            pass
        self.cur = None
        self.conn = None

    def execute(self, sql, params=None, retry_ctx=None):
        last = None
        for attempt in range(1, SQL_RETRY_MAX + 1):
            try:
                self.ensure_connected()
                if params is None:
                    return self.cur.execute(sql)
                return self.cur.execute(sql, params)

            except (pyodbc.OperationalError, pyodbc.InterfaceError) as e:
                last = e
                if _is_sqlserver_disconnect(e) and attempt < SQL_RETRY_MAX:
                    sleep_s = SQL_RETRY_BASE_SLEEP * (attempt ** 1.2)
                    log_error(
                        "SQL Server caiu; reconectando e tentando novamente",
                        attempt=attempt,
                        sleep_s=round(sleep_s, 2),
                        erro=str(e),
                        **(retry_ctx or {}),
                    )
                    time.sleep(sleep_s)
                    self._connect()
                    continue
                raise

        raise last

    def commit(self, retry_ctx=None):
        last = None
        for attempt in range(1, SQL_RETRY_MAX + 1):
            try:
                self.ensure_connected()
                self.conn.commit()
                return

            except (pyodbc.OperationalError, pyodbc.InterfaceError) as e:
                last = e
                if _is_sqlserver_disconnect(e) and attempt < SQL_RETRY_MAX:
                    sleep_s = SQL_RETRY_BASE_SLEEP * (attempt ** 1.2)
                    log_error(
                        "Commit falhou (SQL Server caiu); reconectando e seguindo",
                        attempt=attempt,
                        sleep_s=round(sleep_s, 2),
                        erro=str(e),
                        **(retry_ctx or {}),
                    )
                    time.sleep(sleep_s)
                    # commit não é recuperável; ETL é idempotente, seguimos
                    self._connect()
                    return
                raise

        raise last

    def rollback(self):
        try:
            if self.conn is not None:
                self.conn.rollback()
        except Exception:
            pass


# ======================================================
# CACHES + LOCKS
# ======================================================

pessoa_cache = {}     # cod_cad -> IdPessoa
telefone_cache = {}   # (ddd, numero) -> IdTelefone

pessoa_lock = threading.Lock()
telefone_lock = threading.Lock()


def _bool_diff(a, b):
    return (a is None) != (b is None) or (a is not None and b is not None and int(a) != int(b))


def _sanitize_phone(ddd, numero):
    if ddd is None or numero is None:
        return None, None
    d = str(ddd).strip()
    n = str(numero).strip()
    if not d or not n:
        return None, None
    # mantém só dígitos (evita espaços, traços, etc.)
    d = "".join(ch for ch in d if ch.isdigit())
    n = "".join(ch for ch in n if ch.isdigit())
    if not d or not n:
        return None, None
    return d, n


# ======================================================
# get_or_create_* (idempotentes)
# ======================================================

def get_or_create_pessoa(sess: SqlServerSession, cod_cad, cod_cli, cpfcnpj, nome, inativo):
    with pessoa_lock:
        if cod_cad in pessoa_cache:
            return pessoa_cache[cod_cad]

    # 1) Por CodCadExterno
    sess.execute("""
        SELECT IdPessoa, CodCli, CpfCnpj, Nome, Inativo
        FROM Pessoa
        WHERE CodCadExterno = ?
    """, (cod_cad,), retry_ctx={"cod_cad": cod_cad})
    row = sess.cur.fetchone()

    if row:
        pessoa_id, codcli_db, cpfcnpj_db, nome_db, inativo_db = row
        precisa_update = (
            codcli_db != cod_cli or
            cpfcnpj_db != cpfcnpj or
            nome_db != nome or
            _bool_diff(inativo_db, inativo)
        )
        if precisa_update:
            sess.execute("""
                UPDATE Pessoa
                   SET CodCli = ?, CpfCnpj = ?, Nome = ?, Inativo = ?
                 WHERE IdPessoa = ?
            """, (cod_cli, cpfcnpj, nome, inativo, pessoa_id), retry_ctx={"cod_cad": cod_cad})

        with pessoa_lock:
            pessoa_cache[cod_cad] = pessoa_id
        return pessoa_id

    # 2) Por CPF/CNPJ (UNIQUE)
    if cpfcnpj:
        sess.execute("""
            SELECT IdPessoa, CodCli, Nome, Inativo, CodCadExterno
            FROM Pessoa
            WHERE CpfCnpj = ?
        """, (cpfcnpj,), retry_ctx={"cod_cad": cod_cad, "cpf_mask": mask_cpfcnpj(cpfcnpj)})
        rowcpf = sess.cur.fetchone()
        if rowcpf:
            pessoa_id, codcli_db, nome_db, inativo_db, codcad_db = rowcpf
            precisa_update = (
                codcli_db != cod_cli or
                nome_db != nome or
                _bool_diff(inativo_db, inativo)
            )
            if precisa_update:
                sess.execute("""
                    UPDATE Pessoa
                       SET CodCli = ?, Nome = ?, Inativo = ?
                     WHERE IdPessoa = ?
                """, (cod_cli, nome, inativo, pessoa_id), retry_ctx={"cod_cad": cod_cad})

            with pessoa_lock:
                pessoa_cache[cod_cad] = pessoa_id

            # Sem CPF/CNPJ puro no log
            log_info(
                "Pessoa reaproveitada por CPF/CNPJ (unique)",
                cod_cad=cod_cad,
                id_pessoa=pessoa_id,
                cpf_mask=mask_cpfcnpj(cpfcnpj),
                codcad_existente=codcad_db,
            )
            return pessoa_id

    # 3) Insert
    sess.execute("""
        INSERT INTO Pessoa (CodCadExterno, CodCli, CpfCnpj, Nome, Inativo, Contato, Score)
        OUTPUT INSERTED.IdPessoa
        VALUES (?, ?, ?, ?, ?, 0, 0)
    """, (cod_cad, cod_cli, cpfcnpj, nome, inativo), retry_ctx={"cod_cad": cod_cad})
    pessoa_id = sess.cur.fetchone()[0]

    with pessoa_lock:
        pessoa_cache[cod_cad] = pessoa_id

    log_info("Pessoa inserida", cod_cad=cod_cad, id_pessoa=pessoa_id, cpf_mask=mask_cpfcnpj(cpfcnpj))
    return pessoa_id


def get_or_create_telefone(sess: SqlServerSession, ddd, numero):
    ddd, numero = _sanitize_phone(ddd, numero)
    if not ddd or not numero:
        return None

    key = (ddd, numero)

    with telefone_lock:
        if key in telefone_cache:
            return telefone_cache[key]

    sess.execute(
        "SELECT IdTelefone FROM Telefone WHERE Ddd = ? AND Numero = ?",
        (ddd, numero),
        retry_ctx={"phone_mask": mask_phone(ddd, numero)},
    )
    row = sess.cur.fetchone()
    if row:
        telefone_id = row[0]
        with telefone_lock:
            telefone_cache[key] = telefone_id
        return telefone_id

    sess.execute("""
        INSERT INTO Telefone (Ddd, Numero)
        OUTPUT INSERTED.IdTelefone
        VALUES (?, ?)
    """, (ddd, numero), retry_ctx={"phone_mask": mask_phone(ddd, numero)})
    telefone_id = sess.cur.fetchone()[0]

    with telefone_lock:
        telefone_cache[key] = telefone_id
    return telefone_id


def ensure_pessoa_telefone(sess: SqlServerSession, pessoa_id, telefone_id):
    if telefone_id is None:
        return
    try:
        sess.execute(
            "INSERT INTO PessoaTelefone (IdPessoa, IdTelefone) VALUES (?, ?)",
            (pessoa_id, telefone_id),
            retry_ctx={"id_pessoa": pessoa_id, "id_telefone": telefone_id},
        )
    except pyodbc.IntegrityError:
        return


# ======================================================
# MySQL streaming helpers (SSCursor)
# ======================================================

def mysql_stream_rows(query: str, params=None):
    """
    SSCursor + retry.
    Se cair conexão, reconecta e reexecuta a query (reinicia do começo).
    Como o ETL é idempotente, reprocessar é seguro.
    """
    attempt = 0
    while True:
        attempt += 1
        conn = None
        cur = None
        try:
            conn = get_mysql_connection_with_retry()
            cur = conn.cursor()
            cur.execute(query, params or ())

            while True:
                batch = cur.fetchmany(MYSQL_FETCH_MANY)
                if not batch:
                    break
                for r in batch:
                    yield r

            # caminho feliz: fecha normal
            try:
                cur.close()
            except Exception:
                pass
            try:
                conn.close()
            except Exception:
                pass
            return

        except Exception as e:
            # Hotfix: "desarmar" resultado unbuffered para evitar explosões no __del__/close
            try:
                if cur is not None:
                    try:
                        cur._result = None
                    except Exception:
                        pass
            except Exception:
                pass

            # Evita cur.close() no erro (pode tentar finish_unbuffered_query e explodir)
            try:
                if conn is not None:
                    conn.close()
            except Exception:
                pass

            if _is_mysql_disconnect(e) and attempt <= MYSQL_STREAM_RETRY_MAX:
                sleep_s = MYSQL_RETRY_BASE_SLEEP * (attempt ** 1.2)
                log_error(
                    "MySQL caiu durante streaming; reconectando e reexecutando query",
                    attempt=attempt,
                    sleep_s=round(sleep_s, 2),
                    erro=str(e),
                )
                time.sleep(sleep_s)
                continue

            raise


# ======================================================
# WRAPPER DE FASE (retry macro)
# ======================================================

def run_stage(stage_name: str, fn):
    last = None
    for attempt in range(1, STAGE_RETRY_MAX + 1):
        try:
            log_info("Iniciando fase", fase=stage_name, attempt=attempt)
            return fn()
        except Exception as e:
            last = e
            sleep_s = STAGE_RETRY_BASE_SLEEP * (attempt ** 1.2)
            log_error("Fase falhou", fase=stage_name, attempt=attempt, erro=str(e), sleep_s=round(sleep_s, 2))
            if attempt >= STAGE_RETRY_MAX:
                raise
            time.sleep(sleep_s)
    raise last


# ======================================================
# ETL - FASE 1: Pessoas
# ======================================================

def importar_pessoas(limit=100000000):
    log_info("Iniciando importação de pessoas", limit=limit)
    sess = SqlServerSession()

    total = 0
    ok = 0
    falhas = 0

    q = f"""
        SELECT
            cod_cad,
            cod_cli,
            cpfcnpj,
            nomecli,
            CASE WHEN stcli = 'INA' THEN 1 ELSE 0 END AS Inativo
        FROM cadastros_tb
        WHERE cod_cli in ({",".join(map(str, CODCLI_ALVO))})
          AND cpfcnpj <> ''
        LIMIT {int(limit)}
    """

    try:
        for row in mysql_stream_rows(q):
            total += 1
            cod_cad, cod_cli, cpfcnpj, nomecli, inativo = row
            try:
                get_or_create_pessoa(sess, cod_cad, cod_cli, cpfcnpj, nomecli, inativo)
                ok += 1
            except Exception as e:
                falhas += 1
                log_error("Erro ao importar pessoa", cod_cad=cod_cad, cpf_mask=mask_cpfcnpj(cpfcnpj), erro=str(e))

            if total % COMMIT_LOTE_PESSOAS == 0:
                sess.commit(retry_ctx={"fase": "pessoas"})
                log_info("Progresso importação pessoas", processadas=total, ok=ok, falhas=falhas)

        sess.commit(retry_ctx={"fase": "pessoas"})
        log_info("Importação de pessoas finalizada", total=total, ok=ok, falhas=falhas)

    except Exception as e:
        sess.rollback()
        log_error("Falha geral na importação de pessoas", erro=str(e))
        raise
    finally:
        sess.close()


# ======================================================
# ETL - FASE 2: Telefones (distinct)
# ======================================================

def importar_telefones(limit=100000000):
    log_info("Iniciando importação de telefones (dimensão)", limit=limit)
    sess = SqlServerSession()

    total = 0
    ok = 0
    falhas = 0
    ignorados = 0

    q = f"""
        SELECT DISTINCT fn.dddfone, fn.telefone
        FROM cadastros_tb cad
        JOIN fones_tb fn ON fn.cod_Cad = cad.cod_cad
        WHERE cad.cod_cli in ({",".join(map(str, CODCLI_ALVO))})
          AND cad.cpfcnpj <> ''
        LIMIT {int(limit)}
    """

    try:
        for row in mysql_stream_rows(q):
            total += 1
            ddd, numero = row
            try:
                tel_id = get_or_create_telefone(sess, ddd, numero)
                if tel_id is None:
                    ignorados += 1
                else:
                    ok += 1
            except Exception as e:
                falhas += 1
                log_error("Erro ao importar telefone", phone_mask=mask_phone(ddd, numero), erro=str(e))

            if total % COMMIT_LOTE_TELEFONES == 0:
                sess.commit(retry_ctx={"fase": "telefones"})
                log_info(
                    "Progresso importação telefones",
                    processadas=total,
                    ok=ok,
                    falhas=falhas,
                    ignorados=ignorados,
                )

        sess.commit(retry_ctx={"fase": "telefones"})
        log_info(
            "Importação de telefones finalizada",
            total=total,
            ok=ok,
            falhas=falhas,
            ignorados=ignorados,
        )

    except Exception as e:
        sess.rollback()
        log_error("Falha geral na importação de telefones", erro=str(e))
        raise
    finally:
        sess.close()


# ======================================================
# THREAD-LOCAL SQL SERVER para vínculos
# ======================================================

_thread_local = threading.local()
_all_thread_sessions = set()
_all_thread_sessions_lock = threading.Lock()


def get_thread_session() -> SqlServerSession:
    if not hasattr(_thread_local, "sess"):
        s = SqlServerSession()
        _thread_local.sess = s
        with _all_thread_sessions_lock:
            _all_thread_sessions.add(s)
    return _thread_local.sess


def close_all_thread_sessions():
    with _all_thread_sessions_lock:
        sessions = list(_all_thread_sessions)
        _all_thread_sessions.clear()
    for s in sessions:
        try:
            s.close()
        except Exception:
            pass


# ======================================================
# ETL - FASE 3: Vínculos (PessoaTelefone) por chunks
# ======================================================

def processar_vinculo_record(record):
    cod_cad, ddd, numero = record
    sess = get_thread_session()

    try:
        with pessoa_lock:
            pessoa_id = pessoa_cache.get(cod_cad)

        if pessoa_id is None:
            sess.execute(
                "SELECT IdPessoa FROM Pessoa WHERE CodCadExterno = ?",
                (cod_cad,),
                retry_ctx={"cod_cad": cod_cad},
            )
            r = sess.cur.fetchone()
            if not r:
                log_error("Pessoa não encontrada para vínculo", cod_cad=cod_cad, phone_mask=mask_phone(ddd, numero))
                return
            pessoa_id = r[0]
            with pessoa_lock:
                pessoa_cache[cod_cad] = pessoa_id

        telefone_id = get_or_create_telefone(sess, ddd, numero)
        if telefone_id is None:
            return

        ensure_pessoa_telefone(sess, pessoa_id, telefone_id)

        # commit por registro = mais seguro para quedas
        sess.commit(retry_ctx={"fase": "vinculos", "cod_cad": cod_cad})

    except Exception as e:
        sess.rollback()
        log_error("Erro ao processar vínculo", cod_cad=cod_cad, phone_mask=mask_phone(ddd, numero), erro=str(e))
        raise


def importar_vinculos(limit=100000000, thread_workers=VINCULOS_WORKERS):
    log_info("Iniciando importação de vínculos PessoaTelefone", limit=limit, workers=thread_workers)

    total = 0
    erros = 0

    q = f"""
        SELECT DISTINCT cad.cod_cad, fn.dddfone, fn.telefone
        FROM cadastros_tb cad
        JOIN fones_tb fn ON fn.cod_Cad = cad.cod_cad
        WHERE cad.cod_cli in ({",".join(map(str, CODCLI_ALVO))})
          AND cad.cpfcnpj <> ''
        LIMIT {int(limit)}
    """

    chunk = []
    try:
        with ThreadPoolExecutor(max_workers=thread_workers) as executor:
            for row in mysql_stream_rows(q):
                chunk.append(row)
                if len(chunk) >= VINCULOS_CHUNK:
                    total, erros = _processar_chunk_vinculos(executor, chunk, total, erros)
                    chunk = []

            if chunk:
                total, erros = _processar_chunk_vinculos(executor, chunk, total, erros)

        log_info("Importação de vínculos finalizada", total=total, erros=erros)

    finally:
        close_all_thread_sessions()


def _processar_chunk_vinculos(executor, chunk, total, erros):
    futures = [executor.submit(processar_vinculo_record, r) for r in chunk]
    for f in as_completed(futures):
        total += 1
        exc = f.exception()
        if exc:
            erros += 1
    log_info("Progresso importação vínculos", processadas=total, chunk=len(chunk), erros=erros)
    return total, erros


# ======================================================
# FASE 4: SCORE + CONTATO
# ======================================================

def calcular_score_pessoa(qtd_tentativa, qtd_cpc_recente, qtd_cpc_antigo, qtd_alo_recente, qtd_alo_antigo):
    qtd_tentativa   = float(qtd_tentativa   or 0)
    qtd_cpc_recente = float(qtd_cpc_recente or 0)
    qtd_cpc_antigo  = float(qtd_cpc_antigo  or 0)
    qtd_alo_recente = float(qtd_alo_recente or 0)
    qtd_alo_antigo  = float(qtd_alo_antigo  or 0)

    contatos_efetivos = (
        1.20 * qtd_cpc_recente +
        0.40 * qtd_cpc_antigo  +
        0.70 * qtd_alo_recente +
        0.20 * qtd_alo_antigo
    )

    denom = contatos_efetivos + qtd_tentativa
    razao_contato = (contatos_efetivos / denom) if denom > 0 else 0.0

    score_base = razao_contato * 60.0

    intensidade_cpc = qtd_cpc_recente + 0.5 * qtd_cpc_antigo
    if intensidade_cpc > 0:
        fator = min(1.0, intensidade_cpc / 3.0)
        cpc_score = 40.0 * fator
    else:
        cpc_score = 0.0

    score = score_base + cpc_score
    return round(max(0.0, min(score, 100.0)), 2)


def atualizar_score_e_contato_pessoa():
    log_info("Iniciando atualização de Score/Contato em Pessoa (histórico de cobrança)")

    q = f"""
        WITH Base AS (
            SELECT
                cad.cod_cad,
                CASE
                    WHEN LOWER(TRIM(st.bsc)) = 'acionamentos'
                        THEN 'TENTATIVA'
                    WHEN LOWER(TRIM(st.bsc)) = 'acionamentos;alô'
                        THEN 'ALO'
                    WHEN LOWER(TRIM(st.bsc)) = 'acionamentos;alô;cpc'
                        THEN 'CPC'
                    ELSE 'OUTROS'
                END AS Tipo,
                DATEDIFF(CURDATE(), his.data_at) AS Dias
            FROM hist_tb his
            JOIN cadastros_tb cad ON cad.cod_cad = his.cod_cli
            JOIN stcob_tb st ON st.st = his.ocorr
            WHERE cad.cod_cli IN ({",".join(map(str, CODCLI_ALVO))})
              AND his.data_at >= DATE_FORMAT(DATE_SUB(CURDATE(), INTERVAL 6 MONTH), '%Y-%m-01')
              AND his.data_at <  DATE_ADD(DATE_FORMAT(CURDATE(), '%Y-%m-01'), INTERVAL 1 MONTH)
              AND NULLIF(TRIM(st.bsc), '') IS NOT NULL
        )
        SELECT
            cod_cad,
            SUM(CASE WHEN Tipo = 'TENTATIVA' THEN 1 ELSE 0 END) AS QtdTentativa,
            SUM(CASE WHEN Tipo = 'ALO' AND Dias <= 45 THEN 1 ELSE 0 END) AS QtdAloRecente,
            SUM(CASE WHEN Tipo = 'ALO' AND Dias > 45 THEN 1 ELSE 0 END) AS QtdAloAntigo,
            SUM(CASE WHEN Tipo = 'CPC' AND Dias <= 45 THEN 1 ELSE 0 END) AS QtdCpcRecente,
            SUM(CASE WHEN Tipo = 'CPC' AND Dias > 45 THEN 1 ELSE 0 END) AS QtdCpcAntigo
        FROM Base
        WHERE Tipo IN ('TENTATIVA','ALO','CPC')
        GROUP BY cod_cad
    """

    sess = SqlServerSession()

    try:
        sess.execute(f"""
            UPDATE Pessoa
               SET Contato = 0,
                   Score   = 0
             WHERE CodCli IN ({",".join(map(str, CODCLI_ALVO))})
        """, retry_ctx={"fase": "score_reset"})
        sess.commit(retry_ctx={"fase": "score_reset"})
        log_info("Reset de Contato/Score concluído (Score=0)", codcli=list(CODCLI_ALVO))

        total = 0
        for row in mysql_stream_rows(q):
            total += 1
            cod_cad, qtd_tentativa, qtd_alo_recente, qtd_alo_antigo, qtd_cpc_recente, qtd_cpc_antigo = row

            try:
                score = calcular_score_pessoa(
                    qtd_tentativa,
                    qtd_cpc_recente,
                    qtd_cpc_antigo,
                    qtd_alo_recente,
                    qtd_alo_antigo,
                )
                contato_flag = 1 if (qtd_cpc_recente or 0) > 0 else 0

                sess.execute(f"""
                    UPDATE Pessoa
                       SET Score = ?,
                           Contato = ?
                     WHERE CodCadExterno = ?
                       AND CodCli IN ({",".join(map(str, CODCLI_ALVO))})
                """, (score, contato_flag, cod_cad), retry_ctx={"cod_cad": cod_cad, "fase": "score"})

                if total % 2000 == 0:
                    sess.commit(retry_ctx={"fase": "score"})
                    log_info("Progresso Score/Contato Pessoa", processadas=total)

            except Exception as e:
                log_error("Erro ao atualizar Score/Contato da Pessoa", cod_cad=cod_cad, erro=str(e))

        sess.commit(retry_ctx={"fase": "score"})
        log_info("Atualização de Score/Contato em Pessoa finalizada", total=total)

    except Exception as e:
        sess.rollback()
        log_error("Falha geral na atualização de Score/Contato", erro=str(e))
        raise
    finally:
        sess.close()


# ======================================================
# MAIN
# ======================================================

def main():
    log_info("Iniciando ETL BD_CRM_INTERNO -> BD_INTERNO", codcli=list(CODCLI_ALVO))

    run_stage("pessoas", lambda: importar_pessoas(limit=100000000))
    run_stage("telefones", lambda: importar_telefones(limit=100000000))
    run_stage("vinculos", lambda: importar_vinculos(limit=100000000, thread_workers=VINCULOS_WORKERS))
    run_stage("score", atualizar_score_e_contato_pessoa)

    log_info("ETL finalizado com sucesso")


if __name__ == "__main__":
    main()
