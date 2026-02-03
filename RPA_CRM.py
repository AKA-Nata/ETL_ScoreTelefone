import os
import time
import json
import logging
import traceback
from typing import Dict, List, Tuple, Iterable

import pyodbc
from selenium import webdriver
from selenium.webdriver.common.by import By
from selenium.webdriver.common.keys import Keys
from selenium.webdriver.support.ui import WebDriverWait, Select
from selenium.webdriver.support import expected_conditions as EC
from selenium.webdriver.edge.options import Options as EdgeOptions
from selenium.webdriver.edge.service import Service as EdgeService


"""
Objetivo:
- Consultar a classificação de telefones no BD_INTERNO (SQL Server)
- Acessar o CRM_INTERNO (interface web) via Selenium e atualizar o status de telefones no módulo "Telefones"

Variáveis de ambiente (obrigatórias):

# CRM (Web)
CRM_INTERNO_LOGIN_URL          Ex.: https://.../qfrontend/#/auth/login
CRM_INTERNO_USER
CRM_INTERNO_PASSWORD

# BD_INTERNO (SQL Server)
BD_INTERNO_DRIVER              (opcional; padrão: ODBC Driver 18 for SQL Server)
BD_INTERNO_SERVER
BD_INTERNO_DATABASE
BD_INTERNO_USER
BD_INTERNO_PASSWORD
BD_INTERNO_TRUST_SERVER_CERTIFICATE (opcional; padrão: yes)

Variáveis opcionais:
SELENIUM_TIMEOUT_SECONDS       (padrão: 30)
SELENIUM_HEADLESS              (padrão: false)  -> "true" para rodar sem UI
EDGE_DRIVER_PATH               (opcional)       -> caminho para msedgedriver.exe, caso Selenium Manager falhe
CRM_TEXTO_LOTE                 (padrão: 5000)   -> qtd de linhas por envio (telefone;cpfcnpj)
SQL_QUERY_TIMEOUT_SECONDS      (padrão: 300)

Observação:
- O envio para o CRM exige o formato "telefone;cpfcnpj" (PII). O script NÃO loga os valores.
"""


# ======================================================
# UTILITÁRIOS: .env (opcional) + leitura segura de env
# ======================================================

def _load_dotenv(dotenv_path: str = ".env") -> None:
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


def _env_bool(name: str, default: bool) -> bool:
    v = os.getenv(name)
    if v is None or str(v).strip() == "":
        return bool(default)
    return str(v).strip().lower() in ("1", "true", "yes", "y", "sim")


# ======================================================
# LOG JSON + MÁSCARAS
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


logger = logging.getLogger("ajustes_telefones_cobranca")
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


def mask_host(host: str) -> str:
    if not host:
        return ""
    s = str(host)
    parts = s.split(",")
    addr = parts[0].strip()
    port = parts[1].strip() if len(parts) > 1 else ""
    octets = addr.split(".")
    if len(octets) == 4 and all(o.isdigit() for o in octets):
        addr = ".".join(octets[:3] + ["xxx"])
    return f"{addr}:{port}" if port else addr


# ======================================================
# CONFIG
# ======================================================

CRM_INTERNO_LOGIN_URL = _env_required("CRM_INTERNO_LOGIN_URL")
CRM_INTERNO_USER = _env_required("CRM_INTERNO_USER")
CRM_INTERNO_PASSWORD = _env_required("CRM_INTERNO_PASSWORD")

SELENIUM_TIMEOUT_SECONDS = _env_int("SELENIUM_TIMEOUT_SECONDS", 30)
SELENIUM_HEADLESS = _env_bool("SELENIUM_HEADLESS", False)
EDGE_DRIVER_PATH = os.getenv("EDGE_DRIVER_PATH", "").strip()  # opcional
CRM_TEXTO_LOTE = _env_int("CRM_TEXTO_LOTE", 5000)

SQL_QUERY_TIMEOUT_SECONDS = _env_int("SQL_QUERY_TIMEOUT_SECONDS", 300)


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
        cur.timeout = SQL_QUERY_TIMEOUT_SECONDS
    except Exception:
        pass
    cur.close()
    log_info(
        "Conexão SQL Server OK",
        tag="BD_INTERNO",
        server=mask_host(cfg["server"]),
        database=cfg["database"],
    )
    return conn


# ======================================================
# SELENIUM: FRAMES + DRIVER
# ======================================================

def find_checkbox(driver, name_value=None, xpath_value=None, max_depth=6, depth=0):
    if depth > max_depth:
        return None

    if name_value:
        for el in driver.find_elements(By.NAME, name_value):
            if el.tag_name.lower() == "input":
                return el

    if xpath_value:
        for el in driver.find_elements(By.XPATH, xpath_value):
            if el.tag_name.lower() == "input":
                return el

    frames = driver.find_elements(By.TAG_NAME, "frame") + driver.find_elements(By.TAG_NAME, "iframe")
    for fr in frames:
        try:
            driver.switch_to.frame(fr)
            el = find_checkbox(driver, name_value, xpath_value, max_depth, depth + 1)
            if el:
                return el
            driver.switch_to.parent_frame()
        except Exception:
            try:
                driver.switch_to.parent_frame()
            except Exception:
                pass

    return None


def find_element_any_frame(driver, by, value, max_depth=6, depth=0):
    if depth > max_depth:
        return None

    try:
        elems = driver.find_elements(by, value)
        if elems:
            return elems[0]
    except Exception:
        pass

    frames = driver.find_elements(By.TAG_NAME, "frame") + driver.find_elements(By.TAG_NAME, "iframe")
    for fr in frames:
        try:
            driver.switch_to.frame(fr)
            el = find_element_any_frame(driver, by, value, max_depth, depth + 1)
            if el:
                return el
            driver.switch_to.parent_frame()
        except Exception:
            try:
                driver.switch_to.parent_frame()
            except Exception:
                pass

    return None


def criar_edge_driver():
    edge_options = EdgeOptions()
    edge_options.add_argument("--start-maximized")
    if SELENIUM_HEADLESS:
        # Edge usa "new" para Chromium moderno
        edge_options.add_argument("--headless=new")
        edge_options.add_argument("--disable-gpu")

    # 1) Selenium Manager (preferido)
    try:
        return webdriver.Edge(options=edge_options)
    except Exception as e:
        log_warn("Falha ao iniciar Edge via Selenium Manager; tentando fallback", erro=str(e))

    # 2) Fallback: driver local (se informado)
    if EDGE_DRIVER_PATH and os.path.exists(EDGE_DRIVER_PATH):
        service = EdgeService(executable_path=EDGE_DRIVER_PATH)
        return webdriver.Edge(service=service, options=edge_options)

    raise RuntimeError(
        "Não foi possível iniciar o Edge. "
        "Se necessário, configure EDGE_DRIVER_PATH apontando para msedgedriver.exe."
    )


def abrir_crm_interno_com_login():
    driver = criar_edge_driver()
    wait = WebDriverWait(driver, SELENIUM_TIMEOUT_SECONDS)

    driver.get(CRM_INTERNO_LOGIN_URL)

    u = wait.until(EC.element_to_be_clickable((By.CSS_SELECTOR, "input[aria-label='Usuário']")))
    u.send_keys(CRM_INTERNO_USER)
    u.send_keys(Keys.TAB)

    p = wait.until(EC.element_to_be_clickable((By.CSS_SELECTOR, "input[aria-label='Senha']")))
    p.send_keys(CRM_INTERNO_PASSWORD)
    p.send_keys(Keys.ENTER)

    # Checkbox extra (quando aparece)
    try:
        time.sleep(1.5)
        extra_chk = WebDriverWait(driver, 5).until(
            EC.presence_of_element_located((By.CSS_SELECTOR, "form div.q-checkbox.cursor-pointer"))
        )
        driver.execute_script("arguments[0].click();", extra_chk)

        btn_entrar = WebDriverWait(driver, 3).until(
            EC.element_to_be_clickable(
                (By.XPATH, "//span[@class='block' and normalize-space()='Entrar']/ancestor::button")
            )
        )
        driver.execute_script("arguments[0].click();", btn_entrar)
    except Exception:
        pass

    # Menu superior: calculate -> Operação -> Telefones
    calc = wait.until(
        EC.presence_of_element_located(
            (By.XPATH, "//i[contains(@class,'material-icons') and normalize-space()='calculate']")
        )
    )
    driver.execute_script("arguments[0].click();", calc)

    op = wait.until(
        EC.presence_of_element_located(
            (By.XPATH, "//div[contains(@class,'q-item__label') and normalize-space()='Operação']")
        )
    )
    driver.execute_script("arguments[0].click();", op)

    tel = wait.until(
        EC.presence_of_element_located(
            (By.XPATH, "//div[contains(@class,'q-item__section--main') and normalize-space()='Telefones']")
        )
    )
    driver.execute_script("arguments[0].click();", tel)

    # Entrar no legado
    time.sleep(2)
    driver.switch_to.default_content()
    wait.until(EC.frame_to_be_available_and_switch_to_it((By.CSS_SELECTOR, "iframe.frame-legado")))

    # Desbloqueios (se existirem)
    c1 = find_checkbox(driver, "l[desbloqueio]")
    if c1:
        driver.execute_script("arguments[0].click();", c1)

    c2 = find_checkbox(driver, "l[lib_processamento]")
    if c2:
        driver.execute_script("arguments[0].click();", c2)

    return driver


# ======================================================
# CLASSIFICAÇÃO + CONSULTA BD_INTERNO
# ======================================================

STATUS_CONFIG: List[Tuple[str, str]] = [
    ("IMPRODUTIVO", "3"),
    ("HOT", "2"),
    ("ALTA", "4"),
    ("MEDIA", "5"),
    ("PEQUENA", "6"),
]


def consultar_classificacao_telefones(conn) -> Dict[str, List[str]]:
    """
    Retorna dict:
      { "HOT": ["telefone;cpfcnpj", ...], ... }
    """
    cursor = conn.cursor()
    try:
        cursor.timeout = SQL_QUERY_TIMEOUT_SECONDS
    except Exception:
        pass

    sql = """
    SELECT
        CONCAT(TE.Ddd, TE.Numero) AS Telefone,
        p.CpfCnpj,
        CASE
            WHEN TE.ScoreFinal >= 80 THEN 'HOT'
            WHEN TE.Qualify = 'Q' THEN 'HOT'
            WHEN TE.ScoreFinal >= 60 THEN 'ALTA'
            WHEN TE.ScoreFinal >= 40 THEN 'MEDIA'
            WHEN TE.ScoreFinal < 20 AND TE.Discado = 1 AND TE.Contato = 0 THEN 'IMPRODUTIVO'
            ELSE 'PEQUENA'
        END AS Classificacao
    FROM dbo.Telefone TE
    JOIN dbo.PessoaTelefone PT ON PT.IdTelefone = TE.IdTelefone
    JOIN dbo.Pessoa p ON p.IdPessoa = PT.IdPessoa
    WHERE TE.Ddd IS NOT NULL
      AND TE.Numero IS NOT NULL;
    """

    class_map: Dict[str, List[str]] = {}
    cursor.execute(sql)

    # streaming simples (pyodbc itera sem fetchall explícito)
    total = 0
    for tel, cpf, cls in cursor:
        total += 1
        # Não logar tel/cpf (PII)
        class_map.setdefault(str(cls).upper(), []).append(f"{tel};{cpf}")

    cursor.close()
    log_info(
        "Consulta concluída",
        registros_total=total,
        improdutivo=len(class_map.get("IMPRODUTIVO", [])),
        hot=len(class_map.get("HOT", [])),
        alta=len(class_map.get("ALTA", [])),
        media=len(class_map.get("MEDIA", [])),
        pequena=len(class_map.get("PEQUENA", [])),
    )
    return class_map


# ======================================================
# ENVIO PARA O LEGADO (por classificação, em lotes)
# ======================================================

def chunked(lines: List[str], size: int) -> Iterable[List[str]]:
    if size <= 0:
        yield lines
        return
    for i in range(0, len(lines), size):
        yield lines[i : i + size]


def aplicar_status_no_crm(driver, class_map: Dict[str, List[str]]):
    wait = WebDriverWait(driver, SELENIUM_TIMEOUT_SECONDS)

    for class_name, valor_select in STATUS_CONFIG:
        lista = class_map.get(class_name, [])
        if not lista:
            log_info("Sem registros para status", status=class_name)
            continue

        log_info("Aplicando status", status=class_name, registros=len(lista), lote=CRM_TEXTO_LOTE)

        for idx, lote_linhas in enumerate(chunked(lista, CRM_TEXTO_LOTE), start=1):
            texto = "\n".join(lote_linhas)

            # entrar no frame legado
            driver.switch_to.default_content()
            wait.until(EC.frame_to_be_available_and_switch_to_it((By.CSS_SELECTOR, "iframe.frame-legado")))

            combo = find_element_any_frame(driver, By.NAME, "l[stnew]")
            if combo:
                Select(combo).select_by_value(valor_select)

            textarea = find_element_any_frame(driver, By.NAME, "l[fones]")
            if textarea:
                driver.execute_script("arguments[0].value = arguments[1];", textarea, texto)
                driver.execute_script("arguments[0].dispatchEvent(new Event('input'));", textarea)

            chk = find_element_any_frame(driver, By.NAME, "l[executar]")
            if chk:
                driver.execute_script("arguments[0].click();", chk)

            botao = find_element_any_frame(driver, By.ID, "confirmaForm")
            if botao:
                driver.execute_script("arguments[0].click();", botao)

            time.sleep(2)  # aguarda processamento do legado

            log_info("Lote enviado", status=class_name, lote_atual=idx, linhas=len(lote_linhas))


# ======================================================
# MAIN
# ======================================================

def main():
    driver = None
    conn = None

    try:
        log_info("Iniciando ajuste de status no CRM", destino="CRM_INTERNO", fonte="BD_INTERNO")

        conn = get_bd_interno_connection()
        class_map = consultar_classificacao_telefones(conn)

        driver = abrir_crm_interno_com_login()
        aplicar_status_no_crm(driver, class_map)

        log_info("Processo concluído", resultado="OK")

    except Exception as e:
        log_error("Erro no processo", erro=str(e))
        traceback.print_exc()
        raise

    finally:
        try:
            if conn is not None:
                conn.close()
                log_info("Conexão SQL Server fechada", tag="BD_INTERNO")
        except Exception:
            pass

        try:
            if driver is not None:
                driver.quit()
                log_info("Browser encerrado", navegador="Edge")
        except Exception:
            pass


if __name__ == "__main__":
    main()
