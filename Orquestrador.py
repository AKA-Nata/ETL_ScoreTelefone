import argparse
import os
import subprocess
import sys
from pathlib import Path


"""
O que faz:
- Executa os ETLs na ordem definida e, por último, roda o ajuste de status no CRM via Selenium.

Uso:
  python Orquestrador.py
  python Orquestrador.py --skip-ui
  python Orquestrador.py --only ETL_BASE,ETL_RCS

Variáveis de ambiente (opcionais):
  ORCHESTRADOR_SKIP_UI=true|false
  ORCHESTRADOR_CONTINUE_ON_ERROR=true|false
"""


def _env_bool(name: str, default: bool) -> bool:
    v = os.getenv(name)
    if v is None or str(v).strip() == "":
        return bool(default)
    return str(v).strip().lower() in ("1", "true", "yes", "y", "sim")


def _pick_existing(script_dir: Path, candidates: list[str]) -> str | None:
    for fname in candidates:
        if (script_dir / fname).exists():
            return fname
    return None


def _run_script(script_dir: Path, fname: str) -> None:
    script_path = script_dir / fname
    subprocess.run([sys.executable, str(script_path)], check=True)


def run_orchestrator(
    only: set[str] | None = None,
    skip_ui: bool = False,
    continue_on_error: bool = False
) -> bool:
    script_dir = Path(__file__).parent

    # ======================================================
    # ETLs PRINCIPAIS (ORDEM DEFINIDA)
    # ======================================================
    ordered_candidates = [
        ("ETL_BASE", ["ETL_BASE.py"]),
        ("ETL_RCS", ["ETL_RCS.py"]),
        ("ETL_ScoreTelefoneBase", ["ETL_ScoreTelefoneBase.py"]),
        ("ETL_Qualify", ["ETL_Qualify.py"]),
        ("ETL_AjusteScore", ["ETL_AjusteScore.py"]),
    ]

    ordered_scripts: list[tuple[str, str]] = []
    for key, candidates in ordered_candidates:
        fname = _pick_existing(script_dir, candidates)
        if fname:
            ordered_scripts.append((key, fname))
        else:
            print(f"[WARN] Script não encontrado: {key} -> {candidates}")

    # ======================================================
    # DEMAIS ETLs (ETL_*.py NÃO LISTADOS ACIMA)
    # ======================================================
    already = {fname for _, fname in ordered_scripts}
    extras = sorted(
        f for f in os.listdir(script_dir)
        if f.startswith("ETL_") and f.endswith(".py") and f not in already
    )

    for f in extras:
        stem = Path(f).stem
        if only and stem not in only:
            continue
        ordered_scripts.append((stem, f))

    # ======================================================
    # ÚLTIMO SEMPRE (UI / Selenium)
    # ======================================================
    ui_candidates = ["RPA_CRM.py"]
    ui_script = _pick_existing(script_dir, ui_candidates)

    # ======================================================
    # EXECUÇÃO SEQUENCIAL
    # ======================================================
    for key, fname in ordered_scripts:
        if only and key not in only:
            continue

        try:
            print(f"[RUN] {fname}")
            _run_script(script_dir, fname)
            print(f"[OK]  {fname}\n")
        except subprocess.CalledProcessError as e:
            print(f"[ERR] Falha ao executar {fname}: {e}\n")
            if not continue_on_error:
                return False

    if not skip_ui:
        if ui_script is None:
            print(f"[WARN] Etapa de UI não encontrada. Procurado: {ui_candidates}")
            return True

        key = Path(ui_script).stem
        if only and key not in only and "RPA_CRM" not in only:
            print("[INFO] Etapa de UI ignorada por filtro --only")
            return True

        try:
            print(f"[RUN] {ui_script} (UI)")
            _run_script(script_dir, ui_script)
            print(f"[OK]  {ui_script}\n")
        except subprocess.CalledProcessError as e:
            print(f"[ERR] Falha ao executar {ui_script}: {e}\n")
            if not continue_on_error:
                return False
    else:
        print("[INFO] Etapa de UI (Selenium) foi pulada (--skip-ui / ORCHESTRADOR_SKIP_UI).")

    print("Orquestração concluída.")
    return True


def _parse_only(raw: str | None) -> set[str] | None:
    if not raw:
        return None
    parts = [p.strip() for p in raw.split(",") if p.strip()]
    return set(parts) if parts else None


def main():
    parser = argparse.ArgumentParser(description="Orquestrador ETL + ajuste de status.")
    parser.add_argument("--only", help="Ex.: ETL_BASE,ETL_RCS")
    parser.add_argument("--skip-ui", action="store_true")
    parser.add_argument("--continue-on-error", action="store_true")
    args = parser.parse_args()

    only = _parse_only(args.only)
    skip_ui = args.skip_ui or _env_bool("ORCHESTRADOR_SKIP_UI", False)
    continue_on_error = args.continue_on_error or _env_bool("ORCHESTRADOR_CONTINUE_ON_ERROR", False)

    ok = run_orchestrator(only=only, skip_ui=skip_ui, continue_on_error=continue_on_error)
    sys.exit(0 if ok else 1)


if __name__ == "__main__":
    main()
