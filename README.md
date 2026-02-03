# Pipeline ETL + Score + Classificação de Telefones

Este repositório reúne scripts Python que:
1) consolidam pessoas/telefones de origem **BD_CRM_INTERNO (MySQL/MariaDB)** em **BD_INTERNO (SQL Server)**, incluindo vínculos PessoaTelefone e score/contato de pessoa;
2) enriquecem telefones com **RCS** e **Qualify** via CSV;
3) calculam score de telefone a partir do **CRM_TELEFONIA_INTERNO (SQL Server)**;
4) calculam **ScoreFinal** (pontuação final do telefone);
5) aplicam uma **classificação** e atualizam o **status de telefones no CRM_INTERNO** via automação Selenium;
6) executam tudo em sequência com um **orquestrador**.

## Visão geral do fluxo

Fontes → BD_INTERNO → Classificação → CRM_INTERNO

- **BD_CRM_INTERNO** (MySQL/MariaDB) → `ETL_BASE.py` (Pessoa, Telefone, PessoaTelefone, Score/Contato de Pessoa)
- CSV RCS → `ALIMENTACAO_RCS.py` (Rcs e RcsStatus em Telefone)
- **CRM_TELEFONIA_INTERNO** (SQL Server) → `ETL_ScoreTelefoneBase.py` (Score/Contato/Discado em Telefone)
- CSV Qualify → `ETL_Qualify.py` (Qualify em Telefone)
- **BD_INTERNO** (SQL Server) → `ETL_AjusteScore.py` (ScoreFinal em Telefone)
- **BD_INTERNO** → **CRM_INTERNO** (UI) → `AjustesTelefonesCobranca.py` (aplica status por classificação)
- Orquestração → `Orquestrador.py` (executa na ordem)

## Scripts

### 1) ETL_BASE.py
- Origem: **MySQL/MariaDB (BD_CRM_INTERNO)**.
- Destino: **SQL Server (BD_INTERNO)**.
- Importa/atualiza: **Pessoa**, **Telefone**, **PessoaTelefone**.
- Atualiza **Score** e **Contato** na Pessoa com base em acionamentos (últimos 6 meses), ponderando CPC/ALÔ recente vs antigo.

### 2) ALIMENTACAO_RCS.py
- Origem: CSV (RCS).
- Atualiza **dbo.Telefone**:
  - `Rcs = 1`
  - `RcsStatus` com prioridade: `RESPONDIDO > LIDO > ENTREGUE > F` (gera `R/L/E/F`).

### 3) ETL_ScoreTelefoneBase.py
- Origem: **CRM_TELEFONIA_INTERNO (SQL Server)**.
- Destino: **BD_INTERNO (SQL Server)**.
- Atualiza/insere em **dbo.Telefone**:
  - `Score` (com ajustes por tabulação e CPC; limitado)
  - `Contato` (1 se houve CPC)
  - `Discado` (1 se telefone existe na base CRM_TELEFONIA_INTERNO)

### 4) ETL_Qualify.py
- Origem: CSV (Qualify).
- Atualiza **dbo.Telefone.Qualify** com prioridade por repetição no CSV: `Q > IN > IV > N`.

### 5) ETL_AjusteScore.py
- Calcula e grava **dbo.Telefone.ScoreFinal**:
  - `ScoreFinal = Score + bônus(RcsStatus) + bônus(Qualify)`
  - bônus RCS: `R=30`, `L=20`, `E=10`, demais 0
  - bônus Qualify: `Q=20`, demais 0
  - aplica `CEILING` e limita a 100

### 6) AjustesTelefonesCobranca.py
- Automação Selenium (Edge) para abrir o **CRM_INTERNO** e atualizar status de telefones a partir de consulta no **BD_INTERNO**.
- Classificação aplicada (a partir de ScoreFinal e flags):
  - `HOT`: ScoreFinal >= 80 **ou** Qualify = 'Q'
  - `ALTA`: ScoreFinal >= 60
  - `MEDIA`: ScoreFinal >= 40
  - `IMPRODUTIVO`: ScoreFinal < 20 e Discado = 1 e Contato = 0
  - `PEQUENA`: demais
- Para cada classificação, o script prepara uma lista `telefone;cpfcnpj` e envia para o módulo de Telefones no **CRM_INTERNO** para atualizar o status.

### 7) Orquestrador.py
Executa automaticamente, em sequência:
1. `ETL_BASE.py`
2. `ALIMENTACAO_RCS.py`
3. `ETL_ScoreTelefoneBase.py`
4. `ETL_Qualify.py`
5. `ETL_AjusteScore.py`
6. (qualquer outro `ETL_*.py` que existir na pasta e não esteja na lista)
7. `AjustesTelefonesCobranca.py` (sempre por último)

## Como executar

### Execução completa (recomendada)
```bash
python Orquestrador.py
```

### Execução manual (por etapa)
```bash
python ETL_BASE.py
python ALIMENTACAO_RCS.py
python ETL_ScoreTelefoneBase.py
python ETL_Qualify.py
python ETL_AjusteScore.py
python AjustesTelefonesCobranca.py
```

## Requisitos

- Python 3.10+ (recomendado)
- Acesso de rede às origens/destinos (IPs e caminhos UNC do ambiente)
- Microsoft Edge instalado (para o Selenium)
- ODBC Driver 17/18 para SQL Server (conforme o ambiente)

### Dependências Python (mínimas observadas)
```bash
pip install pyodbc pymysql selenium
```
