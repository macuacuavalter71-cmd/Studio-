# -*- coding: utf-8 -*-
"""
VERISCOPE VALIDATOR V1.0 - RCPT-ONLY USER_UNKNOWN VERIFICATION (HEADLESS)
BASE: VERISCOPE V23.12 (COLAB CLI + GITHUB ACTIONS) - convertido para validacao
PARALELISMO HIERÁRQUICO: IPs Primários Aracloud | Bulk RCPT | Sem DATA/DNS/deSEC/DKIM

MODO: EHLO -> STARTTLS -> EHLO -> MAIL FROM -> RCPT TO -> RSET -> QUIT
  - 550/USER UNKNOWN -> adiciona a user_unknowns_acumulado.csv
  - 250/251/252       -> email valido (nao grava, segue)
  - 4xx temporario    -> retry queue / greylist queue
Upload periodico da blacklist para HF em:
      Valter3B/Campaign_Logs -> blacklists/user_unknowns_acumulado.csv

[C1] FIX: Validacao do 2o EHLO pos-STARTTLS
[C2] FIX: Tratamento de Respostas Vazias [] (Drop de conexao)
[C3] FIX: Cooldown Global de Provedores
[C4] FIX: Circuit Breaker por falhas de conexao (nao por taxa de aceite)
[F1] FIX: Caminhos dinamicos (Colab + GitHub Actions)
[F2] FIX: FASE 5 nao bloqueia - filtra provedores com ficheiro no disco
"""
import os
import sys
import ssl
import time
import socket
import json
import tempfile
import ipaddress

HF_TOKEN = os.environ.get("HF_TOKEN", "").strip()
os.environ["HF_HUB_DISABLE_PROGRESS_BARS"] = "1"
os.environ["HF_DATASETS_DISABLE_PROGRESS_BARS"] = "1"
os.environ["TQDM_DISABLE"] = "1"
os.environ["HF_HUB_DISABLE_TELEMETRY"] = "1"
os.environ["HF_HUB_DISABLE_XET"] = "1"
os.environ["HF_HUB_DISABLE_IMPLICIT_TOKEN"] = "1"
os.environ["HF_HUB_ETAG_TIMEOUT"] = "60"
os.environ["HF_HUB_DOWNLOAD_TIMEOUT"] = "120"
os.environ["PYTHONUNBUFFERED"] = "1"

import subprocess

def install_packages():
    pkg_import_map = {
        "requests": "requests", "dnspython": "dns",
        "pandas": "pandas", "pyarrow": "pyarrow",
        "huggingface_hub": "huggingface_hub", "psutil": "psutil", "pysocks": "socks",
        "paramiko": "paramiko",
    }
    for pkg, import_name in pkg_import_map.items():
        try:
            __import__(import_name)
        except ImportError:
            subprocess.check_call([sys.executable, "-m", "pip", "install", "-q", pkg])

install_packages()

import logging
for _lg in ["huggingface_hub", "datasets", "fsspec", "httpx", "pyarrow", "urllib3", "asyncio", "filelock", "paramiko"]:
    logging.getLogger(_lg).setLevel(logging.ERROR)

import warnings
warnings.filterwarnings("ignore")

import threading, resource, re, gc, csv
import concurrent.futures, traceback, glob, shutil, random
from datetime import datetime, timezone
from collections import defaultdict, deque
from itertools import islice

import requests, dns.resolver, psutil
import pyarrow.parquet as pq
from huggingface_hub import HfApi, hf_hub_download, snapshot_download

try:
    import socks
except ImportError:
    subprocess.check_call([sys.executable, "-m", "pip", "install", "-q", "pysocks"])
    import socks

try:
    import paramiko
except ImportError:
    paramiko = None

threading.stack_size(256 * 1024)
try:
    _soft, _hard = resource.getrlimit(resource.RLIMIT_NOFILE)
    resource.setrlimit(resource.RLIMIT_NOFILE, (min(65536, _hard), _hard))
except Exception:
    pass

CLEAR_SCREEN = "\033[2J\033[H"
STOP_FILE = "/tmp/veriscope_validator_stop"
MAX_EXECUTION_SECONDS = 5 * 3600 + 40 * 60

GLOBAL_HF_SEMAPHORE = threading.Semaphore(16)
GLOBAL_FILEWRITE_SEMAPHORE = threading.Semaphore(32)
UNKNOWN_FILE_LOCK = threading.Lock()
GLOBAL_IP_REG_LOCK = threading.Lock()

HF_LOGS_REPO = "Valter3B/Campaign_Logs"
HF_TRADER_REPO = "Valter3B/Trader_Emails"
HF_ARACLOUD_REPO = "Valter3B/aracloud-servers"

EMAILS_JANELA_ENVIO = 50_000
WORKERS_DOWNLOAD = 32
WORKERS_MX = 64
SNAPSHOT_MAX_WORKERS = 16
APAGAR_PARQUETS_APOS_USO = True
USAR_SNAPSHOT_PRIMEIRO = True

SMTP_TIMEOUT = 15
SMTP_TIMEOUT_ASIATICO = 30
SMTP_RECV_TIMEOUT = 30
DELAY_ENTRE_RCPT = 0.3
MAX_RCPT_POR_CONEXAO = 100
ESPERA_POOL_ANTES_ENVIO = 300

MAX_RETRY_ATTEMPTS = 4
RETRY_BACKOFF_BASE = 30
RETRY_BACKOFF_MULTIPLIER = 2.0

CHECKPOINT_SAVE_INTERVAL = 1000
CHECKPOINT_TIME_INTERVAL = 3600

ARACLOUD_AUTH_URL = "https://vhi.servermania.com:5000/v3"
MAX_IPS_POR_CONTA = 1
SSH_CONNECT_TIMEOUT = 15
SSH_TUNNEL_TIMEOUT = 15

GREYLIST_DELAY_1 = 120
GREYLIST_DELAY_2 = 240
GREYLIST_MAX_TENTATIVAS = 3
RATE_REDUCAO_452 = 0.75
RATE_INCREM_SUCESSO = 5
TAXA_SUCESSO_AUMENTAR = 0.90

ARACLOUD_MGR_SINGLETON = None
SMTP_RAW_UPLOAD_INTERVAL = 7200

RCPT_LIMITS = {
    "telkomsa.net": 1715, "rock.com": 2126, "walla.com": 1908,
    "sprintpcs.com": 1000, "pisem.net": 1000, "oranga.fr": 1000,
    "bebo.com": 100, "cemsmail.org": 100, "dreamwiz.com": 100,
    "google.com": 100, "googlemail.com": 100, "youtube.com": 100,
    "bk.ru": 100, "inbox.ru": 100, "list.ru": 100, "mail.ru": 100,
    "ukr.net": 100, "yahoo.co.jp": 100, "nate.com": 77, "yeah.net": 79,
    "telus.net": 75, "student.gccisd.net": 47, "amorki.pl": 67,
    "poczta.onet.pl": 48, "onet.eu": 48, "onet.pl": 48, "op.pl": 48,
    "freemail.hu": 45, "myemailboxmail.com": 50, "trbvm.com": 50,
    "ya.ru": 36, "qq.com": 33, "vip.qq.com": 30, "foxmail.com": 30,
    "naver.com": 29, "eyou.com": 30, "email.cz": 32, "hot.com": 22,
    "breakthru.com": 20, "clear.net.nz": 20, "pchome.com.tw": 20,
    "yandex.com": 16, "poczta.pl": 13, "terra.com.br": 13,
    "yandex.ru": 11, "dodgeit.com": 10,
    "seznam.cz": 2, "gmail.com": 2, "interia.eu": 2, "interia.pl": 2,
    "poczta.fm": 8, "21cn.com": 3, "docomo.ne.jp": 3, "gaggle.net": 1,
}
RCPT_DEFAULT = 50

PROVEDORES_66_TESTADOS = {
    "telkomsa.net", "rock.com", "walla.com", "sprintpcs.com", "pisem.net",
    "oranga.fr", "bebo.com", "cemsmail.org", "dreamwiz.com", "google.com",
    "googlemail.com", "youtube.com", "bk.ru", "inbox.ru", "list.ru",
    "mail.ru", "ukr.net", "yahoo.co.jp", "nate.com", "yeah.net",
    "telus.net", "student.gccisd.net", "amorki.pl", "poczta.onet.pl",
    "onet.eu", "onet.pl", "op.pl", "freemail.hu", "myemailboxmail.com",
    "trbvm.com", "ya.ru", "qq.com", "vip.qq.com", "foxmail.com",
    "naver.com", "eyou.com", "email.cz", "hot.com", "breakthru.com",
    "clear.net.nz", "pchome.com.tw", "yandex.com", "poczta.pl",
    "terra.com.br", "yandex.ru", "dodgeit.com", "seznam.cz", "gmail.com",
    "interia.eu", "interia.pl", "poczta.fm", "libero.it", "virgilio.it",
    "live.co.uk", "yandex.net", "vipmail.net", "clearwire.net", "i.ua",
    "rambler.ru", "love.com", "univision.com", "qip.ru", "21cn.com",
    "docomo.ne.jp", "gaggle.net",
}
PROVEDORES_USAVEIS = list(PROVEDORES_66_TESTADOS)
PROVEDORES_GREYLIST = {"seznam.cz", "gmail.com", "i.ua", "amorki.pl", "poczta.onet.pl"}
PROVEDORES_ASIATICOS = {
    "naver.com", "nate.com", "dreamwiz.com", "qq.com", "foxmail.com",
    "vip.qq.com", "yeah.net", "21cn.com", "eyou.com", "docomo.ne.jp",
    "yahoo.co.jp", "pchome.com.tw",
}

# ============================================================
# [F1] CAMINHOS DINAMICOS (Colab + GitHub Actions)
# ============================================================
def _obter_base_dir():
    candidatos = []
    gh_ws = os.environ.get("GITHUB_WORKSPACE")
    if gh_ws:
        candidatos.append(gh_ws)
    candidatos.append("/content")
    try:
        candidatos.append(os.path.expanduser("~"))
    except Exception:
        pass
    candidatos.append("/tmp")
    for c in candidatos:
        try:
            os.makedirs(c, exist_ok=True)
            teste = os.path.join(c, ".veriscope_write_test_" + str(os.getpid()))
            with open(teste, "w") as f:
                f.write("ok")
            os.remove(teste)
            return c
        except Exception:
            continue
    return "/tmp"

_BASE = _obter_base_dir()
print("[PATHS] Diretorio base: " + _BASE, flush=True)

BASE_LOCAL = os.path.join(_BASE, "validator_v1")
DIR_EMAILS = os.path.join(_BASE, "emails_db")
DIR_ARACLOUD = os.path.join(_BASE, "aracloud")
LOG_DIR = os.path.join(BASE_LOCAL, "logs")
DIR_REPO = os.path.join(_BASE, "trader_repo")

UNKNOWN_FILE_LOCAL = os.path.join(BASE_LOCAL, "user_unknowns_acumulado.csv")
SAIDA_UNKNOWN = os.path.join(_BASE, "user_unknowns_final.csv")
SMTP_RAW_LOG = os.path.join(LOG_DIR, "smtp_raw.txt")

CP_FASES = os.path.join(BASE_LOCAL, "cp_fases.json")
CP_PROVEDORES = os.path.join(BASE_LOCAL, "cp_provedores.json")
CP_SMTP = os.path.join(BASE_LOCAL, "cp_validacao.json")
CP_CONFIG = os.path.join(BASE_LOCAL, "cp_config.json")
CP_ARACLOUD = os.path.join(BASE_LOCAL, "cp_aracloud.json")
CP_RATE_LIMITS = os.path.join(BASE_LOCAL, "cp_rate_limits.json")

FASES_OBRIGATORIAS_ANTES_VALIDACAO = [
    "FASE0_IP", "FASE1_SENDERS", "FASE2B_MX", "FASE25_ARACLOUD"
]

_HOSTNAME_IP_CACHE = {}
_HOSTNAME_IP_CACHE_LOCK = threading.Lock()
_HOSTNAME_CACHE_TTL = 300

def resolver_hostname_para_ip(hostname):
    if not hostname:
        return None
    try:
        ipaddress.ip_address(hostname)
        return hostname
    except ValueError:
        pass
    with _HOSTNAME_IP_CACHE_LOCK:
        entry = _HOSTNAME_IP_CACHE.get(hostname)
        if entry:
            ip, ts = entry
            if time.time() - ts < _HOSTNAME_CACHE_TTL:
                return ip
    try:
        ip = socket.gethostbyname(hostname)
        with _HOSTNAME_IP_CACHE_LOCK:
            _HOSTNAME_IP_CACHE[hostname] = (ip, time.time())
        return ip
    except socket.gaierror:
        try:
            answers = dns.resolver.resolve(hostname, 'A')
            if answers:
                ip = str(answers[0])
                with _HOSTNAME_IP_CACHE_LOCK:
                    _HOSTNAME_IP_CACHE[hostname] = (ip, time.time())
                return ip
        except Exception:
            pass
    return None

def diagnostico_ambiente_hf():
    print("\n" + "=" * 80, flush=True)
    print("🔍 DIAGNOSTICO DE AMBIENTE E AUTENTICACAO HUGGING FACE", flush=True)
    print("=" * 80 + "\n", flush=True)
    hf_token = os.environ.get("HF_TOKEN", "")
    print("[ENV] HF_TOKEN existe: " + ("SIM" if hf_token else "NAO"), flush=True)
    print("[ENV] HF_TOKEN length: " + str(len(hf_token)), flush=True)
    print("[HF HUB] A testar api.whoami()...", flush=True)
    try:
        api = HfApi(token=hf_token if hf_token else None)
        info = api.whoami()
        print("[HF HUB] whoami() SUCCESS. User: " + str(info.get('name')), flush=True)
    except Exception as e:
        print("[HF HUB] whoami() FAILED: " + type(e).__name__ + ": " + str(e), flush=True)
        traceback.print_exc()
    print("=" * 80 + "\n", flush=True)

class CheckpointManager:
    def __init__(self):
        self.locks = {
            "fases": threading.Lock(), "provedores": threading.Lock(),
            "smtp": threading.Lock(), "config": threading.Lock(),
            "aracloud": threading.Lock(), "rate_limits": threading.Lock()
        }
        self.states = {
            "fases": {}, "provedores": {},
            "smtp": {"smtp_tentativas": 0, "smtp_aceites": 0, "smtp_rejeitados": 0, "smtp_user_unknown": 0,
                     "smtp_erros": 0, "smtp_conexoes": 0, "smtp_via_proxy": 0, "smtp_via_colab": 0,
                     "smtp_4xx": 0, "smtp_5xx": 0, "smtp_retries": 0, "smtp_abandonados": 0,
                     "provedor_index": {}, "por_provedor": {}, "por_ip": {}},
            "config": {"exec_id": None, "ip_colab": None, "start_time": None, "last_save": None, "status": "NEW"},
            "aracloud": {"contas": {}, "ips_usados_hoje": [], "data_ultimo_reset": None},
            "rate_limits": {"aprendidos": {}},
        }
        self.paths = {
            "fases": CP_FASES, "provedores": CP_PROVEDORES, "smtp": CP_SMTP,
            "config": CP_CONFIG, "aracloud": CP_ARACLOUD, "rate_limits": CP_RATE_LIMITS
        }
        os.makedirs(BASE_LOCAL, exist_ok=True)
        self._carregar_tudo()

    def _carregar_tudo(self):
        for nome, path in self.paths.items():
            if os.path.exists(path):
                try:
                    with open(path, "r", encoding="utf-8") as f:
                        dados = json.load(f)
                    if isinstance(dados, dict):
                        if nome == "config":
                            for k, v in self.states[nome].items():
                                if k not in dados:
                                    dados[k] = v
                        if nome in ("smtp", "aracloud", "rate_limits"):
                            base = self.states[nome]
                            for k, v in dados.items():
                                base[k] = v
                        else:
                            self.states[nome] = dados
                    print("[CHECKPOINT] Carregado local: " + nome, flush=True)
                except Exception as e:
                    print("[CHECKPOINT] AVISO ao carregar " + nome + ": " + str(e)[:100], flush=True)

    def _salvar_um_locked(self, nome):
        try:
            path = self.paths[nome]
            tmp = path + ".tmp"
            with GLOBAL_FILEWRITE_SEMAPHORE:
                with open(tmp, "w", encoding="utf-8") as f:
                    json.dump(self.states[nome], f, indent=2, ensure_ascii=False)
            os.replace(tmp, path)
            return True
        except Exception as e:
            debug_log("checkpoint salvar " + nome + ": " + str(e))
            return False

    def _salvar_um(self, nome):
        with self.locks[nome]:
            return self._salvar_um_locked(nome)

    def existe_checkpoint(self):
        try:
            return os.path.exists(CP_CONFIG) and os.path.getsize(CP_CONFIG) > 10
        except Exception:
            return False

    def atualizar_fase(self, chave, ok, detalhe=""):
        with self.locks["fases"]:
            self.states["fases"][chave] = {"ok": bool(ok), "detalhe": str(detalhe)[:200], "ts": datetime.now().isoformat()}
        self._salvar_um_locked("fases")

    def fase_completa(self, chave):
        with self.locks["fases"]:
            return self.states["fases"].get(chave, {}).get("ok", False)

    def fases_faltantes(self, lista_obrigatoria):
        faltam = []
        with self.locks["fases"]:
            for f in lista_obrigatoria:
                if not self.states["fases"].get(f, {}).get("ok", False):
                    faltam.append(f)
        return faltam

    def registrar_provedor_baixado(self, provedor, total_emails, total_parquets):
        with self.locks["provedores"]:
            self.states["provedores"][provedor] = {"emails": total_emails, "parquets": total_parquets, "concluido": True, "ts": datetime.now().isoformat()}
        self._salvar_um_locked("provedores")

    def obter_provedores_baixados(self):
        with self.locks["provedores"]:
            return [p for p, info in self.states["provedores"].items() if info.get("concluido")]

    def salvar_smtp_stats(self, stats_dict):
        with self.locks["smtp"]:
            for k, v in stats_dict.items():
                if k not in ("provedor_index", "por_provedor", "por_ip"):
                    self.states["smtp"][k] = v
        self._salvar_um_locked("smtp")

    def atualizar_provedor_index(self, provedor, offset, aceites, concluido=False, total_linhas=0):
        with self.locks["smtp"]:
            if "provedor_index" not in self.states["smtp"]:
                self.states["smtp"]["provedor_index"] = {}
            self.states["smtp"]["provedor_index"][provedor] = {
                "offset": offset, "aceites": aceites, "concluido": concluido,
                "total_linhas": total_linhas, "ts": datetime.now().isoformat()
            }
        self._salvar_um_locked("smtp")

    def obter_provedor_index(self, provedor):
        with self.locks["smtp"]:
            val = self.states["smtp"].get("provedor_index", {}).get(provedor, None)
            return dict(val) if isinstance(val, dict) else val

    def salvar_por_provedor(self, por_provedor):
        with self.locks["smtp"]:
            self.states["smtp"]["por_provedor"] = por_provedor
        self._salvar_um_locked("smtp")

    def obter_por_provedor(self):
        with self.locks["smtp"]:
            return dict(self.states["smtp"].get("por_provedor", {}))

    def obter_smtp_stats(self):
        with self.locks["smtp"]:
            return {k: self.states["smtp"].get(k, 0) for k in
                    ["smtp_tentativas", "smtp_aceites", "smtp_rejeitados", "smtp_user_unknown", "smtp_erros",
                     "smtp_conexoes", "smtp_via_proxy", "smtp_via_colab", "smtp_4xx", "smtp_5xx",
                     "smtp_retries", "smtp_abandonados"]}

    def salvar_config(self, exec_id, ip_colab, status="RUNNING"):
        with self.locks["config"]:
            self.states["config"]["exec_id"] = exec_id
            self.states["config"]["ip_colab"] = ip_colab
            self.states["config"]["status"] = status
            if self.states["config"].get("start_time") is None:
                self.states["config"]["start_time"] = datetime.now().isoformat()
            self.states["config"]["last_save"] = datetime.now().isoformat()
        self._salvar_um_locked("config")

    def obter_config(self):
        with self.locks["config"]:
            return dict(self.states["config"])

    def salvar_aracloud(self, contas, ips_usados_hoje, data_reset):
        with self.locks["aracloud"]:
            self.states["aracloud"]["contas"] = contas
            self.states["aracloud"]["ips_usados_hoje"] = list(ips_usados_hoje)
            self.states["aracloud"]["data_ultimo_reset"] = data_reset
        self._salvar_um_locked("aracloud")

    def obter_aracloud(self):
        with self.locks["aracloud"]:
            return dict(self.states["aracloud"])

    def salvar_rate_limits(self, rate_limits):
        with self.locks["rate_limits"]:
            self.states["rate_limits"]["aprendidos"] = dict(rate_limits)
        self._salvar_um_locked("rate_limits")

    def obter_rate_limits(self):
        with self.locks["rate_limits"]:
            return dict(self.states["rate_limits"].get("aprendidos", {}))

    def salvar_tudo(self):
        for nome in self.paths.keys():
            self._salvar_um(nome)

CHECKPOINT = CheckpointManager()

GLOBAL = {}
LOG_FILE = None
SMTP_LOG = None
DEBUG_LOG = None

PROVEDOR_EM_USO = set()
PROVEDOR_EM_USO_LOCK = threading.Lock()

def reclamar_provedor(prov):
    with PROVEDOR_EM_USO_LOCK:
        if prov in PROVEDOR_EM_USO:
            return False
        PROVEDOR_EM_USO.add(prov)
        return True

def libertar_provedor(prov):
    with PROVEDOR_EM_USO_LOCK:
        PROVEDOR_EM_USO.discard(prov)

def reset_global_state():
    global GLOBAL
    execution_id = "val_" + str(int(time.time())) + "_" + str(random.randint(1000, 9999))
    GLOBAL.clear()
    GLOBAL.update({
        "exec_id": execution_id, "monitor_running": True, "start_time": time.time(),
        "log_buffer": deque(maxlen=12), "stats_lock": threading.Lock(), "emergency_stop": False,
        "ip_colab": None, "fase_atual": "INICIO", "fase_inicio": time.time(), "fases": {},
        "pq_total": 0, "pq_downloaded": 0, "pq_falhados": 0,
        "prov_total": 0, "prov_processed": 0, "emails_read": 0, "mx_found": 0,
        "snapshot_ok": False, "repo_files_cache": None,
        "smtp_tentativas": 0, "smtp_aceites": 0, "smtp_rejeitados": 0, "smtp_user_unknown": 0,
        "smtp_erros": 0, "smtp_conexoes": 0, "smtp_via_proxy": 0, "smtp_via_colab": 0,
        "smtp_4xx": 0, "smtp_5xx": 0, "smtp_retries": 0, "smtp_abandonados": 0,
        "hs_ok": 0, "hs_fail_timeout": 0, "hs_fail_reject": 0, "hs_fail_conn": 0,
        "hs_fail_tls_required": 0, "hs_fail_channel": 0, "hs_fallback_direct": 0,
        "smtp_tail": deque(maxlen=8), "smtp_respostas_provedores": deque(maxlen=15),
        "smtp_aceites_ultima_checkpoint": 0, "provs_concluidos": 0, "prov_total_validacao": 0,
        "rcpt_aprendido": {}, "rcpt_lock": threading.Lock(), "por_provedor": {},
        "por_provedor_lock": threading.Lock(), "provedores_concluidos_set": set(),
        "senders": [], "logs_uploaded": False,
        "user_unknowns": set(), "user_unknowns_lock": threading.Lock(),
        "checkpoint_loaded": False, "modo_recuperacao": False, "status": "NEW",
        "ultimo_checkpoint_tempo": time.time(), "aracloud_contas": {}, "aracloud_lock": threading.Lock(),
        "aracloud_ips_ativos": [], "aracloud_ips_usados_hoje": set(), "aracloud_data_reset": None,
        "aracloud_clients_ssh": {}, "smtp_via_aracloud": 0, "workers": [], "workers_lock": threading.Lock(),
        "workers_ativos": 0, "greylist_queue": {}, "greylist_lock": threading.Lock(),
        "rate_limits_aprendidos": dict(RCPT_LIMITS), "rate_limits_lock": threading.Lock(),
        "smtp_raw_uploads": 0,
        "retry_attempts_map": {}, "greylist_attempts_map": {}, "_fase2c_provedores": [],
        "vps_quarantine": {}, "vps_quarantine_lock": threading.Lock(),
        "provedor_cooldown": {}, "cooldown_lock": threading.Lock(),
    })
    return execution_id

def obter_batch_size(provedor):
    with GLOBAL["rate_limits_lock"]:
        return GLOBAL["rate_limits_aprendidos"].get(provedor, RCPT_DEFAULT)

def adaptar_batch_size(provedor, resultado):
    with GLOBAL["rate_limits_lock"]:
        limite_atual = GLOBAL["rate_limits_aprendidos"].get(provedor, RCPT_DEFAULT)
        max_safe = RCPT_LIMITS.get(provedor, RCPT_DEFAULT)
        if resultado.get("too_many_at"):
            novo_limite = int(resultado["too_many_at"] * RATE_REDUCAO_452)
            GLOBAL["rate_limits_aprendidos"][provedor] = max(5, novo_limite)
            return GLOBAL["rate_limits_aprendidos"][provedor], "reduzido"
        taxa = resultado.get("success_rate", 0)
        if taxa > TAXA_SUCESSO_AUMENTAR:
            novo_limite = min(limite_atual + RATE_INCREM_SUCESSO, max_safe)
            GLOBAL["rate_limits_aprendidos"][provedor] = novo_limite
            return novo_limite, "aumentado"
        if taxa < 0.50:
            GLOBAL["rate_limits_aprendidos"][provedor] = max(5, limite_atual // 2)
            return GLOBAL["rate_limits_aprendidos"][provedor], "metade"
        return limite_atual, "mantido"

def limpar_logs_antigos(preservar_checkpoints=True, preservar_saida=False):
    if os.path.exists(LOG_DIR):
        shutil.rmtree(LOG_DIR, ignore_errors=True)
    os.makedirs(LOG_DIR, exist_ok=True)
    if not preservar_checkpoints:
        if os.path.exists(DIR_EMAILS):
            for f in glob.glob(os.path.join(DIR_EMAILS, "*.txt")):
                try:
                    os.remove(f)
                except Exception:
                    pass
    else:
        os.makedirs(DIR_EMAILS, exist_ok=True)
        dizer("  [PRESERVACAO] Ficheiros .txt de emails preservados (modo recuperacao)")
    os.makedirs(DIR_ARACLOUD, exist_ok=True)
    os.makedirs(BASE_LOCAL, exist_ok=True)
    if not preservar_saida:
        try:
            if os.path.exists(SAIDA_UNKNOWN):
                os.remove(SAIDA_UNKNOWN)
        except Exception:
            pass

def excepthook_cru(exc_type, exc_value, exc_traceback):
    if LOG_FILE:
        try:
            with open(LOG_FILE, "a", encoding="utf-8") as f:
                f.write("\n=== ERRO NAO TRATADO ===\n")
                traceback.print_exception(exc_type, exc_value, exc_traceback, file=f)
        except Exception:
            pass
    try:
        CHECKPOINT.salvar_tudo()
    except Exception:
        pass
    sys.__excepthook__(exc_type, exc_value, exc_traceback)

sys.excepthook = excepthook_cru

def dizer(msg, save=True):
    if not GLOBAL:
        print(msg, flush=True)
        return
    ts = datetime.now().strftime("%H:%M:%S")
    line = "[" + ts + "] " + str(msg)
    try:
        GLOBAL["log_buffer"].append(line)
    except Exception:
        pass
    print(line, flush=True)
    if save and LOG_FILE:
        try:
            with GLOBAL_FILEWRITE_SEMAPHORE:
                with open(LOG_FILE, "a", encoding="utf-8") as f:
                    f.write(line + "\n")
        except Exception:
            pass

def smtp_log(msg):
    if not SMTP_LOG:
        return
    ts = datetime.now().strftime("%H:%M:%S.%f")[:-3]
    try:
        with GLOBAL_FILEWRITE_SEMAPHORE:
            with open(SMTP_LOG, "a", encoding="utf-8") as f:
                f.write("[" + ts + "] " + str(msg) + "\n")
    except Exception:
        pass

def smtp_log_raw(worker_id, ip, provedor, msg):
    try:
        if not os.path.exists(LOG_DIR):
            os.makedirs(LOG_DIR, exist_ok=True)
        ts = datetime.now().strftime("%Y-%m-%d %H:%M:%S.%f")[:-3]
        linha = "[" + ts + "] [" + str(worker_id or "---") + "] [" + str(ip or "---") + "] [" + str(provedor or "---") + "] " + str(msg)
        with GLOBAL_FILEWRITE_SEMAPHORE:
            with open(SMTP_RAW_LOG, "a", encoding="utf-8") as f:
                f.write(linha + "\n")
        if GLOBAL and "smtp_tail" in GLOBAL:
            GLOBAL["smtp_tail"].append("[" + str(worker_id or "---") + "/" + str(ip or "---") + "] " + str(msg)[:60])
        if GLOBAL and "smtp_respostas_provedores" in GLOBAL:
            msg_str = str(msg)
            if any(kw in msg_str for kw in ["<-", "Banner:", "EHLO", "MAIL FROM", "RCPT", "250", "450", "451", "452", "550", "554", "421", "530", "REJEITADO", "TIMEOUT", "FALHOU", "erro", "UNKNOWN"]):
                GLOBAL["smtp_respostas_provedores"].append("[" + str(provedor or "---") + "/" + str(worker_id or "---") + "] " + msg_str[:80])
    except Exception as e:
        debug_log("smtp_log_raw: " + str(e))

def debug_log(msg):
    if not DEBUG_LOG:
        return
    ts = datetime.now().strftime("%H:%M:%S.%f")[:-3]
    try:
        with GLOBAL_FILEWRITE_SEMAPHORE:
            with open(DEBUG_LOG, "a", encoding="utf-8") as f:
                f.write("[" + ts + "] " + str(msg) + "\n")
    except Exception:
        pass

def upload_all_checkpoints_to_hf():
    dizer("[HF SYNC] A enviar checkpoints e resultados para HuggingFace...")
    try:
        api = HfApi(token=HF_TOKEN)
        for nome, path in CHECKPOINT.paths.items():
            if os.path.exists(path):
                try:
                    api.upload_file(path_or_fileobj=path, path_in_repo="checkpoints_validator/" + nome + ".json", repo_id=HF_LOGS_REPO, repo_type="dataset", token=HF_TOKEN)
                except Exception as e:
                    debug_log("HF upload " + nome + ": " + str(e)[:100])
        if os.path.exists(UNKNOWN_FILE_LOCAL):
            try:
                api.upload_file(path_or_fileobj=UNKNOWN_FILE_LOCAL, path_in_repo="blacklists/user_unknowns_acumulado.csv", repo_id=HF_LOGS_REPO, repo_type="dataset", token=HF_TOKEN)
            except Exception as e:
                debug_log("HF upload unknowns: " + str(e)[:100])
        dizer("[HF SYNC] Upload concluido.")
    except Exception as e:
        dizer("[HF SYNC] ERRO geral: " + str(e)[:100])

def download_all_checkpoints_from_hf():
    dizer("[HF SYNC] A baixar checkpoints do validator do HuggingFace...")
    try:
        for nome, path in CHECKPOINT.paths.items():
            try:
                local = hf_hub_download(repo_id=HF_LOGS_REPO, filename="checkpoints_validator/" + nome + ".json", repo_type="dataset", token=HF_TOKEN, force_download=True)
                os.makedirs(os.path.dirname(path) or ".", exist_ok=True)
                shutil.copy(local, path)
                dizer("  Baixado: " + nome)
            except Exception:
                pass
    except Exception as e:
        dizer("[HF SYNC] ERRO geral no download: " + str(e)[:100])

def trigger_next_run():
    pat = os.environ.get("GITHUB_PAT")
    repo = os.environ.get("GITHUB_REPOSITORY")
    if not pat or not repo:
        dizer("[AUTO-RESTART] Sem GITHUB_PAT ou GITHUB_REPOSITORY. Skip.")
        return
    url = "https://api.github.com/repos/" + repo + "/actions/workflows/validator_run.yml/dispatches"
    headers = {"Authorization": "token " + pat, "Accept": "application/vnd.github.v3+json"}
    try:
        r = requests.post(url, headers=headers, json={"ref": "main"}, timeout=30)
        if r.status_code in (200, 204):
            dizer("[AUTO-RESTART] Proxima run disparada com sucesso!")
        else:
            dizer("[AUTO-RESTART] Falha HTTP " + str(r.status_code) + ": " + r.text[:100])
    except Exception as e:
        dizer("[AUTO-RESTART] Excecao: " + str(e)[:100])

def definir_fase(nome):
    GLOBAL["fase_atual"] = nome
    GLOBAL["fase_inicio"] = time.time()
    dizer("=" * 68)
    dizer(">>> " + nome)
    dizer("=" * 68)

def marcar_fase(chave, ok, detalhe=""):
    try:
        with GLOBAL["stats_lock"]:
            GLOBAL["fases"][chave] = {"ok": bool(ok), "detalhe": str(detalhe)[:180], "ts": datetime.now().strftime("%H:%M:%S")}
    except Exception:
        pass
    CHECKPOINT.atualizar_fase(chave, ok, detalhe)
    dizer(("[OK] " if ok else "[FALHOU] ") + chave + " -> " + str(detalhe)[:150])

def validar_fase2c_no_disco(provedores):
    if not provedores:
        return 0, False
    ficheiros_ok = 0
    for p in provedores:
        path_p = os.path.join(DIR_EMAILS, p + ".txt")
        try:
            if os.path.exists(path_p) and os.path.getsize(path_p) > 0:
                ficheiros_ok += 1
        except Exception:
            pass
    # [F2] Basta 1 ficheiro para considerar OK
    return ficheiros_ok, ficheiros_ok > 0

def fases_faltantes_para_validacao():
    faltam = CHECKPOINT.fases_faltantes(FASES_OBRIGATORIAS_ANTES_VALIDACAO)
    return faltam

def fase_ja_completa(chave):
    return CHECKPOINT.fase_completa(chave)

def espaco_disco_livre_gb(path=None):
    if path is None:
        path = _BASE
    try:
        st = os.statvfs(path)
        return (st.f_bavail * st.f_frsize) / float(1024 ** 3)
    except Exception:
        return -1.0

def render_dashboard_text():
    if not GLOBAL:
        return
    el = max(0.001, time.time() - GLOBAL["start_time"])
    h, m, s = int(el // 3600), int((el % 3600) // 60), int(el % 60)
    with GLOBAL["stats_lock"]:
        validos = GLOBAL["smtp_aceites"]
        tentativas = GLOBAL["smtp_tentativas"]
        rejeitados = GLOBAL["smtp_rejeitados"]
        user_unknown = GLOBAL["smtp_user_unknown"]
        erros = GLOBAL["smtp_erros"]
        conexoes = GLOBAL["smtp_conexoes"]
        via_aracloud = GLOBAL.get("smtp_via_aracloud", 0)
        s_4xx = GLOBAL.get("smtp_4xx", 0)
        s_5xx = GLOBAL.get("smtp_5xx", 0)
        retries = GLOBAL.get("smtp_retries", 0)
        abandonados = GLOBAL.get("smtp_abandonados", 0)
        raw_up = GLOBAL.get("smtp_raw_uploads", 0)
        provs_conc = GLOBAL["provs_concluidos"]
        prov_tot = GLOBAL["prov_total_validacao"]
    taxa_total = validos / max(1, tentativas) * 100
    disco = espaco_disco_livre_gb()
    disco_str = ("{:.0f}GB".format(disco)) if disco >= 0 else "?"
    modo = "REC" if GLOBAL.get("modo_recuperacao") else "NEW"
    greylist_pend = 0
    try:
        with GLOBAL["greylist_lock"]:
            agora = time.time()
            for _prov, itens in GLOBAL.get("greylist_queue", {}).items():
                greylist_pend += sum(1 for it in itens if it.get("retry_em", 0) > agora)
    except Exception:
        pass
    with GLOBAL["user_unknowns_lock"]:
        uk_count = len(GLOBAL.get("user_unknowns", set()))
    with GLOBAL["workers_lock"]:
        workers_ativos = GLOBAL.get("workers_ativos", 0)
    with GLOBAL["vps_quarantine_lock"]:
        n_quarantine = len(GLOBAL.get("vps_quarantine", {}))

    print(CLEAR_SCREEN, end="", flush=True)
    print("=" * 78, flush=True)
    print("  VERISCOPE VALIDATOR RCPT-ONLY | " + modo + " | {:02d}:{:02d}:{:02d} | {}".format(h, m, s, disco_str), flush=True)
    print("  STATUS: " + str(GLOBAL.get("status", "UNKNOWN")), flush=True)
    print("  FASE: " + str(GLOBAL.get("fase_atual", "?"))[:70], flush=True)
    print("-" * 78, flush=True)
    print("  IP: {} | Emails: {:,} | MXs: {}".format(str(GLOBAL.get('ip_colab') or "---"), GLOBAL.get('emails_read', 0), GLOBAL.get('mx_found', 0)), flush=True)
    print("  IPs Aracloud: {} | Workers: {} | Greylist pend: {} | Quar: {}".format(
        len(GLOBAL.get("aracloud_ips_ativos", [])), workers_ativos, greylist_pend, n_quarantine), flush=True)
    print("-" * 78, flush=True)
    print("  RCPT tentados: {:,} | Validos(250): {:,} ({:.1f}%) | Con: {:,}".format(tentativas, validos, taxa_total, conexoes), flush=True)
    print("  UNKNOWN(550): {:,} | Blacklist total: {:,}".format(user_unknown, uk_count), flush=True)
    print("  Temp: {:,} | Rej: {:,} | Erros: {:,} | 4xx: {:,} | 5xx: {:,} | Retry: {:,} | Aband: {:,}".format(
        GLOBAL.get("smtp_retries", 0), rejeitados, erros, s_4xx, s_5xx, retries, abandonados), flush=True)
    print("  Via Aracloud: {:,} | Uploads raw: {:,} | Concluidos: {}/{}".format(via_aracloud, raw_up, provs_conc, prov_tot), flush=True)
    print("-" * 78, flush=True)
    logs = list(GLOBAL.get("log_buffer", []))[-4:]
    for log in logs:
        print("  " + log[:76], flush=True)
    print("-" * 78, flush=True)
    respostas = list(GLOBAL.get("smtp_respostas_provedores", []))[-4:]
    for resp in respostas:
        print("  " + resp[:76], flush=True)
    print("=" * 78, flush=True)

def monitor_live():
    exec_id_local = GLOBAL.get("exec_id")
    while GLOBAL.get("monitor_running") and not GLOBAL.get("emergency_stop"):
        if GLOBAL.get("exec_id") != exec_id_local:
            break
        try:
            render_dashboard_text()
        except Exception:
            pass
        time.sleep(10)

def keep_alive_thread():
    while GLOBAL.get("monitor_running"):
        try:
            with open("/tmp/keepalive_validator", "w") as f:
                f.write(str(time.time()))
        except Exception:
            pass
        time.sleep(30)

def time_limit_watcher():
    while GLOBAL.get("monitor_running") and not GLOBAL.get("emergency_stop"):
        elapsed = time.time() - GLOBAL["start_time"]
        if elapsed >= MAX_EXECUTION_SECONDS:
            dizer("[TIME LIMIT] 5h40m desta run atingidos. Iniciando shutdown inteligente...")
            GLOBAL["emergency_stop"] = True
            GLOBAL["status"] = "TIME_LIMIT_SHUTDOWN"
            time.sleep(5)
            try:
                salvar_checkpoint_smtp()
                CHECKPOINT.salvar_config(GLOBAL["exec_id"], GLOBAL.get("ip_colab"), status="TIME_LIMIT_SHUTDOWN")
                upload_unknowns_hf()
                upload_all_checkpoints_to_hf()
            except Exception as e:
                debug_log("Erro no shutdown: " + str(e))
            if GLOBAL.get("status") != "COMPLETED":
                trigger_next_run()
            dizer("[TIME LIMIT] Shutdown completo. A sair.")
            os._exit(0)
        time.sleep(30)

def periodic_checkpoint_thread():
    while GLOBAL.get("monitor_running") and not GLOBAL.get("emergency_stop"):
        time.sleep(CHECKPOINT_TIME_INTERVAL)
        if GLOBAL.get("emergency_stop"):
            break
        dizer("[CHECKPOINT 1h] A salvar estado completo...")
        try:
            salvar_checkpoint_smtp()
            CHECKPOINT.salvar_config(GLOBAL["exec_id"], GLOBAL.get("ip_colab"), status="RUNNING")
            upload_all_checkpoints_to_hf()
            GLOBAL["ultimo_checkpoint_tempo"] = time.time()
        except Exception as e:
            debug_log("Erro checkpoint 1h: " + str(e))

def upload_smtp_raw_periodico():
    dizer("[SMTP RAW UPLOAD] Thread iniciada - upload a cada " + str(SMTP_RAW_UPLOAD_INTERVAL // 60) + " minutos")
    while GLOBAL.get("monitor_running") and not GLOBAL.get("emergency_stop"):
        time.sleep(SMTP_RAW_UPLOAD_INTERVAL)
        if GLOBAL.get("emergency_stop"):
            break
        try:
            if os.path.exists(SMTP_RAW_LOG) and os.path.getsize(SMTP_RAW_LOG) > 0:
                api = HfApi(token=HF_TOKEN)
                ts = datetime.now().strftime('%Y%m%d_%H%M%S')
                path_in_repo = "live_smtp_raw/validator_smtp_raw_" + ts + ".txt"
                api.upload_file(path_or_fileobj=SMTP_RAW_LOG, path_in_repo=path_in_repo, repo_id=HF_LOGS_REPO, repo_type="dataset", token=HF_TOKEN)
                with GLOBAL["stats_lock"]:
                    GLOBAL["smtp_raw_uploads"] = GLOBAL.get("smtp_raw_uploads", 0) + 1
                dizer("[SMTP RAW] Upload #" + str(GLOBAL["smtp_raw_uploads"]) + " -> " + path_in_repo)
        except Exception as e:
            debug_log("upload_smtp_raw_periodico: " + str(e)[:200])

def watchdog_handshake():
    avisado = False
    while GLOBAL.get("monitor_running") and not GLOBAL.get("emergency_stop"):
        time.sleep(120)
        with GLOBAL["stats_lock"]:
            con = GLOBAL.get("smtp_conexoes", 0)
            tent = GLOBAL.get("smtp_tentativas", 0)
        if con >= 20 and tent == 0 and not avisado:
            avisado = True
            dizer("ALERTA: " + str(con) + " conexoes e 0 tentativas! O handshake esta a falhar 100%.")
            dizer("  Ver " + SMTP_RAW_LOG)
        elif tent > 0:
            avisado = False

def check_stop_file():
    if os.path.exists(STOP_FILE):
        dizer("[STOP FILE] Detectado " + STOP_FILE + ". Parando...")
        GLOBAL["emergency_stop"] = True
        return True
    return False

def obter_ip_colab():
    definir_fase("FASE 0 - IP do Colab + verificacao de blacklists")
    config = CHECKPOINT.obter_config()
    if config.get("ip_colab"):
        ip = config["ip_colab"]
        try:
            ipaddress.ip_address(ip)
            GLOBAL["ip_colab"] = ip
            dizer("  IP recuperado do checkpoint: " + ip)
            marcar_fase("FASE0_IP", True, "IP recuperado " + ip)
            return ip
        except Exception:
            pass
    servicos = ["https://api.ipify.org", "https://ifconfig.me/ip", "https://icanhazip.com", "https://ipinfo.io/ip", "https://checkip.amazonaws.com"]
    ips = []
    for url in servicos:
        try:
            r = requests.get(url, timeout=10, headers={"User-Agent": "Mozilla/5.0"})
            ip = r.text.strip()
            ipaddress.ip_address(ip)
            ips.append(ip)
        except Exception:
            pass
    if not ips:
        marcar_fase("FASE0_IP", False, "nenhum servico respondeu")
        raise RuntimeError("Nao foi possivel obter IP do Colab")
    ip = max(set(ips), key=ips.count)
    GLOBAL["ip_colab"] = ip
    marcar_fase("FASE0_IP", True, "IP " + ip)
    return ip

def verificar_blacklists(ip):
    dizer("A verificar blacklists do IP " + str(ip))
    reversed_ip = ".".join(ip.split(".")[::-1])
    listas = {"Spamhaus ZEN": "zen.spamhaus.org", "Spamhaus PBL": "pbl.spamhaus.org", "Barracuda": "b.barracudacentral.org", "SpamCop": "bl.spamcop.net"}
    listado = []
    for nome, zona in listas.items():
        try:
            dns.resolver.resolve(reversed_ip + "." + zona, "A")
            listado.append(nome)
        except Exception:
            pass
    if listado:
        dizer("AVISO: IP Colab listado em: " + ", ".join(listado))
    else:
        dizer("IP Colab limpo em " + str(len(listas)) + " listas")
    return listado

def download_hf_com_retry(repo_id, filename, repo_type, max_retries=4):
    ultima = None
    for tentativa in range(max_retries):
        if GLOBAL.get("emergency_stop"):
            raise RuntimeError("emergency_stop")
        try:
            with GLOBAL_HF_SEMAPHORE:
                return hf_hub_download(repo_id=repo_id, filename=filename, repo_type=repo_type, token=HF_TOKEN, etag_timeout=60)
        except Exception as e:
            ultima = e
            texto = str(e).lower()
            espera = 30 if ("429" in texto or "rate" in texto or "too many" in texto) else (2 ** tentativa)
            debug_log("hf retry " + str(tentativa + 1) + " " + filename + " : " + str(e)[:180])
            time.sleep(espera)
    raise ultima if ultima else RuntimeError("download_hf_com_retry falhou")

def carregar_senders():
    definir_fase("FASE 1 - Remetentes MAIL FROM (sem DKIM/DNS)")
    if fase_ja_completa("FASE1_SENDERS") and GLOBAL.get("senders"):
        dizer("  Fase 1 ja concluida - a reutilizar " + str(len(GLOBAL["senders"])) + " senders")
        return GLOBAL["senders"]
    p = download_hf_com_retry(HF_LOGS_REPO, "campaign_data/phase1_accounts_keys.csv", "dataset")
    with open(p, "r", encoding="utf-8") as f:
        rows = list(csv.DictReader(f))
    senders = []
    seen = set()
    for r in rows:
        se = (r.get("sender_email") or "").strip()
        dom = (r.get("domain") or "").strip()
        if "@" not in se:
            continue
        if se.lower() in seen:
            continue
        seen.add(se.lower())
        senders.append({
            "identity_id": (r.get("identity_id") or "").strip(),
            "sender_email": se,
            "domain": dom,
            "base": (r.get("base") or "").strip(),
        })
    senders = senders[:110]
    if not senders:
        senders = [{"identity_id": "fallback", "sender_email": "validator@veriscope-validator.net",
                    "domain": "veriscope-validator.net", "base": "validator"}]
    GLOBAL["senders"] = senders
    if not senders:
        marcar_fase("FASE1_SENDERS", False, "0 senders")
        raise RuntimeError("Nenhum sender valido carregado")
    marcar_fase("FASE1_SENDERS", True, str(len(senders)) + " senders MAIL FROM")
    return senders

def listar_ficheiros_repo():
    if GLOBAL.get("repo_files_cache"):
        return GLOBAL["repo_files_cache"]
    api = HfApi(token=HF_TOKEN)
    ultima = None
    for tentativa in range(4):
        try:
            with GLOBAL_HF_SEMAPHORE:
                todos = list(api.list_repo_files(HF_TRADER_REPO, repo_type="dataset"))
                GLOBAL["repo_files_cache"] = todos
                return todos
        except Exception as e:
            ultima = e
            debug_log("list_repo_files tentativa " + str(tentativa + 1) + ": " + str(e)[:200])
            time.sleep(10 * (tentativa + 1))
    raise ultima if ultima else RuntimeError("list_repo_files falhou")

def descobrir_provedores_reais():
    definir_fase("FASE 2B - Descoberta de provedores + resolucao de MX")
    todos = listar_ficheiros_repo()
    provs = set()
    for f in todos:
        if f.startswith("Trader_Emails/") and f.endswith(".parquet"):
            parts = f.split("/")
            if len(parts) >= 2 and parts[1]:
                provs.add(parts[1])
    provs = provs.intersection(PROVEDORES_66_TESTADOS)
    dizer("  " + str(len(provs)) + " provedores activos (filtrado para 66)")
    GLOBAL["prov_total"] = len(provs)
    if not provs:
        marcar_fase("FASE2B_MX", False, "0 provedores no repo")
        raise RuntimeError("Nenhum provedor encontrado em " + HF_TRADER_REPO)
    return sorted(provs)

def resolver_mx_um(prov):
    try:
        ans = dns.resolver.resolve(prov, 'MX')
        mxs = sorted([(r.preference, str(r.exchange).rstrip('.')) for r in ans])
        if mxs:
            return prov, [mm[1] for mm in mxs]
        return prov, None
    except Exception as e:
        debug_log("resolver_mx_um " + str(prov) + ": " + str(e)[:120])
        return prov, None

def resolver_mxs_paralelo(provedores):
    dizer("A resolver MX de " + str(len(provedores)) + " provedores...")
    out = {}
    trabalhadores = max(8, min(WORKERS_MX, len(provedores) or 1, 64))
    with concurrent.futures.ThreadPoolExecutor(max_workers=trabalhadores) as ex:
        for prov, mxs in ex.map(resolver_mx_um, provedores):
            if mxs:
                out[prov] = mxs
    with GLOBAL["stats_lock"]:
        GLOBAL["mx_found"] += len(out)
    dizer("Provedores com MX valido: " + str(len(out)))
    marcar_fase("FASE2B_MX", len(out) > 0, str(len(out)) + "/" + str(len(provedores)) + " com MX")
    return out

def _heartbeat_snapshot(evento_parar):
    ultimo = -1
    while not evento_parar.is_set():
        try:
            n = 0
            if os.path.isdir(DIR_REPO):
                for _r, _d, fs in os.walk(DIR_REPO):
                    for f in fs:
                        if f.endswith(".parquet"):
                            n += 1
            if n != ultimo:
                dizer("  ... snapshot em curso: " + str(n) + " parquets | livre " + "{:.1f}GB".format(espaco_disco_livre_gb()))
                ultimo = n
        except Exception:
            pass
        evento_parar.wait(30)

def baixar_snapshot_repo():
    if not USAR_SNAPSHOT_PRIMEIRO:
        return None
    padroes = ["Trader_Emails/", "Trader_Emails/*/", "Trader_Emails/*/*/", "Trader_Emails/*.parquet", "Trader_Emails/**/*.parquet"]
    os.makedirs(DIR_REPO, exist_ok=True)
    evento = threading.Event()
    hb = threading.Thread(target=_heartbeat_snapshot, args=(evento,), daemon=True)
    hb.start()
    resultado = None
    try:
        for tentativa in range(3):
            if GLOBAL.get("emergency_stop"):
                break
            try:
                dizer("  snapshot_download tentativa " + str(tentativa + 1) + "/3 ...")
                inicio = time.time()
                local = snapshot_download(
                    repo_id=HF_TRADER_REPO, repo_type="dataset", token=HF_TOKEN,
                    allow_patterns=padroes, local_dir=DIR_REPO,
                    max_workers=max(8, min(SNAPSHOT_MAX_WORKERS, 32)), etag_timeout=60
                )
                decorrido = time.time() - inicio
                contar = sum(1 for _r, _d, fs in os.walk(local or DIR_REPO) for f in fs if f.endswith(".parquet"))
                dizer("  Snapshot OK em " + "{:.0f}".format(decorrido) + "s (" + str(contar) + " parquets)")
                resultado = local or DIR_REPO
                GLOBAL["snapshot_ok"] = True
                break
            except Exception as e:
                dizer("  snapshot_download falhou: " + str(e)[:200])
                time.sleep(20 * (tentativa + 1))
    finally:
        evento.set()
    return resultado

def baixar_todos_emails_paralelo(provedores):
    definir_fase("FASE 2C - Download HuggingFace (snapshot) + extraccao de emails")
    os.makedirs(DIR_EMAILS, exist_ok=True)
    GLOBAL["_fase2c_provedores"] = list(provedores)
    livres = espaco_disco_livre_gb()
    dizer("  Espaco livre: " + "{:.1f}".format(livres) + " GB")
    ja_baixados = CHECKPOINT.obter_provedores_baixados()
    ja_baixados_reais = []
    for p in ja_baixados:
        path_p = os.path.join(DIR_EMAILS, p + ".txt")
        if os.path.exists(path_p) and os.path.getsize(path_p) > 0:
            ja_baixados_reais.append(p)
    if ja_baixados_reais:
        dizer("  Provedores com ficheiro NO DISCO: " + str(len(ja_baixados_reais)))
    else:
        dizer("  AVISO: nenhum ficheiro no disco. A re-baixar tudo.")
        ja_baixados_reais = []
    todos = listar_ficheiros_repo()
    por_prov = defaultdict(list)
    for f in todos:
        if f.endswith(".parquet") and f.startswith("Trader_Emails/"):
            parts = f.split("/")
            if len(parts) >= 2 and parts[1] in provedores:
                por_prov[parts[1]].append(f)
    args = [(p, por_prov[p]) for p in provedores if p in por_prov]
    GLOBAL["pq_total"] = sum(len(v) for v in por_prov.values())
    emails_recuperados = 0
    for p in ja_baixados_reais:
        path_p = os.path.join(DIR_EMAILS, p + ".txt")
        try:
            with open(path_p, "r", encoding="utf-8", errors="ignore") as f:
                n = sum(1 for _ in f)
            with GLOBAL["stats_lock"]:
                GLOBAL["emails_read"] += n
                GLOBAL["prov_processed"] += 1
                GLOBAL["pq_downloaded"] += len(por_prov.get(p, []))
            emails_recuperados += n
        except Exception:
            pass
    if emails_recuperados > 0:
        dizer("  Emails recuperados do disco: " + "{:,}".format(emails_recuperados))
    provedores_sem_ficheiro = [p for p in provedores if p not in ja_baixados_reais and p in por_prov]
    raiz_local = None
    if provedores_sem_ficheiro:
        dizer("  " + str(len(provedores_sem_ficheiro)) + " provedores precisam de download.")
        raiz_local = baixar_snapshot_repo()
    else:
        dizer("  Todos os provedores ja tem ficheiro. Snapshot nao necessario.")
    if raiz_local:
        itens_args = [(p, [(rel, os.path.join(raiz_local, rel) if os.path.exists(os.path.join(raiz_local, rel)) else None) for rel in rels]) for p, rels in args if p in provedores_sem_ficheiro]
    else:
        itens_args = [(p, [(rel, None) for rel in rels]) for p, rels in args if p in provedores_sem_ficheiro]
    if not itens_args:
        ficheiros_ok, disk_ok = validar_fase2c_no_disco(provedores)
        marcar_fase("FASE2C_DOWNLOAD", disk_ok and ficheiros_ok > 0,
                    str(ficheiros_ok) + "/" + str(len(provedores)) + " ficheiros")
        return
    if GLOBAL.get("emergency_stop"):
        marcar_fase("FASE2C_DOWNLOAD", False, "paragem de emergencia")
        return
    trabalhadores = max(8, min(WORKERS_DOWNLOAD, len(itens_args) or 1, 32))
    with concurrent.futures.ThreadPoolExecutor(max_workers=trabalhadores) as ex:
        futs = [ex.submit(processar_provedor_emails, a) for a in itens_args]
        for fu in concurrent.futures.as_completed(futs):
            try:
                fu.result()
            except Exception as e:
                debug_log("processar_provedor_emails: " + str(e))
            if GLOBAL.get("emergency_stop"):
                break
    ficheiros_ok, disk_ok = validar_fase2c_no_disco(provedores)
    dizer("  Emails extraidos: " + "{:,}".format(GLOBAL['emails_read']))
    dizer("  Ficheiros .txt criados: " + str(ficheiros_ok) + "/" + str(len(provedores)))
    marcar_fase("FASE2C_DOWNLOAD", disk_ok and ficheiros_ok > 0,
                str(ficheiros_ok) + "/" + str(len(provedores)) + " ficheiros")

def processar_provedor_emails(args):
    prov, itens = args
    if GLOBAL.get("emergency_stop"):
        return prov, 0
    path = os.path.join(DIR_EMAILS, prov + ".txt")
    if os.path.exists(path) and os.path.getsize(path) > 0:
        try:
            with open(path, "r", encoding="utf-8", errors="ignore") as f:
                n = sum(1 for _ in f)
            with GLOBAL["stats_lock"]:
                GLOBAL["pq_downloaded"] += len(itens)
                GLOBAL["prov_processed"] += 1
                GLOBAL["emails_read"] += n
            return prov, n
        except Exception:
            pass
    os.makedirs(DIR_EMAILS, exist_ok=True)
    temp_path = path + ".tmp"
    seen = set()
    total = 0
    ok_pq = 0
    falha_pq = 0
    try:
        with open(temp_path, "w", encoding="utf-8") as fout:
            for rel, local in itens:
                if GLOBAL.get("emergency_stop"):
                    break
                origem = None
                veio_do_snapshot = False
                pf = None
                try:
                    if local and os.path.exists(local):
                        origem = local
                        veio_do_snapshot = True
                    else:
                        origem = download_hf_com_retry(HF_TRADER_REPO, rel, "dataset")
                    pf = pq.ParquetFile(origem)
                    nomes = pf.schema_arrow.names
                    col = None
                    for c in nomes:
                        if str(c).lower() == "email":
                            col = c
                            break
                    if col is None:
                        for c in nomes:
                            try:
                                if str(pf.schema_arrow.field(c).type) == "string":
                                    col = c
                                    break
                            except Exception:
                                continue
                    if col is None:
                        falha_pq += 1
                        continue
                    buf = []
                    for batch in pf.iter_batches(batch_size=50000, columns=[col]):
                        if GLOBAL.get("emergency_stop"):
                            break
                        try:
                            valores = batch.column(0).to_pylist()
                        except Exception:
                            continue
                        for v in valores:
                            if v is None:
                                continue
                            e = str(v).strip().lower()
                            if "@" not in e or e in seen or e.startswith("@") or e.endswith("@"):
                                continue
                            seen.add(e)
                            buf.append(e)
                            total += 1
                            if len(buf) >= 10000:
                                fout.write("\n".join(buf) + "\n")
                                buf = []
                    if buf:
                        fout.write("\n".join(buf) + "\n")
                        buf = []
                    ok_pq += 1
                except Exception as e:
                    falha_pq += 1
                    debug_log("parquet " + str(rel) + " (" + str(prov) + "): " + str(e)[:200])
                finally:
                    pf = None
                if APAGAR_PARQUETS_APOS_USO and veio_do_snapshot and origem:
                    try:
                        if os.path.exists(origem):
                            os.remove(origem)
                    except Exception:
                        pass
        fout.flush()
        os.fsync(fout.fileno())
        os.replace(temp_path, path)
    except Exception as e:
        debug_log("processar " + str(prov) + ": " + str(e)[:200])
        try:
            if os.path.exists(temp_path):
                os.remove(temp_path)
        except Exception:
            pass
    try:
        gc.collect()
    except Exception:
        pass
    if total > 0:
        CHECKPOINT.registrar_provedor_baixado(prov, total, ok_pq)
    with GLOBAL["stats_lock"]:
        GLOBAL["pq_downloaded"] += ok_pq
        GLOBAL["pq_falhados"] += falha_pq
        GLOBAL["prov_processed"] += 1
        GLOBAL["emails_read"] += total
    return prov, total

def baixar_unknowns_acumulado():
    definir_fase("FASE 2D - Blacklist persistente de USER_UNKNOWN")
    dizer("A carregar blacklist de USER_UNKNOWN...")
    unknowns = set()
    if os.path.exists(UNKNOWN_FILE_LOCAL):
        try:
            with open(UNKNOWN_FILE_LOCAL, "r", encoding="utf-8", errors="ignore") as f:
                reader = csv.DictReader(f)
                for row in reader:
                    if row and "email" in row and row["email"]:
                        unknowns.add(row["email"].lower().strip())
            dizer("  USER_UNKNOWNs carregados do disco local: " + "{:,}".format(len(unknowns)))
        except Exception as e:
            dizer("  AVISO: Erro ao ler ficheiro local: " + str(e)[:100])
    try:
        local = download_hf_com_retry(HF_LOGS_REPO, "blacklists/user_unknowns_acumulado.csv", "dataset")
        if local and os.path.exists(local):
            os.makedirs(os.path.dirname(UNKNOWN_FILE_LOCAL) or ".", exist_ok=True)
            shutil.copy(local, UNKNOWN_FILE_LOCAL)
            dizer("  Blacklist descarregada do HuggingFace")
            try:
                with open(UNKNOWN_FILE_LOCAL, "r", encoding="utf-8", errors="ignore") as f:
                    reader = csv.DictReader(f)
                    for row in reader:
                        if row and "email" in row and row["email"]:
                            unknowns.add(row["email"].lower().strip())
            except Exception:
                pass
    except Exception as e:
        dizer("  Blacklist ainda nao existe no HF (normal na 1a execucao): " + str(e)[:100])
    with GLOBAL["user_unknowns_lock"]:
        GLOBAL["user_unknowns"].update(unknowns)
    dizer("  USER_UNKNOWNs activos na blacklist: " + "{:,}".format(len(GLOBAL["user_unknowns"])))
    return GLOBAL["user_unknowns"]

def salvar_unknown(email, provedor):
    try:
        email = email.lower().strip()
    except Exception:
        return
    if not email or "@" not in email:
        return
    with GLOBAL["user_unknowns_lock"]:
        if email in GLOBAL["user_unknowns"]:
            return
        GLOBAL["user_unknowns"].add(email)
    try:
        with UNKNOWN_FILE_LOCK:
            os.makedirs(os.path.dirname(UNKNOWN_FILE_LOCAL) or ".", exist_ok=True)
            file_exists = os.path.exists(UNKNOWN_FILE_LOCAL) and os.path.getsize(UNKNOWN_FILE_LOCAL) > 0
            with open(UNKNOWN_FILE_LOCAL, "a", encoding="utf-8", newline="") as f:
                writer = csv.writer(f)
                if not file_exists:
                    writer.writerow(["email", "provedor", "primeiro_visto", "vezes_rejeitado"])
                writer.writerow([email, provedor, datetime.now().isoformat(), 1])
    except Exception as e:
        debug_log("salvar_unknown: " + str(e))

def upload_unknowns_hf():
    if not os.path.exists(UNKNOWN_FILE_LOCAL):
        return
    try:
        api = HfApi(token=HF_TOKEN)
        api.upload_file(path_or_fileobj=UNKNOWN_FILE_LOCAL, path_in_repo="blacklists/user_unknowns_acumulado.csv", repo_id=HF_LOGS_REPO, repo_type="dataset", token=HF_TOKEN)
        with GLOBAL["user_unknowns_lock"]:
            uk_n = len(GLOBAL["user_unknowns"])
        dizer("  USER_UNKNOWNs enviados para HuggingFace (" + "{:,}".format(uk_n) + ")")
    except Exception as e:
        dizer("  AVISO: upload de blacklist falhou (" + str(e)[:100] + ")")

class SSHTransportPool:
    def __init__(self, relay_ip, ssh_connect_kwargs, max_channels_per_transport=20, max_transports=4, max_channels_per_destination=3):
        self.relay_ip = relay_ip
        self.ssh_connect_kwargs = ssh_connect_kwargs
        self.max_channels_per_transport = max_channels_per_transport
        self.max_transports = max_transports
        self.max_channels_per_destination = max_channels_per_destination
        self._transports = []
        self._condition = threading.Condition(threading.RLock())
        self._channel_leases = {}
        self._destination_semaphores = {}
        self._destination_lock = threading.Lock()
        self._ulimit_checked = False

    def _create_new_transport(self):
        try:
            client = paramiko.SSHClient()
            client.set_missing_host_key_policy(paramiko.AutoAddPolicy())
            client.connect(hostname=self.relay_ip, **self.ssh_connect_kwargs)
            transport = client.get_transport()
            if transport is None:
                return None
            transport.set_keepalive(15)
            if not self._ulimit_checked:
                self._ulimit_checked = True
                try:
                    stdin, stdout, stderr = client.exec_command("ulimit -n 65535 2>/dev/null; ulimit -n", timeout=10)
                    stdout.read()
                except Exception:
                    pass
            return {
                "client": client,
                "transport": transport,
                "semaphore": threading.BoundedSemaphore(self.max_channels_per_transport),
                "active_channels": 0
            }
        except Exception as e:
            debug_log("[SSH POOL] Falha ao criar novo transporte para " + str(self.relay_ip) + ": " + str(e))
            return None

    def _get_destination_semaphore(self, dest_ip):
        sem = self._destination_semaphores.get(dest_ip)
        if sem is None:
            with self._destination_lock:
                sem = self._destination_semaphores.get(dest_ip)
                if sem is None:
                    sem = threading.BoundedSemaphore(self.max_channels_per_destination)
                    self._destination_semaphores[dest_ip] = sem
        return sem

    def acquire_channel(self, dest_ip, dest_port, timeout=15):
        destination_sem = self._get_destination_semaphore(dest_ip)
        max_retries = 2
        backoff_schedule = [1, 2]
        attempt = 0
        while True:
            slot = self._acquire_transport(timeout=10)
            if slot is None:
                return None
            got_dest = destination_sem.acquire(timeout=timeout)
            if not got_dest:
                self._release_transport(slot)
                return None
            channel = None
            try:
                transport = slot["transport"]
                if not transport.is_active():
                    raise paramiko.SSHException("Transport not active")
                channel = transport.open_channel(
                    kind="direct-tcpip",
                    dest_addr=(dest_ip, dest_port),
                    src_addr=("127.0.0.1", 0),
                    timeout=timeout
                )
                channel.settimeout(timeout)
                channel._vp_pool = self
                with self._condition:
                    self._channel_leases[id(channel)] = (slot, destination_sem)
                return channel
            except Exception as e:
                is_connect_failed = ("Connect failed" in str(e) or "Administratively prohibited" in str(e) or "Resource shortage" in str(e))
                debug_log("[SSH POOL] Falha ao abrir canal para " + str(dest_ip) + ":" + str(dest_port) + " (tent " + str(attempt+1) + "): " + str(e))
                if channel is not None:
                    try:
                        channel.close()
                    except Exception:
                        pass
                destination_sem.release()
                self._release_transport(slot)
                if is_connect_failed and attempt < max_retries:
                    time.sleep(backoff_schedule[attempt])
                    attempt += 1
                    continue
                return None

    def release_channel(self, channel):
        if channel is None:
            return
        with self._condition:
            lease = self._channel_leases.pop(id(channel), None)
        try:
            channel.close()
        except Exception:
            pass
        finally:
            if lease:
                slot, dest_sem = lease
                dest_sem.release()
                self._release_transport(slot)

    def _acquire_transport(self, timeout):
        deadline = time.monotonic() + timeout
        while True:
            with self._condition:
                alive = []
                for slot in self._transports:
                    if slot["transport"] and slot["transport"].is_active():
                        alive.append(slot)
                    else:
                        if slot["active_channels"] == 0:
                            try:
                                slot["client"].close()
                            except Exception:
                                pass
                self._transports = alive
                for slot in self._transports:
                    if slot["semaphore"].acquire(blocking=False):
                        slot["active_channels"] += 1
                        return slot
                if len(self._transports) < self.max_transports:
                    new_slot = self._create_new_transport()
                    if new_slot:
                        self._transports.append(new_slot)
                        new_slot["semaphore"].acquire(blocking=False)
                        new_slot["active_channels"] += 1
                        return new_slot
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    return None
                self._condition.wait(timeout=min(remaining, 0.5))

    def _release_transport(self, slot):
        with self._condition:
            slot["semaphore"].release()
            slot["active_channels"] = max(0, slot["active_channels"] - 1)
            self._condition.notify_all()

class AracloudManager:
    def __init__(self):
        self.auth_url = ARACLOUD_AUTH_URL
        self.tokens = {}
        self.compute_urls = {}
        self.network_urls = {}

    def _carregar_credenciais_hf(self):
        os.makedirs(DIR_ARACLOUD, exist_ok=True)
        credenciais = {}
        try:
            api = HfApi(token=HF_TOKEN)
            fs = list(api.list_repo_files(repo_id=HF_ARACLOUD_REPO, repo_type="dataset"))
        except Exception as e:
            dizer("  AVISO: falha ao listar repo " + HF_ARACLOUD_REPO + ": " + str(e)[:120])
            return credenciais
        dizer("  Repo " + HF_ARACLOUD_REPO + ": " + str(len(fs)) + " ficheiros")
        pastas = sorted({f.split("/")[0] for f in fs if f.startswith("servidor-") and "/" in f})
        dizer("  Pastas de servidor: " + str(len(pastas)) + " -> " + ", ".join(pastas))
        for pasta in pastas:
            try:
                fcred = pasta + "/credenciais.json"
                fpem = pasta + "/k.pem"
                if fcred not in fs:
                    dizer("  AVISO: " + pasta + " sem credenciais.json")
                    continue
                fcontas = None
                for cand in (pasta + "/Contas.json", pasta + "/contas.json", pasta + "/conta.json"):
                    if cand in fs:
                        fcontas = cand
                        break
                local_cred = hf_hub_download(repo_id=HF_ARACLOUD_REPO, filename=fcred, repo_type="dataset", token=HF_TOKEN, force_download=True)
                with open(local_cred, "r", encoding="utf-8") as f:
                    dados = json.load(f)
                if "api" not in dados:
                    dados["api"] = {}
                if fcontas:
                    local_contas = hf_hub_download(repo_id=HF_ARACLOUD_REPO, filename=fcontas, repo_type="dataset", token=HF_TOKEN, force_download=True)
                    with open(local_contas, "r", encoding="utf-8") as f:
                        cd = json.load(f)
                    for k in ("domain_id", "project_id", "identity_url"):
                        if k in cd:
                            dados["api"][k] = cd[k]
                pem_path = ""
                if fpem in fs:
                    pem_path = hf_hub_download(repo_id=HF_ARACLOUD_REPO, filename=fpem, repo_type="dataset", token=HF_TOKEN, force_download=True)
                    try:
                        os.chmod(pem_path, 0o600)
                    except Exception:
                        pass
                else:
                    dizer("  AVISO: " + pasta + ": sem k.pem")
                credenciais[pasta] = {"cred": dados, "pem_path": pem_path}
            except Exception as e:
                dizer("  ERRO em " + pasta + ": " + str(e)[:120])
                debug_log("aracloud cred " + pasta + ": " + traceback.format_exc())
        return credenciais

    def _autenticar(self, nome_conta, cred):
        api = cred.get("api", {})
        user = api.get("utilizador") or api.get("user", "")
        password = api.get("password") or api.get("pass", "")
        domain_id = api.get("domain_id", "default")
        project_id = api.get("project_id", "")
        auth_url = (api.get("identity_url") or self.auth_url).rstrip("/")
        if not user or not password:
            dizer("  AVISO: " + nome_conta + " sem utilizador/password")
            return None
        identity = {"methods": ["password"], "password": {"user": {"name": user, "domain": {"id": domain_id}, "password": password}}}
        try:
            token = None
            catalog = []
            if project_id:
                r = requests.post(auth_url + "/auth/tokens", json={"auth": {"identity": identity, "scope": {"project": {"id": project_id}}}}, timeout=30, verify=False)
                if r.status_code in (200, 201):
                    token = r.headers.get("X-Subject-Token")
                    try:
                        catalog = r.json().get("token", {}).get("catalog", [])
                    except Exception:
                        pass
            if not token:
                r1 = requests.post(auth_url + "/auth/tokens", json={"auth": {"identity": identity}}, timeout=30, verify=False)
                if r1.status_code not in (200, 201):
                    return None
                t1 = r1.headers.get("X-Subject-Token")
                projects = []
                try:
                    rp = requests.get(auth_url + "/auth/projects", headers={"X-Auth-Token": t1}, timeout=30, verify=False)
                    if rp.status_code == 200:
                        projects = rp.json().get("projects", [])
                except Exception:
                    pass
                if not projects:
                    return None
                pid = project_id or projects[0].get("id")
                r2 = requests.post(auth_url + "/auth/tokens", json={"auth": {"identity": identity, "scope": {"project": {"id": pid}}}}, timeout=30, verify=False)
                if r2.status_code not in (200, 201):
                    return None
                token = r2.headers.get("X-Subject-Token")
                try:
                    catalog = r2.json().get("token", {}).get("catalog", [])
                except Exception:
                    pass
            if token:
                self.tokens[nome_conta] = token
                cu = nu = None
                for service in catalog:
                    if service.get("type") == "compute":
                        for ep in service.get("endpoints", []):
                            if ep.get("interface") == "public":
                                cu = ep.get("url", "").rstrip("/")
                                break
                    if service.get("type") == "network":
                        for ep in service.get("endpoints", []):
                            if ep.get("interface") == "public":
                                nu = ep.get("url", "").rstrip("/")
                                break
                if cu:
                    self.compute_urls[nome_conta] = cu
                if nu:
                    self.network_urls[nome_conta] = nu
                return token
        except Exception as e:
            debug_log("aracloud auth " + nome_conta + ": " + str(e)[:160])
        return None

    def _listar_servidor(self, nome_conta, cred):
        token = self.tokens.get(nome_conta)
        compute_url = self.compute_urls.get(nome_conta)
        if not token or not compute_url:
            return None
        hostname = cred.get("hostname", "") or cred.get("name", "") or cred.get("api", {}).get("name", "")
        try:
            r = requests.get(compute_url + "/servers/detail", headers={"X-Auth-Token": token}, timeout=30, verify=False)
            if r.status_code == 200:
                servers = r.json().get("servers", [])
                for s in servers:
                    if hostname and (s.get("name") == hostname or hostname in s.get("name", "")):
                        return s["id"]
                if servers:
                    return servers[0]["id"]
        except Exception as e:
            debug_log("aracloud listar " + nome_conta + ": " + str(e)[:160])
        return None

    def _ips_publicos_servidor(self, nome_conta, server_id):
        token = self.tokens.get(nome_conta)
        compute_url = self.compute_urls.get(nome_conta)
        if not token or not compute_url:
            return []
        try:
            r = requests.get(compute_url + "/servers/" + str(server_id), headers={"X-Auth-Token": token}, timeout=30, verify=False)
            if r.status_code == 200:
                sv = r.json().get("server", {})
                ips = [a["addr"] for lst in (sv.get("addresses") or {}).values() for a in lst if a.get("version") == 4]
                return [i for i in ips if ip_publico_valido(i)]
        except Exception as e:
            debug_log("aracloud ips_servidor " + nome_conta + ": " + str(e)[:160])
        return []

    def _abrir_ssh(self, nome_conta, ip, pem_path):
        if paramiko is None:
            return None, None
        if not pem_path or not os.path.exists(pem_path):
            return None, None
        for usuario in ("ubuntu", "root"):
            try:
                client = paramiko.SSHClient()
                client.set_missing_host_key_policy(paramiko.AutoAddPolicy())
                try:
                    client.connect(hostname=ip, username=usuario, key_filename=pem_path, timeout=SSH_CONNECT_TIMEOUT, allow_agent=False, look_for_keys=False)
                except Exception:
                    pkey = paramiko.RSAKey.from_private_key_file(pem_path)
                    client.connect(hostname=ip, username=usuario, pkey=pkey, timeout=SSH_CONNECT_TIMEOUT, allow_agent=False, look_for_keys=False)
                return client, usuario
            except Exception as e:
                debug_log("aracloud ssh " + nome_conta + " " + ip + " (" + usuario + "): " + str(e)[:120])
        return None, None

    def _registar_ip(self, conta_estado, ip, item_id, tipo, ssh_client, tbl=None, conta_lock=None):
        if conta_lock:
            with conta_lock:
                _existing = {x.get("ip") for x in conta_estado.get("ips_ativos", []) if isinstance(x, dict)}
                if ip in _existing:
                    return
                conta_estado["ips_ativos"].append({"ip": ip, "id": item_id, "tipo": tipo, "tbl": tbl})
        else:
            _existing = {x.get("ip") for x in conta_estado.get("ips_ativos", []) if isinstance(x, dict)}
            if ip in _existing:
                return
            conta_estado["ips_ativos"].append({"ip": ip, "id": item_id, "tipo": tipo, "tbl": tbl})
        with GLOBAL_IP_REG_LOCK:
            GLOBAL["aracloud_ips_usados_hoje"].add(ip)
            if ip not in GLOBAL["aracloud_ips_ativos"]:
                GLOBAL["aracloud_ips_ativos"].append(ip)
            if ssh_client is not None:
                GLOBAL["aracloud_clients_ssh"][ip] = ssh_client

    def _reset_diario_se_necessario(self):
        hoje = datetime.now(timezone.utc).strftime("%Y-%m-%d")
        if GLOBAL.get("aracloud_data_reset") != hoje:
            dizer("  Aracloud: novo dia UTC - a resetar IPs usados hoje")
            GLOBAL["aracloud_ips_usados_hoje"] = set()
            GLOBAL["aracloud_data_reset"] = hoje

    def inicializar(self):
        self._reset_diario_se_necessario()
        credenciais = self._carregar_credenciais_hf()
        dizer("  Aracloud: " + str(len(credenciais)) + " contas com credenciais")
        total_ips = 0
        contas_funcionais = 0
        max_workers_contas = min(12, len(credenciais) or 1)
        dizer("  A inicializar " + str(len(credenciais)) + " contas em paralelo...")
        with concurrent.futures.ThreadPoolExecutor(max_workers=max_workers_contas) as executor:
            future_to_conta = {
                executor.submit(self._inicializar_conta, nome_conta, dados): nome_conta
                for nome_conta, dados in credenciais.items()
            }
            for future in concurrent.futures.as_completed(future_to_conta):
                nome_conta = future_to_conta[future]
                try:
                    ips_conta, is_funcional = future.result()
                    if is_funcional:
                        contas_funcionais += 1
                        total_ips += ips_conta
                except Exception as e:
                    debug_log("Erro critico na conta " + nome_conta + ": " + traceback.format_exc())
                    dizer("  AVISO: Erro critico na conta " + nome_conta + ": " + str(e)[:100])
        with GLOBAL["aracloud_lock"]:
            aracloud_snap = dict(GLOBAL["aracloud_contas"])
        with GLOBAL_IP_REG_LOCK:
            ips_hoje_snap = list(GLOBAL["aracloud_ips_usados_hoje"])
        CHECKPOINT.salvar_aracloud(aracloud_snap, ips_hoje_snap, GLOBAL.get("aracloud_data_reset"))
        dizer("  Aracloud: " + str(contas_funcionais) + " contas funcionais, " + str(total_ips) + " IPs activos (Primarios)")
        marcar_fase("FASE25_ARACLOUD", total_ips > 0, str(total_ips) + " IPs activos (" + str(contas_funcionais) + " contas)")
        return total_ips

    def _inicializar_conta(self, nome_conta, dados):
        if GLOBAL.get("emergency_stop"):
            return 0, False
        cred = dados["cred"]
        pem_path = dados["pem_path"]
        if not pem_path:
            dizer("  AVISO: " + nome_conta + " sem k.pem - saltado")
            return 0, False
        token = self._autenticar(nome_conta, cred)
        if not token:
            dizer("  AVISO: falha de autenticacao em " + nome_conta)
            return 0, False
        server_id = self._listar_servidor(nome_conta, cred)
        if not server_id:
            dizer("  AVISO: servidor nao encontrado em " + nome_conta)
            return 0, False
        with GLOBAL["aracloud_lock"]:
            conta_estado = dict(GLOBAL["aracloud_contas"].get(nome_conta, {}) or {})
        conta_estado["server_id"] = server_id
        conta_estado["pem_path"] = pem_path
        hoje = datetime.now(timezone.utc).strftime("%Y-%m-%d")
        if conta_estado.get("data") != hoje:
            conta_estado["data"] = hoje
            conta_estado["ips_ativos"] = []
        ips_base = self._ips_publicos_servidor(nome_conta, server_id)
        primary_ip = None
        ssh_prim = None
        usuario = None
        for ipb in ips_base:
            cli, usr = self._abrir_ssh(nome_conta, ipb, pem_path)
            if cli is not None:
                primary_ip = ipb
                ssh_prim = cli
                usuario = usr
                break
        if not primary_ip:
            dizer("  AVISO: " + nome_conta + " sem IP publico acessivel por SSH - saltado")
            with GLOBAL["aracloud_lock"]:
                GLOBAL["aracloud_contas"][nome_conta] = conta_estado
            return 0, False
        pool = SSHTransportPool(
            relay_ip=primary_ip,
            ssh_connect_kwargs={
                "username": usuario, "key_filename": pem_path,
                "timeout": SSH_CONNECT_TIMEOUT, "allow_agent": False, "look_for_keys": False
            }
        )
        initial_transport = ssh_prim.get_transport()
        if initial_transport:
            initial_transport.set_keepalive(15)
            pool._transports.append({
                "client": ssh_prim,
                "transport": initial_transport,
                "semaphore": threading.BoundedSemaphore(pool.max_channels_per_transport),
                "active_channels": 0
            })
        conta_estado["transport_pool"] = pool
        conta_lock = threading.Lock()
        self._registar_ip(conta_estado, primary_ip, None, "primario", ssh_prim, None, conta_lock)
        smtp_ok = probe_smtp_outbound(pool)
        conta_estado["smtp_ok"] = smtp_ok
        if not smtp_ok:
            dizer("  " + nome_conta + " (" + primary_ip + "): SSH OK mas PORTA 25 BLOQUEADA - VPS em quarentena")
            with GLOBAL["vps_quarantine_lock"]:
                GLOBAL["vps_quarantine"][primary_ip] = {"nome": nome_conta, "motivo": "porta 25 bloqueada"}
        else:
            dizer("  IP Primario " + primary_ip + " activo em " + nome_conta + " (SSH+SMTP OK)")
        with GLOBAL["aracloud_lock"]:
            GLOBAL["aracloud_contas"][nome_conta] = conta_estado
        return (1 if smtp_ok else 0), (smtp_ok and True)

    def obter_lista_workers(self):
        workers = []
        vistos = set()
        with GLOBAL["aracloud_lock"]:
            aracloud_items = list(GLOBAL.get("aracloud_contas", {}).items())
        i = 0
        for nome, estado in aracloud_items:
            prim = next((x["ip"] for x in estado.get("ips_ativos", []) if x.get("tipo") == "primario"), None)
            pool = estado.get("transport_pool")
            if not pool or not prim:
                continue
            if estado.get("smtp_ok", True) is False:
                continue
            if prim in vistos:
                continue
            vistos.add(prim)
            workers.append({
                "worker_id": "W" + str(i + 1).zfill(2),
                "ip": prim,
                "ssh_client": GLOBAL.get("aracloud_clients_ssh", {}).get(prim),
                "transport_pool": pool, "ip_primario": prim, "conta_nome": nome,
                "idx": i,
            })
            i += 1
        return workers

PROBE_MXS = [
    ("mxs.mail.ru", 25),
    ("gmail-smtp-in.l.google.com", 25),
    ("mx1.mail.yahoo.co.jp", 25),
]

def probe_smtp_outbound(pool):
    for host, porta in PROBE_MXS:
        mx_ip = resolver_hostname_para_ip(host)
        if not mx_ip:
            continue
        canal = None
        try:
            canal = pool.acquire_channel(mx_ip, porta, timeout=10)
            if canal is None:
                continue
            banner = _ler_banner_com_deadline(canal, timeout_total=12)
            if banner and banner.startswith("220"):
                return True
        except Exception:
            pass
        finally:
            if canal is not None:
                try:
                    canal.close()
                except Exception:
                    pass
    return False

def fechar_canal(canal):
    if canal is None:
        return
    pool = getattr(canal, "_vp_pool", None)
    if pool is not None:
        pool.release_channel(canal)
        return
    try:
        canal.close()
    except Exception:
        pass

class SSLChannelWrapper:
    def __init__(self, channel, server_hostname, handshake_timeout=20):
        self._channel = channel
        ctx = criar_contexto_tls()
        self._incoming = ssl.MemoryBIO()
        self._outgoing = ssl.MemoryBIO()
        self._sslobj = ctx.wrap_bio(self._incoming, self._outgoing, server_hostname=server_hostname)
        self._handshake_timeout = handshake_timeout
        self._fazer_handshake()

    def _escoar_saida(self):
        while True:
            data = self._outgoing.read()
            if not data:
                break
            try:
                self._channel.sendall(data)
            except (OSError, EOFError):
                return

    def _alimentar_entrada(self, timeout):
        if timeout is None or timeout <= 0:
            timeout = 10
        self._channel.settimeout(timeout)
        try:
            data = self._channel.recv(65536)
        except socket.timeout:
            raise
        if not data:
            self._incoming.write_eof()
            return False
        self._incoming.write(data)
        return True

    def _fazer_handshake(self):
        fim = time.time() + self._handshake_timeout
        while True:
            try:
                self._sslobj.do_handshake()
                self._escoar_saida()
                return
            except ssl.SSLWantReadError:
                self._escoar_saida()
                restante = max(1.0, fim - time.time())
                if time.time() >= fim:
                    raise socket.timeout("TLS handshake timeout")
                self._alimentar_entrada(restante)
            except ssl.SSLWantWriteError:
                self._escoar_saida()
            except ssl.SSLError:
                try:
                    self._channel.close()
                except Exception:
                    pass
                raise

    def sendall(self, data):
        view = memoryview(data) if not isinstance(data, memoryview) else data
        total = len(view)
        enviado = 0
        while enviado < total:
            try:
                written = self._sslobj.write(view[enviado:])
                enviado += written
                self._escoar_saida()
            except ssl.SSLWantWriteError:
                self._escoar_saida()

    def recv(self, n=65536):
        while True:
            try:
                out = self._sslobj.read(n)
                self._escoar_saida()
                return out
            except ssl.SSLWantReadError:
                self._escoar_saida()
                restante = self._channel.gettimeout() or 10
                if not self._alimentar_entrada(restante):
                    return b""
            except ssl.SSLWantWriteError:
                self._escoar_saida()

    def settimeout(self, t):
        try:
            self._channel.settimeout(t)
        except Exception:
            pass

    def gettimeout(self):
        try:
            return self._channel.gettimeout()
        except Exception:
            return None

    def close(self):
        try:
            self._sslobj.unwrap()
        except Exception:
            pass
        try:
            self._channel.close()
        except Exception:
            pass

def _canal_suporta_tls(sock):
    return True

def _ler_banner_com_deadline(canal, timeout_total=20):
    buf = b""
    fim = time.time() + timeout_total
    while time.time() < fim:
        try:
            canal.settimeout(max(0.5, fim - time.time()))
            d = canal.recv(4096)
        except socket.timeout:
            if buf:
                break
            continue
        except Exception:
            break
        if not d:
            break
        buf += d
        lines = buf.split(b"\r\n")
        if len(lines) >= 2 and lines[-1] == b"":
            final_line = lines[-2].decode(errors="ignore")
            if len(final_line) >= 4 and final_line[:3].isdigit() and final_line[3] == ' ':
                break
    txt = buf.decode(errors="ignore").strip()
    return txt if txt else None

def tentar_conexao_via_aracloud(worker_ctx, mx_host, timeout, provedor):
    ip = worker_ctx.get("ip") if worker_ctx else None
    pool = worker_ctx.get("transport_pool") if worker_ctx else None
    worker_id = worker_ctx.get("worker_id") if worker_ctx else "---"
    if not pool:
        smtp_log_raw(worker_id, ip, provedor, "sem transport_pool - nao e possivel ligar")
        with GLOBAL["stats_lock"]:
            GLOBAL["hs_fail_conn"] = GLOBAL.get("hs_fail_conn", 0) + 1
        return None, None, "sem_pool"
    mx_ip = resolver_hostname_para_ip(mx_host)
    if mx_ip is None:
        smtp_log_raw(worker_id, ip, provedor, "    DNS LOCAL FALHOU para " + mx_host)
        with GLOBAL["stats_lock"]:
            GLOBAL["hs_fail_conn"] = GLOBAL.get("hs_fail_conn", 0) + 1
        return None, None, "dns_local_fail"
    canal = None
    try:
        smtp_log_raw(worker_id, ip, provedor, "    ARACLOUD POOL " + str(ip) + " -> " + mx_ip + ":25 (host=" + mx_host + ")")
        canal = pool.acquire_channel(mx_ip, 25, timeout=timeout)
        if canal is None:
            with GLOBAL["stats_lock"]:
                GLOBAL["hs_fail_conn"] = GLOBAL.get("hs_fail_conn", 0) + 1
            return None, None, "pool_exhausted"
        banner = _ler_banner_com_deadline(canal, timeout_total=max(10, timeout))
        smtp_log_raw(worker_id, ip, provedor, "    Banner: " + str(banner)[:90])
        if banner and banner.startswith("220"):
            return canal, banner, "direct_tcpip"
        fechar_canal(canal)
        canal = None
        with GLOBAL["stats_lock"]:
            GLOBAL["hs_fail_conn"] = GLOBAL.get("hs_fail_conn", 0) + 1
        return None, None, "banner_invalido"
    except socket.timeout:
        smtp_log_raw(worker_id, ip, provedor, "    TIMEOUT em " + mx_host + " via " + str(ip))
        fechar_canal(canal)
        canal = None
        with GLOBAL["stats_lock"]:
            GLOBAL["hs_fail_timeout"] = GLOBAL.get("hs_fail_timeout", 0) + 1
        return None, None, "timeout"
    except Exception as e:
        smtp_log_raw(worker_id, ip, provedor, "    ERRO proxy " + str(ip) + ": " + str(e)[:110])
        fechar_canal(canal)
        canal = None
        with GLOBAL["stats_lock"]:
            GLOBAL["hs_fail_conn"] = GLOBAL.get("hs_fail_conn", 0) + 1
        return None, None, "erro"

def obter_socket_para_mx(mx_list, provedor, worker_ctx):
    if not mx_list:
        return None, None, None
    timeout = get_timeout(provedor)
    for mx_host in mx_list:
        if GLOBAL.get("emergency_stop"):
            break
        sock, banner, status = tentar_conexao_via_aracloud(worker_ctx, mx_host, timeout, provedor)
        if sock is not None:
            return sock, mx_host, status
    return None, None, None

def ip_publico_valido(ip):
    if not ip:
        return False
    ip_str = str(ip).strip()
    if not re.match(r'^[\d.]+$', ip_str):
        return False
    try:
        partes = [int(p) for p in ip_str.split(".")]
    except Exception:
        return False
    if len(partes) != 4:
        return False
    for p in partes:
        if p < 0 or p > 255:
            return False
    a, b = partes[0], partes[1]
    if a in (0, 10, 127, 255):
        return False
    if a == 172 and 16 <= b <= 31:
        return False
    if a == 192 and b == 168:
        return False
    if a == 169 and b == 254:
        return False
    if a >= 224:
        return False
    if a == 100 and 64 <= b <= 127:
        return False
    if a == 198 and b in (18, 19):
        return False
    return True

def recv_smtp(sock, timeout=None):
    if timeout is None:
        timeout = SMTP_RECV_TIMEOUT
    deadline = time.time() + timeout
    buf = b""
    lines = []
    while True:
        restante = deadline - time.time()
        if restante <= 0:
            break
        try:
            sock.settimeout(max(0.5, restante))
            data = sock.recv(131072)
        except socket.timeout:
            break
        except Exception:
            break
        if not data:
            break
        buf += data
        while b"\r\n" in buf:
            ln, buf = buf.split(b"\r\n", 1)
            s = ln.decode(errors="ignore")
            lines.append(s)
        if lines:
            m = re.match(r"^(\d{3})([- ]?)(.*)$", lines[-1])
            if m and m.group(2) != "-":
                break
        if len(buf) > 8 * 1024 * 1024:
            break
    if buf.strip():
        lines.append(buf.decode(errors="ignore").strip())
    resp, cur = [], []
    for s in lines:
        cur.append(s)
        m = re.match(r"^(\d{3})([- ]?)(.*)$", s)
        if m and m.group(2) != "-":
            resp.append(" ".join(cur))
            cur = []
    if cur:
        resp.append(" ".join(cur))
    return resp

def criar_contexto_tls():
    ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT)
    ctx.check_hostname = False
    ctx.verify_mode = ssl.CERT_NONE
    try:
        ctx.set_ciphers("ECDHE+AESGCM:ECDHE+CHACHA20:DHE+AESGCM:DHE+CHACHA20:AES128-GCM-SHA256:AES256-GCM-SHA384:AES128-SHA256:AES256-SHA256:!aNULL:!eNULL:!MD5:!RC4:!DES:!3DES")
    except Exception:
        try:
            ctx.set_ciphers("DEFAULT:@SECLEVEL=1")
        except Exception:
            pass
    try:
        ctx.minimum_version = ssl.TLSVersion.TLSv1_2
        ctx.maximum_version = ssl.TLSVersion.TLSv1_3
    except Exception:
        pass
    return ctx

def get_timeout(provedor):
    if provedor in PROVEDORES_ASIATICOS:
        return SMTP_TIMEOUT_ASIATICO
    return SMTP_TIMEOUT

def ehlo_host_valido():
    return "mx.veriscope-validator.net"

def classificar_resposta_smtp(smtp_code, smtp_message, provedor):
    code = int(smtp_code) if smtp_code else 0
    msg_low = str(smtp_message or "").lower()
    if 200 <= code < 300:
        return "ACEITE", "SMTP acceptance"
    if code == 421:
        return "CONEXAO_FECHADA", "421 connection closed"
    if code == 450:
        return "MAILBOX_BUSY", "450 mailbox busy"
    if code == 451:
        if "greylist" in msg_low or provedor in PROVEDORES_GREYLIST:
            return "GREYLIST", "451 greylist"
        return "TEMPORARIA", "451 falha temporaria"
    if code == 452:
        return "TOO_MANY", "452 too many recipients"
    if 400 <= code < 500:
        throttle_keywords = ["too many", "rate limit", "try again later", "temporarily", "throttl", "limit exceeded", "too fast", "slow down", "please wait", "retry later", "greylist", "temporarily rejected", "please try again", "quota exceeded", "connection limit", "message limit", "recipient limit"]
        if any(kw in msg_low for kw in throttle_keywords):
            return "THROTTLE", "Throttling detected"
        return "TEMPORARIA", "Falha temporaria"
    if code == 530 and "starttls" in msg_low:
        return "TLS_OBRIGATORIO", "530 STARTTLS obrigatorio"
    if code == 550:
        return "USER_UNKNOWN", "550 user unknown"
    if code == 552:
        return "QUOTA_EXCEEDED", "552 quota exceeded"
    if code == 553:
        return "INVALID_DOMAIN", "553 invalid domain"
    if code == 554:
        return "BLACKLIST", "554 blocked/blacklist"
    if 500 <= code < 600:
        if "starttls" in msg_low:
            return "TLS_OBRIGATORIO", "STARTTLS obrigatorio"
        if any(kw in msg_low for kw in ["user unknown", "no such user", "does not exist", "invalid recipient", "mailbox not found", "unknown user", "recipient rejected"]):
            return "USER_UNKNOWN", "Destinatario inexistente"
        if any(kw in msg_low for kw in ["spam", "blocked", "blacklist", "rbl", "rejected for policy", "not allowed", "reputation"]):
            return "REPUTACAO", "Problema de reputacao"
        return "PERMANENTE", "Rejeicao permanente generica"
    return "DESCONHECIDA", "Codigo " + str(code)

class RetryQueue:
    def __init__(self):
        self.items = deque()
        self.lock = threading.Lock()

    def adicionar(self, email, provedor, attempts=1):
        if attempts > MAX_RETRY_ATTEMPTS:
            with GLOBAL["stats_lock"]:
                GLOBAL["smtp_abandonados"] += 1
            GLOBAL.setdefault("retry_attempts_map", {}).pop((provedor, email), None)
            smtp_log("ABANDONADO (max retries): " + email + " para " + provedor)
            return False
        delay = RETRY_BACKOFF_BASE * (RETRY_BACKOFF_MULTIPLIER ** (attempts - 1))
        with self.lock:
            self.items.append((email, provedor, attempts, time.time() + delay))
        with GLOBAL["stats_lock"]:
            GLOBAL["smtp_retries"] += 1
        return True

    def obter_prontos(self, max_items=100):
        agora = time.time()
        prontos = []
        with self.lock:
            remaining = deque()
            for item in self.items:
                if item[3] <= agora and len(prontos) < max_items:
                    prontos.append((item[0], item[1], item[2]))
                else:
                    remaining.append(item)
            self.items = remaining
        return prontos

RETRY_QUEUE = RetryQueue()

def adicionar_greylist(provedor, emails_batch, tentativa):
    delay = GREYLIST_DELAY_1 if tentativa == 1 else GREYLIST_DELAY_2
    with GLOBAL["greylist_lock"]:
        if provedor not in GLOBAL["greylist_queue"]:
            GLOBAL["greylist_queue"][provedor] = []
        for em in emails_batch:
            GLOBAL["greylist_queue"][provedor].append({"email": em, "tentativa": tentativa, "retry_em": time.time() + delay})
    smtp_log("  GREYLIST " + provedor + ": " + str(len(emails_batch)) + " emails retry em " + str(delay) + "s (tent " + str(tentativa) + ")")

def obter_greylist_prontos(provedor, max_items=200):
    agora = time.time()
    prontos = []
    with GLOBAL["greylist_lock"]:
        fila = GLOBAL["greylist_queue"].get(provedor, [])
        restantes = []
        for item in fila:
            if item["retry_em"] <= agora and len(prontos) < max_items:
                prontos.append(item)
            else:
                restantes.append(item)
        GLOBAL["greylist_queue"][provedor] = restantes
    return prontos

def salvar_checkpoint_smtp():
    try:
        with GLOBAL["stats_lock"]:
            stats = {k: GLOBAL.get(k, 0) for k in
                     ["smtp_tentativas", "smtp_aceites", "smtp_rejeitados", "smtp_user_unknown", "smtp_erros",
                      "smtp_conexoes", "smtp_via_proxy", "smtp_via_colab", "smtp_4xx", "smtp_5xx",
                      "smtp_retries", "smtp_abandonados"]}
            aceites_atual = GLOBAL["smtp_aceites"]
        CHECKPOINT.salvar_smtp_stats(stats)
        lock_pp = GLOBAL.setdefault("por_provedor_lock", threading.Lock())
        with lock_pp:
            snap = dict(GLOBAL.get("por_provedor", {}))
        CHECKPOINT.salvar_por_provedor(snap)
        with GLOBAL["stats_lock"]:
            GLOBAL["smtp_aceites_ultima_checkpoint"] = aceites_atual
    except Exception as e:
        debug_log("salvar_checkpoint_smtp: " + str(e))

def talvez_salvar_checkpoint():
    with GLOBAL["stats_lock"]:
        diff = GLOBAL["smtp_aceites"] - GLOBAL.get("smtp_aceites_ultima_checkpoint", 0)
    if diff >= CHECKPOINT_SAVE_INTERVAL:
        salvar_checkpoint_smtp()

def handshake_smtp(sock, mx_host, worker_id="---", worker_ip="---", provedor="---"):
    ehlo = ehlo_host_valido()
    t0 = time.time()
    try:
        cmd = "EHLO " + ehlo + "\r\n"
        sock.sendall(cmd.encode())
        smtp_log_raw(worker_id, worker_ip, provedor, "  -> " + cmd.strip())
        ehlo_resp = recv_smtp(sock)
        dt = time.time() - t0
        ehlo_text = "\n".join(ehlo_resp) if ehlo_resp else ""
        smtp_log_raw(worker_id, worker_ip, provedor, "   <- EHLO (" + "{:.1f}".format(dt) + "s): " + ehlo_text[:150])
        if not ehlo_resp:
            if dt >= (SMTP_RECV_TIMEOUT - 2):
                with GLOBAL["stats_lock"]:
                    GLOBAL["hs_fail_timeout"] = GLOBAL.get("hs_fail_timeout", 0) + 1
                smtp_log_raw(worker_id, worker_ip, provedor, "  EHLO TIMEOUT - servidor nao respondeu")
            else:
                with GLOBAL["stats_lock"]:
                    GLOBAL["hs_fail_conn"] = GLOBAL.get("hs_fail_conn", 0) + 1
                smtp_log_raw(worker_id, worker_ip, provedor, "  EHLO: conexao fechada pelo servidor")
            return sock, False
        if not ehlo_resp[0].startswith("250"):
            with GLOBAL["stats_lock"]:
                GLOBAL["hs_fail_reject"] = GLOBAL.get("hs_fail_reject", 0) + 1
            smtp_log_raw(worker_id, worker_ip, provedor, "  EHLO REJEITADO: " + ehlo_text[:120])
            return sock, False
        with GLOBAL["stats_lock"]:
            GLOBAL["hs_ok"] = GLOBAL.get("hs_ok", 0) + 1
        if "STARTTLS" in ehlo_text.upper() and _canal_suporta_tls(sock):
            smtp_log_raw(worker_id, worker_ip, provedor, "  Tentando STARTTLS...")
            sock.sendall(b"STARTTLS\r\n")
            tls_resp = recv_smtp(sock)
            if tls_resp and tls_resp[0].startswith("220"):
                try:
                    is_channel = False
                    try:
                        import paramiko as _pk
                        is_channel = isinstance(sock, _pk.Channel)
                    except Exception:
                        pass
                    if is_channel:
                        sock = SSLChannelWrapper(sock, server_hostname=mx_host)
                    else:
                        ctx = criar_contexto_tls()
                        sock = ctx.wrap_socket(sock, server_hostname=mx_host)
                    # [C1] Validar 2o EHLO pos-TLS
                    sock.sendall(("EHLO " + ehlo + "\r\n").encode())
                    ehlo2_resp = recv_smtp(sock)
                    if not ehlo2_resp or not ehlo2_resp[0].startswith("250"):
                        smtp_log_raw(worker_id, worker_ip, provedor, "  EHLO POS-TLS REJEITADO: " + str(ehlo2_resp)[:120])
                        with GLOBAL["stats_lock"]:
                            GLOBAL["hs_fail_reject"] = GLOBAL.get("hs_fail_reject", 0) + 1
                        return sock, False
                    smtp_log_raw(worker_id, worker_ip, provedor, "  TLS estabelecido")
                except Exception as e:
                    smtp_log_raw(worker_id, worker_ip, provedor, "  TLS handshake falhou: " + str(e)[:120])
                    with GLOBAL["stats_lock"]:
                        GLOBAL["hs_fail_reject"] = GLOBAL.get("hs_fail_reject", 0) + 1
                    return sock, False
            else:
                reason = tls_resp[0] if tls_resp else "sem resposta"
                smtp_log_raw(worker_id, worker_ip, provedor, "  STARTTLS rejeitado: " + reason)
                # segue sem TLS (alguns servidores aceitam RCPT sem TLS)
    except Exception as e:
        smtp_log_raw(worker_id, worker_ip, provedor, "  Handshake excecao: " + repr(e)[:140])
        with GLOBAL["stats_lock"]:
            GLOBAL["hs_fail_conn"] = GLOBAL.get("hs_fail_conn", 0) + 1
        return sock, False
    return sock, True

def aguardar_ips_aracloud(minimo, timeout_seg=300):
    definir_fase("FASE 5 - Aguardar IPs Aracloud minimo (" + str(minimo) + ")")
    inicio = time.time()
    while time.time() - inicio < timeout_seg:
        if GLOBAL.get("emergency_stop"):
            return False
        with GLOBAL_IP_REG_LOCK:
            n = len(GLOBAL.get("aracloud_ips_ativos", []))
        if n >= minimo:
            dizer("  IPs Aracloud prontos: " + str(n))
            return True
        dizer("  IPs Aracloud " + str(n) + "/" + str(minimo) + " - a aguardar...")
        time.sleep(20)
    with GLOBAL_IP_REG_LOCK:
        n = len(GLOBAL.get("aracloud_ips_ativos", []))
    dizer("  AVISO: timeout a aguardar IPs Aracloud (tem " + str(n) + ").")
    return n > 0

def agregar_por_provedor(prov, res):
    campos = ("aceites", "tentados", "rejeitados", "erros", "user_unknown",
              "via_aracloud", "smtp_4xx", "smtp_5xx", "smtp_retries")
    with GLOBAL["por_provedor_lock"]:
        atual = GLOBAL["por_provedor"].get(prov)
        if not isinstance(atual, dict):
            atual = {"provedor": prov}
            for c in campos:
                atual.setdefault(c, 0)
        for c in campos:
            atual[c] = int(atual.get(c, 0)) + int(res.get(c, 0))
        if res.get("concluido"):
            atual["concluido"] = True
        GLOBAL["por_provedor"][prov] = atual
    return dict(atual)

# ============================================================
# NUCLEO DE VALIDACAO RCPT-ONLY (sem DATA / sem payload)
# ============================================================
def validar_para_provedor(task):
    prov, mx_list, senders_pool, worker_ctx = task
    worker_id = worker_ctx.get("worker_id", "---") if worker_ctx else "---"
    worker_ip = worker_ctx.get("ip", "---") if worker_ctx else "---"
    path = os.path.join(DIR_EMAILS, prov + ".txt")
    res = {"provedor": prov, "aceites": 0, "tentados": 0, "rejeitados": 0, "erros": 0,
           "user_unknown": 0, "via_aracloud": 0, "smtp_4xx": 0, "smtp_5xx": 0,
           "smtp_retries": 0, "concluido": False, "circuit_breaker": False}

    if not os.path.exists(path) or os.path.getsize(path) == 0 or not senders_pool:
        smtp_log_raw(worker_id, worker_ip, prov, "FICHEIRO NAO EXISTE OU VAZIO: " + path)
        return res

    with GLOBAL["cooldown_lock"]:
        if GLOBAL["provedor_cooldown"].get(prov, 0) > time.time():
            smtp_log_raw(worker_id, worker_ip, prov, "Provedor em cooldown global - a saltar")
            return res

    total_linhas = 0
    try:
        with open(path, "r", encoding="utf-8", errors="ignore") as f:
            for _ in f:
                total_linhas += 1
    except Exception:
        total_linhas = 0

    cp_info = CHECKPOINT.obter_provedor_index(prov)
    offset_inicial = 0
    aceites_iniciais = 0
    if cp_info:
        offset_inicial = cp_info.get("offset", 0)
        aceites_iniciais = cp_info.get("aceites", 0)
    if cp_info and (cp_info.get("concluido", False) or (total_linhas > 0 and offset_inicial >= total_linhas)):
        smtp_log_raw(worker_id, worker_ip, prov, "  ja totalmente validado - a saltar")
        res["concluido"] = True
        return res

    rcpt_limit = obter_batch_size(prov)
    smtp_log_raw(worker_id, worker_ip, prov, "=== INICIO VALIDACAO: " + prov + " | offset=" + str(offset_inicial) + "/" + str(total_linhas) + " | batch=" + str(rcpt_limit) + " ===")

    try:
        fh = open(path, "r", encoding="utf-8", errors="ignore")
    except Exception as e:
        debug_log("abrir " + path + ": " + str(e))
        return res

    linhas_consumidas = offset_inicial
    emails_saltados = 0
    try:
        while emails_saltados < offset_inicial:
            linha = fh.readline()
            if not linha:
                break
            emails_saltados += 1
    except Exception as e:
        debug_log("saltar offset " + prov + ": " + str(e))

    sender_idx = random.randint(0, max(0, len(senders_pool) - 1))
    prover_abort = False
    conn_fails_seguidos = 0

    try:
        while not GLOBAL.get("emergency_stop") and not prover_abort:
            if check_stop_file():
                break

            janela_bruta = [l.strip() for l in islice(fh, EMAILS_JANELA_ENVIO)]
            linhas_consumidas += len(janela_bruta)
            janela = []
            for email in janela_bruta:
                if not email or "@" not in email:
                    continue
                email = email.lower().strip()
                if email.startswith("@") or email.endswith("@"):
                    continue
                with GLOBAL["user_unknowns_lock"]:
                    if email in GLOBAL["user_unknowns"]:
                        continue
                janela.append(email)

            for retry_email, retry_prov, retry_attempts in RETRY_QUEUE.obter_prontos(max_items=200):
                if retry_prov == prov and retry_email not in janela:
                    janela.append(retry_email)
                    with GLOBAL["stats_lock"]:
                        GLOBAL.setdefault("retry_attempts_map", {})[(prov, retry_email)] = retry_attempts

            for g_item in obter_greylist_prontos(prov, max_items=200):
                if g_item["email"] not in janela:
                    janela.append(g_item["email"])

            if not janela:
                break

            random.shuffle(janela)
            fila = deque(janela)

            while fila and not GLOBAL.get("emergency_stop") and not prover_abort:
                if check_stop_file():
                    break

                sock, mx_host, via = obter_socket_para_mx(mx_list, prov, worker_ctx)
                if sock is None:
                    res["erros"] += 1
                    conn_fails_seguidos += 1
                    with GLOBAL["stats_lock"]:
                        GLOBAL["smtp_erros"] += 1
                    if conn_fails_seguidos >= 20:
                        smtp_log_raw(worker_id, worker_ip, prov, "CONEXAO FALHOU " + str(conn_fails_seguidos) + "x seguidas - a abandonar provedor")
                        prover_abort = True
                        res["circuit_breaker"] = True
                        break
                    time.sleep(1.0)
                    continue
                conn_fails_seguidos = 0
                with GLOBAL["stats_lock"]:
                    GLOBAL["smtp_conexoes"] += 1

                sock, hs_ok = handshake_smtp(sock, mx_host, worker_id, worker_ip, prov)
                if not hs_ok:
                    res["erros"] += 1
                    with GLOBAL["stats_lock"]:
                        GLOBAL["smtp_erros"] += 1
                    fechar_canal(sock)
                    continue

                # LOOP de transacoes na mesma conexao: MAIL FROM -> RCPT -> RSET
                while fila and not GLOBAL.get("emergency_stop") and not prover_abort:
                    if check_stop_file():
                        break

                    sender = senders_pool[sender_idx % len(senders_pool)]
                    sender_idx += 1

                    mr_ok = False
                    try:
                        sock.sendall(("MAIL FROM: <" + sender['sender_email'] + ">\r\n").encode())
                        smtp_log_raw(worker_id, worker_ip, prov, "  -> MAIL FROM: <" + sender['sender_email'] + ">")
                        mr = recv_smtp(sock)
                        smtp_log_raw(worker_id, worker_ip, prov, "   <- MAIL FROM: " + str(mr)[:140])
                        if not mr:
                            # [C2] Drop de conexao no MAIL FROM
                            smtp_log_raw(worker_id, worker_ip, prov, "CONEXAO FECHADA (MAIL FROM vazio) - Rate Limit/Bloqueio")
                            res["smtp_4xx"] += 1
                            with GLOBAL["stats_lock"]:
                                GLOBAL["smtp_4xx"] += 1
                            with GLOBAL["cooldown_lock"]:
                                GLOBAL["provedor_cooldown"][prov] = time.time() + 300
                            prover_abort = True
                            break
                        if mr[0].startswith("250"):
                            mr_ok = True
                        else:
                            codigo = 0
                            try:
                                codigo = int(mr[0][:3])
                            except Exception:
                                codigo = 0
                            classe, _m = classificar_resposta_smtp(codigo, " ".join(mr), prov)
                            if classe == "TLS_OBRIGATORIO":
                                with GLOBAL["stats_lock"]:
                                    GLOBAL["hs_fail_tls_required"] = GLOBAL.get("hs_fail_tls_required", 0) + 1
                                smtp_log_raw(worker_id, worker_ip, prov, "  SERVIDOR EXIGE STARTTLS")
                                fechar_canal(sock)
                                res["erros"] += 1
                                with GLOBAL["stats_lock"]:
                                    GLOBAL["smtp_erros"] += 1
                                break
                    except Exception as e:
                        smtp_log_raw(worker_id, worker_ip, prov, "  MAIL FROM erro: " + str(e)[:140])
                        fechar_canal(sock)
                        res["erros"] += 1
                        with GLOBAL["stats_lock"]:
                            GLOBAL["smtp_erros"] += 1
                        break

                    if not mr_ok:
                        break

                    with GLOBAL["rcpt_lock"]:
                        lr = GLOBAL["rcpt_aprendido"].get(prov)
                    bs = min(lr or rcpt_limit, len(fila), MAX_RCPT_POR_CONEXAO)
                    if bs <= 0:
                        bs = min(1, len(fila))
                    batch = [fila.popleft() for _ in range(bs)]
                    if not batch:
                        break

                    res["tentados"] += len(batch)
                    with GLOBAL["stats_lock"]:
                        GLOBAL["smtp_tentativas"] += len(batch)

                    aceitos = []
                    rcpt_erro_fatal = False
                    greylist_batch = []
                    too_many_detectado = False

                    for em in batch:
                        if GLOBAL.get("emergency_stop") or prover_abort:
                            break
                        try:
                            sock.sendall(("RCPT TO: <" + em + ">\r\n").encode())
                            smtp_log_raw(worker_id, worker_ip, prov, "  -> RCPT TO: <" + em + ">")
                            rr = recv_smtp(sock)
                            smtp_log_raw(worker_id, worker_ip, prov, "   <- RCPT: " + str(rr)[:140])

                            if not rr:
                                # [C2] Drop de conexao no RCPT
                                smtp_log_raw(worker_id, worker_ip, prov, "CONEXAO FECHADA (RCPT vazio) - Rate Limit/Bloqueio")
                                res["smtp_4xx"] += 1
                                with GLOBAL["stats_lock"]:
                                    GLOBAL["smtp_4xx"] += 1
                                with GLOBAL["cooldown_lock"]:
                                    GLOBAL["provedor_cooldown"][prov] = time.time() + 300
                                rcpt_erro_fatal = True
                                prover_abort = True
                                break

                            smtp_code = 0
                            try:
                                smtp_code = int(rr[0][:3])
                            except Exception:
                                pass
                            smtp_message = " ".join(rr)

                            if rr[0].startswith("250") or rr[0].startswith("251") or rr[0].startswith("252"):
                                # EMAIL VALIDO - nao grava nada, apenas conta
                                aceitos.append(em)
                            else:
                                classe, motivo = classificar_resposta_smtp(smtp_code, smtp_message, prov)
                                if classe == "USER_UNKNOWN":
                                    res["user_unknown"] += 1
                                    with GLOBAL["stats_lock"]:
                                        GLOBAL["smtp_user_unknown"] += 1
                                    salvar_unknown(em, prov)
                                    smtp_log_raw(worker_id, worker_ip, prov, "USER_UNKNOWN: " + em)
                                elif classe == "GREYLIST":
                                    res["smtp_4xx"] += 1
                                    with GLOBAL["stats_lock"]:
                                        GLOBAL["smtp_4xx"] += 1
                                    greylist_batch.append(em)
                                elif classe == "TOO_MANY":
                                    res["smtp_4xx"] += 1
                                    with GLOBAL["stats_lock"]:
                                        GLOBAL["smtp_4xx"] += 1
                                    too_many_detectado = True
                                    with GLOBAL["stats_lock"]:
                                        prev_att = GLOBAL.setdefault("retry_attempts_map", {}).get((prov, em), 0)
                                    RETRY_QUEUE.adicionar(em, prov, attempts=prev_att + 1)
                                elif classe in ("CONEXAO_FECHADA", "MAILBOX_BUSY", "TEMPORARIA", "THROTTLE"):
                                    res["smtp_4xx"] += 1
                                    with GLOBAL["stats_lock"]:
                                        GLOBAL["smtp_4xx"] += 1
                                    with GLOBAL["stats_lock"]:
                                        prev_att = GLOBAL.setdefault("retry_attempts_map", {}).get((prov, em), 0)
                                    RETRY_QUEUE.adicionar(em, prov, attempts=prev_att + 1)
                                elif classe in ("BLACKLIST", "REPUTACAO"):
                                    res["smtp_5xx"] += 1
                                    with GLOBAL["stats_lock"]:
                                        GLOBAL["smtp_5xx"] += 1
                                    smtp_log_raw(worker_id, worker_ip, prov, "BLACKLIST/SPAM (554) - IP " + str(worker_ip) + " bloqueado")
                                    res["rejeitados"] += 1
                                    with GLOBAL["stats_lock"]:
                                        GLOBAL["smtp_rejeitados"] += 1
                                    rcpt_erro_fatal = True
                                    prover_abort = True
                                    break
                                else:
                                    res["smtp_5xx"] += 1
                                    with GLOBAL["stats_lock"]:
                                        GLOBAL["smtp_5xx"] += 1
                                    res["rejeitados"] += 1
                                    with GLOBAL["stats_lock"]:
                                        GLOBAL["smtp_rejeitados"] += 1
                            time.sleep(DELAY_ENTRE_RCPT)
                        except Exception as e:
                            smtp_log_raw(worker_id, worker_ip, prov, "  RCPT erro: " + str(e)[:140])
                            res["erros"] += 1
                            with GLOBAL["stats_lock"]:
                                GLOBAL["smtp_erros"] += 1
                            rcpt_erro_fatal = True
                            break

                    if len(greylist_batch) > 5:
                        smtp_log_raw(worker_id, worker_ip, prov, "GREYLIST em massa detectado. A pausar validacao para " + prov)
                        prover_abort = True
                        rcpt_erro_fatal = True

                    if greylist_batch:
                        for em_gl in greylist_batch:
                            with GLOBAL["stats_lock"]:
                                prev_gl = GLOBAL.setdefault("greylist_attempts_map", {}).get((prov, em_gl), 0)
                            new_tent = prev_gl + 1
                            if new_tent > MAX_RETRY_ATTEMPTS:
                                with GLOBAL["stats_lock"]:
                                    GLOBAL["smtp_abandonados"] += 1
                                    GLOBAL["greylist_attempts_map"].pop((prov, em_gl), None)
                                smtp_log("ABANDONADO (greylist max): " + em_gl + " para " + prov)
                                continue
                            with GLOBAL["stats_lock"]:
                                GLOBAL["greylist_attempts_map"][(prov, em_gl)] = new_tent
                            adicionar_greylist(prov, [em_gl], tentativa=new_tent)

                    if too_many_detectado:
                        novo_lim, acao = adaptar_batch_size(prov, {"too_many_at": len(batch)})
                        smtp_log_raw(worker_id, worker_ip, prov, "  452 TOO_MANY - batch " + acao + " para " + str(novo_lim))
                        rcpt_limit = novo_lim

                    # Registar validos (aceites = RCPT 250/251/252)
                    if aceitos:
                        res["aceites"] += len(aceitos)
                        res["via_aracloud"] += len(aceitos)
                        with GLOBAL["stats_lock"]:
                            GLOBAL["smtp_aceites"] += len(aceitos)
                            GLOBAL["smtp_via_aracloud"] = GLOBAL.get("smtp_via_aracloud", 0) + len(aceitos)
                        for em_aceite in aceitos:
                            GLOBAL.get("retry_attempts_map", {}).pop((prov, em_aceite), None)
                            GLOBAL.get("greylist_attempts_map", {}).pop((prov, em_aceite), None)
                        talvez_salvar_checkpoint()

                    # RSET para cortar a transacao SEM DATA
                    try:
                        sock.sendall(b"RSET\r\n")
                        recv_smtp(sock)
                    except Exception:
                        rcpt_erro_fatal = True

                    if rcpt_erro_fatal or prover_abort:
                        nao_processados = [b for b in batch if b not in set(aceitos)]
                        if nao_processados:
                            fila.extendleft(reversed(nao_processados))
                        fechar_canal(sock)
                        break

                # Fim do loop de transacoes - QUIT e proxima conexao
                try:
                    sock.sendall(b"QUIT\r\n")
                    recv_smtp(sock, timeout=3)
                except Exception:
                    pass
                fechar_canal(sock)

    except Exception:
        debug_log("validar_para_provedor " + prov + ": " + traceback.format_exc())
    finally:
        try:
            fh.close()
        except Exception:
            pass

    try:
        concluido = bool(total_linhas > 0 and linhas_consumidas >= total_linhas)
        res["concluido"] = concluido
        CHECKPOINT.atualizar_provedor_index(prov, linhas_consumidas, aceites_iniciais + res["aceites"], concluido=concluido, total_linhas=total_linhas)
    except Exception as e:
        debug_log("atualizar_provedor_index " + prov + ": " + str(e))

    agregado = agregar_por_provedor(prov, res)
    if agregado.get("concluido"):
        with GLOBAL["stats_lock"]:
            GLOBAL["provedores_concluidos_set"].add(prov)
            GLOBAL["provs_concluidos"] = len(GLOBAL["provedores_concluidos_set"])
    smtp_log_raw(worker_id, worker_ip, prov, "=== FIM " + prov + ": " + str(res['aceites']) + " validos / " + str(res['user_unknown']) + " unknowns / " + str(res['tentados']) + " tentados ===")
    return res

def worker_loop_validacao(worker_ctx, mxs, senders):
    worker_id = worker_ctx.get("worker_id", "---")
    worker_ip = worker_ctx.get("ip", "---")
    idx = worker_ctx.get("idx", 0)
    todos = list(PROVEDORES_USAVEIS)
    if not todos:
        with GLOBAL["workers_lock"]:
            GLOBAL["workers_ativos"] = max(0, GLOBAL.get("workers_ativos", 0) - 1)
        return
    rot = idx % len(todos)
    providers_queue = deque(todos[rot:] + todos[:rot])
    ciclos_sem_envio = 0
    consecutive_conn_fails = 0
    smtp_log_raw(worker_id, worker_ip, "-", "WORKER INICIADO (validacao RCPT-only)")

    try:
        while providers_queue and not GLOBAL.get("emergency_stop"):
            if check_stop_file():
                break
            prov = providers_queue.popleft()
            if prov not in mxs or not mxs[prov]:
                continue
            cp_info = CHECKPOINT.obter_provedor_index(prov)
            if cp_info and cp_info.get("concluido", False):
                continue
            with GLOBAL["cooldown_lock"]:
                if GLOBAL["provedor_cooldown"].get(prov, 0) > time.time():
                    providers_queue.append(prov)
                    ciclos_sem_envio += 1
                    time.sleep(random.uniform(3.0, 8.0))
                    continue
            if not reclamar_provedor(prov):
                providers_queue.append(prov)
                time.sleep(random.uniform(2.0, 6.0))
                ciclos_sem_envio += 1
                continue
            try:
                task = (prov, mxs[prov], senders, worker_ctx)
                resultado = validar_para_provedor(task)
                if resultado.get("tentados", 0) > 0:
                    ciclos_sem_envio = 0
                    consecutive_conn_fails = 0
                else:
                    ciclos_sem_envio += 1
                    if resultado.get("erros", 0) > 0 and resultado.get("tentados", 0) == 0:
                        consecutive_conn_fails += 1
                if consecutive_conn_fails >= 3:
                    smtp_log_raw(worker_id, worker_ip, "-", "VPS QUARANTINE: " + str(consecutive_conn_fails) + " provedores seguidos sem conexao - worker a terminar")
                    with GLOBAL["vps_quarantine_lock"]:
                        GLOBAL["vps_quarantine"][worker_ip] = {"motivo": "connect_failed_runtime", "fails": consecutive_conn_fails}
                    break
                if resultado.get("circuit_breaker"):
                    smtp_log_raw(worker_id, worker_ip, prov, "Circuit Breaker ativado - provedor nao re-enfileirado")
                    continue
                with GLOBAL["cooldown_lock"]:
                    if GLOBAL["provedor_cooldown"].get(prov, 0) > time.time():
                        continue
                if not resultado.get("concluido"):
                    providers_queue.append(prov)
            except Exception as e:
                debug_log("worker_loop_validacao " + worker_id + " " + prov + ": " + str(e)[:160])
                ciclos_sem_envio += 1
            finally:
                libertar_provedor(prov)
            if ciclos_sem_envio > len(todos) * 2:
                dizer("   " + worker_id + " (" + worker_ip + "): " + str(ciclos_sem_envio) + " ciclos sem trabalho - a pausar 60s")
                time.sleep(60)
                ciclos_sem_envio = 0
            time.sleep(random.uniform(0.5, 2.0))
    finally:
        smtp_log_raw(worker_id, worker_ip, "-", "WORKER TERMINADO")
        with GLOBAL["workers_lock"]:
            GLOBAL["workers_ativos"] = max(0, GLOBAL.get("workers_ativos", 0) - 1)

def fase_validacao_massiva(mxs, senders):
    global ARACLOUD_MGR_SINGLETON
    definir_fase("FASE 6 - Validacao massiva RCPT-ONLY (Paralelismo Hierarquico)")
    GLOBAL["_fase2c_provedores"] = sorted(mxs.keys())

    faltam = fases_faltantes_para_validacao()
    if faltam:
        dizer("  FASE 6 BLOQUEADA - fases obrigatorias incompletas: " + ", ".join(faltam))
        marcar_fase("FASE6_VALIDACAO", False, "bloqueada por: " + ", ".join(faltam))
        return

    if not senders:
        marcar_fase("FASE6_VALIDACAO", False, "sem senders")
        return

    # [F2] PRE-FLIGHT: verificar ficheiros no disco, forcar re-download se 0
    ficheiros_ok = 0
    ficheiros_faltam = 0
    for prov in mxs.keys():
        path = os.path.join(DIR_EMAILS, prov + ".txt")
        if os.path.exists(path) and os.path.getsize(path) > 0:
            ficheiros_ok += 1
        else:
            ficheiros_faltam += 1
    dizer("  [PRE-FLIGHT] Ficheiros de email: " + str(ficheiros_ok) + " OK, " + str(ficheiros_faltam) + " FALTAM")
    if ficheiros_ok == 0:
        dizer("  ERRO: NENHUM ficheiro de email. A forcar re-download...")
        baixar_todos_emails_paralelo(sorted(mxs.keys()))
        ficheiros_ok = sum(1 for p in mxs.keys() if os.path.exists(os.path.join(DIR_EMAILS, p + ".txt")) and os.path.getsize(os.path.join(DIR_EMAILS, p + ".txt")) > 0)
        dizer("  [PRE-FLIGHT APoS RE-DOWNLOAD] Ficheiros OK: " + str(ficheiros_ok))
    if ficheiros_ok == 0:
        marcar_fase("FASE6_VALIDACAO", False, "0 ficheiros de email disponiveis")
        return

    # [F2] Filtrar apenas provedores que realmente tem ficheiro
    mxs_validos = {}
    for prov, mx_list in mxs.items():
        path = os.path.join(DIR_EMAILS, prov + ".txt")
        if os.path.exists(path) and os.path.getsize(path) > 0:
            mxs_validos[prov] = mx_list
    dizer("  Provedores com ficheiro para validacao: " + str(len(mxs_validos)) + "/" + str(len(mxs)))

    # Marcar FASE2C OK se temos ficheiros (self-heal)
    if not fase_ja_completa("FASE2C_DOWNLOAD") and mxs_validos:
        marcar_fase("FASE2C_DOWNLOAD", True, str(len(mxs_validos)) + " ficheiros (fase6 self-heal)")

    aracloud_mgr = ARACLOUD_MGR_SINGLETON or AracloudManager()
    workers_config = aracloud_mgr.obter_lista_workers()
    if not workers_config:
        marcar_fase("FASE6_VALIDACAO", False, "0 IPs Aracloud com SMTP funcional")
        return

    num_ips = len(workers_config)
    dizer("  IPs Aracloud com SMTP OK: " + str(num_ips))
    with GLOBAL["vps_quarantine_lock"]:
        n_quar = len(GLOBAL.get("vps_quarantine", {}))
    if n_quar > 0:
        dizer("  VPS em quarentena (porta 25 bloqueada): " + str(n_quar))

    GLOBAL["prov_total_validacao"] = len(mxs_validos)
    GLOBAL["workers"] = workers_config

    with GLOBAL["workers_lock"]:
        GLOBAL["workers_ativos"] = len(workers_config)

    threads = []
    for wc in workers_config:
        t = threading.Thread(target=worker_loop_validacao, args=(wc, mxs_validos, senders), daemon=True, name="val-worker-" + wc.get("worker_id", "w"))
        threads.append(t)
        t.start()
        dizer("  Worker " + wc.get("worker_id") + " iniciado (IP " + wc.get("ip") + ")")

    try:
        while any(t.is_alive() for t in threads) and not GLOBAL.get("emergency_stop"):
            time.sleep(5)
            if check_stop_file():
                break
    except Exception as e:
        debug_log("fase_validacao_massiva espera: " + str(e))

    salvar_checkpoint_smtp()
    CHECKPOINT.salvar_config(GLOBAL["exec_id"], GLOBAL.get("ip_colab"), status="RUNNING")

    if not GLOBAL.get("emergency_stop"):
        dizer("[STATUS] VALIDACAO CONCLUIDA.")
        GLOBAL["status"] = "COMPLETED"
        with GLOBAL["stats_lock"]:
            uk_tot = GLOBAL["smtp_user_unknown"]
            val_tot = GLOBAL["smtp_aceites"]
        CHECKPOINT.salvar_config(GLOBAL["exec_id"], GLOBAL.get("ip_colab"), status="COMPLETED")
        marcar_fase("FASE6_VALIDACAO", True, str(val_tot) + " validos / " + str(uk_tot) + " unknowns")

def gerar_ficheiros_finais():
    definir_fase("GERACAO DE FICHEIROS FINAIS")
    try:
        if os.path.exists(UNKNOWN_FILE_LOCAL):
            os.makedirs(os.path.dirname(SAIDA_UNKNOWN) or ".", exist_ok=True)
            shutil.copy(UNKNOWN_FILE_LOCAL, SAIDA_UNKNOWN)
    except Exception as e:
        dizer("  ERRO ao copiar user_unknowns: " + str(e))
    upload_unknowns_hf()
    try:
        api = HfApi(token=HF_TOKEN)
        ts_upload = datetime.now().strftime('%Y%m%d_%H%M%S')
        if os.path.exists(SAIDA_UNKNOWN):
            try:
                api.upload_file(path_or_fileobj=SAIDA_UNKNOWN, path_in_repo="results/user_unknowns_" + ts_upload + ".csv", repo_id=HF_LOGS_REPO, repo_type="dataset", token=HF_TOKEN)
            except Exception as e:
                debug_log("upload user_unknowns: " + str(e)[:120])
    except Exception as e:
        dizer("  ERRO geral no upload: " + str(e))

def salvar_logs_hf():
    if GLOBAL.get("logs_uploaded"):
        return
    try:
        api = HfApi(token=HF_TOKEN)
        enviados = 0
        for fname, fpath in [("log", LOG_FILE), ("smtp", SMTP_LOG), ("debug", DEBUG_LOG), ("smtp_raw", SMTP_RAW_LOG)]:
            if fpath and os.path.exists(fpath):
                try:
                    api.upload_file(path_or_fileobj=fpath, path_in_repo="logs/validator_" + fname + "_" + str(GLOBAL['exec_id']) + ".txt", repo_id=HF_LOGS_REPO, repo_type="dataset", token=HF_TOKEN)
                    enviados += 1
                except Exception as e:
                    debug_log("upload log " + fname + ": " + str(e)[:160])
        dizer("  Logs enviados para HuggingFace: " + str(enviados) + "/4")
        GLOBAL["logs_uploaded"] = True
    except Exception as e:
        dizer("  AVISO: upload de logs falhou (" + str(e)[:100] + ")")

def main():
    global LOG_FILE, SMTP_LOG, DEBUG_LOG, ARACLOUD_MGR_SINGLETON

    diagnostico_ambiente_hf()
    execution_id = reset_global_state()
    download_all_checkpoints_from_hf()
    CHECKPOINT._carregar_tudo()
    config = CHECKPOINT.obter_config()

    if config.get("status") == "COMPLETED":
        print("[FIM] Validacao ja concluida em execucao anterior. A sair.", flush=True)
        sys.exit(0)

    tem_checkpoint = CHECKPOINT.existe_checkpoint()
    if tem_checkpoint:
        print("[RECUPERACAO] Checkpoint detectado - a retomar execucao anterior", flush=True)
        GLOBAL["modo_recuperacao"] = True
        GLOBAL["checkpoint_loaded"] = True
        GLOBAL["status"] = "RUNNING"
        if config.get("exec_id"):
            execution_id = config["exec_id"]
            GLOBAL["exec_id"] = execution_id
        if config.get("ip_colab"):
            GLOBAL["ip_colab"] = config["ip_colab"]
        for k, v in CHECKPOINT.obter_smtp_stats().items():
            if k in GLOBAL:
                with GLOBAL["stats_lock"]:
                    GLOBAL[k] = v
        with GLOBAL["stats_lock"]:
            GLOBAL["smtp_aceites_ultima_checkpoint"] = GLOBAL["smtp_aceites"]
        with GLOBAL["por_provedor_lock"]:
            GLOBAL["por_provedor"] = CHECKPOINT.obter_por_provedor()
        for prov_nome, prov_info in GLOBAL["por_provedor"].items():
            if isinstance(prov_info, dict) and prov_info.get("concluido", False):
                with GLOBAL["stats_lock"]:
                    GLOBAL["provedores_concluidos_set"].add(prov_nome)
        with GLOBAL["stats_lock"]:
            GLOBAL["provs_concluidos"] = len(GLOBAL["provedores_concluidos_set"])
        with GLOBAL["stats_lock"]:
            for chave, info in CHECKPOINT.states["fases"].items():
                GLOBAL["fases"][chave] = info

        aracloud_state = CHECKPOINT.obter_aracloud()
        if aracloud_state.get("contas"):
            with GLOBAL["aracloud_lock"]:
                GLOBAL["aracloud_contas"] = aracloud_state["contas"]
            with GLOBAL_IP_REG_LOCK:
                GLOBAL["aracloud_ips_usados_hoje"] = set(aracloud_state.get("ips_usados_hoje", []))
            GLOBAL["aracloud_data_reset"] = aracloud_state.get("data_ultimo_reset")
            dizer("[RECUPERACAO] Estado Aracloud carregado: " + str(len(GLOBAL["aracloud_ips_usados_hoje"])) + " IPs usados hoje")
            try:
                _mgr = AracloudManager()
                _cred = _mgr._carregar_credenciais_hf()
                reconectados = 0
                with GLOBAL["aracloud_lock"]:
                    aracloud_iter = list(GLOBAL["aracloud_contas"].items())
                for _nome, _estado in aracloud_iter:
                    _cd = _cred.get(_nome) or {}
                    _pem = _cd.get("pem_path") or _estado.get("pem_path", "")
                    if not _pem:
                        continue
                    _norm = []
                    for _it in _estado.get("ips_ativos", []):
                        if isinstance(_it, str):
                            _norm.append({"ip": _it, "id": None, "tipo": "primario", "tbl": None})
                        elif isinstance(_it, dict):
                            _it.setdefault("tipo", "primario")
                            _it.setdefault("tbl", None)
                            _norm.append(_it)
                    _estado["ips_ativos"] = _norm
                    if _mgr._autenticar(_nome, _cd.get("cred", {})):
                        _prim = next((x["ip"] for x in _norm if x.get("tipo") == "primario"), None)
                        _ssh_prim, _usuario = _mgr._abrir_ssh(_nome, _prim, _pem) if _prim else (None, None)
                        if _ssh_prim is not None:
                            for ip_info in list(_estado.get("ips_ativos", [])):
                                _ip = ip_info.get("ip")
                                if ip_info.get("tipo") == "primario":
                                    with GLOBAL_IP_REG_LOCK:
                                        if _ip not in GLOBAL["aracloud_ips_ativos"]:
                                            GLOBAL["aracloud_ips_ativos"].append(_ip)
                                    pool = SSHTransportPool(
                                        relay_ip=_ip,
                                        ssh_connect_kwargs={
                                            "username": _usuario, "key_filename": _pem,
                                            "timeout": SSH_CONNECT_TIMEOUT, "allow_agent": False, "look_for_keys": False
                                        }
                                    )
                                    initial_transport = _ssh_prim.get_transport()
                                    if initial_transport:
                                        initial_transport.set_keepalive(15)
                                    pool._transports.append({
                                        "client": _ssh_prim,
                                        "transport": initial_transport,
                                        "semaphore": threading.BoundedSemaphore(pool.max_channels_per_transport),
                                        "active_channels": 0
                                    })
                                    smtp_ok = probe_smtp_outbound(pool)
                                    _estado["smtp_ok"] = smtp_ok
                                    _estado["transport_pool"] = pool
                                    GLOBAL["aracloud_clients_ssh"][_ip] = _ssh_prim
                                    if smtp_ok:
                                        reconectados += 1
                                    else:
                                        with GLOBAL["vps_quarantine_lock"]:
                                            GLOBAL["vps_quarantine"][_ip] = {"nome": _nome, "motivo": "porta 25 bloqueada"}
                            with GLOBAL["aracloud_lock"]:
                                GLOBAL["aracloud_contas"][_nome] = _estado
                dizer("[RECUPERACAO] " + str(reconectados) + " IPs Primarios reconectados (SSH+SMTP)")
                ARACLOUD_MGR_SINGLETON = _mgr
            except Exception as e_rec:
                dizer("[RECUPERACAO] Erro ao reconectar IPs: " + str(e_rec)[:120])

        rate_limits_cp = CHECKPOINT.obter_rate_limits()
        if rate_limits_cp:
            with GLOBAL["rate_limits_lock"]:
                GLOBAL["rate_limits_aprendidos"].update(rate_limits_cp)

        if os.path.exists(UNKNOWN_FILE_LOCAL):
            try:
                with open(UNKNOWN_FILE_LOCAL, "r", encoding="utf-8", errors="ignore") as f:
                    reader = csv.DictReader(f)
                    for row in reader:
                        if row and "email" in row and row["email"]:
                            with GLOBAL["user_unknowns_lock"]:
                                GLOBAL["user_unknowns"].add(row["email"].lower().strip())
                with GLOBAL["user_unknowns_lock"]:
                    n_uk = len(GLOBAL["user_unknowns"])
                dizer("[RECUPERACAO] USER_UNKNOWNs anteriores: " + "{:,}".format(n_uk))
            except Exception as e:
                debug_log("recuperar unknowns: " + str(e))
        limpar_logs_antigos(preservar_checkpoints=True, preservar_saida=True)
    else:
        limpar_logs_antigos(preservar_checkpoints=False, preservar_saida=False)

    LOG_FILE = os.path.join(LOG_DIR, "log_" + execution_id + ".txt")
    SMTP_LOG = os.path.join(LOG_DIR, "smtp_" + execution_id + ".txt")
    DEBUG_LOG = os.path.join(LOG_DIR, "debug_" + execution_id + ".txt")
    try:
        for fp in (LOG_FILE, SMTP_LOG, DEBUG_LOG, SMTP_RAW_LOG):
            os.makedirs(os.path.dirname(fp) or ".", exist_ok=True)
            open(fp, "w", encoding="utf-8").close()
    except Exception:
        pass

    threading.Thread(target=monitor_live, daemon=True).start()
    threading.Thread(target=keep_alive_thread, daemon=True).start()
    threading.Thread(target=time_limit_watcher, daemon=True).start()
    threading.Thread(target=periodic_checkpoint_thread, daemon=True).start()
    threading.Thread(target=watchdog_handshake, daemon=True).start()
    threading.Thread(target=upload_smtp_raw_periodico, daemon=True).start()
    time.sleep(1)

    dizer("VERISCOPE VALIDATOR V1.0 RCPT-ONLY [" + execution_id + "]")
    dizer("MODO: EHLO->STARTTLS->EHLO->MAIL FROM->RCPT->RSET->QUIT | SEM DATA | SEM deSEC/DNS/DKIM")
    dizer("CHECKPOINT: " + ("RECUPERAR" if tem_checkpoint else "NOVO"))

    senders = []
    mxs = {}

    try:
        ip_colab = obter_ip_colab()
        CHECKPOINT.salvar_config(execution_id, ip_colab, status="RUNNING")
        GLOBAL["status"] = "RUNNING"
        verificar_blacklists(ip_colab)
        if GLOBAL.get("emergency_stop"):
            raise KeyboardInterrupt()

        senders = carregar_senders()
        if GLOBAL.get("emergency_stop"):
            raise KeyboardInterrupt()

        provedores = descobrir_provedores_reais()
        mxs = resolver_mxs_paralelo(provedores)
        GLOBAL["_fase2c_provedores"] = sorted(mxs.keys())
        if GLOBAL.get("emergency_stop"):
            raise KeyboardInterrupt()

        baixar_todos_emails_paralelo(sorted(mxs.keys()))
        _fok, _dok = validar_fase2c_no_disco(sorted(mxs.keys()))
        if _dok and not fase_ja_completa("FASE2C_DOWNLOAD"):
            marcar_fase("FASE2C_DOWNLOAD", True,
                        str(_fok) + "/" + str(len(mxs)) + " ficheiros (reconciliacao final)")
        if GLOBAL.get("emergency_stop"):
            raise KeyboardInterrupt()

        baixar_unknowns_acumulado()
        if GLOBAL.get("emergency_stop"):
            raise KeyboardInterrupt()

        definir_fase("FASE 2.5 - Aracloud: auth + IP primario + SMTP probe")
        aracloud_mgr = AracloudManager()
        ARACLOUD_MGR_SINGLETON = aracloud_mgr
        total_ips = aracloud_mgr.inicializar()
        if total_ips == 0:
            dizer("  AVISO CRITICO: nenhum IP Aracloud com SMTP funcional. Validacao impossivel.")
            marcar_fase("FASE25_ARACLOUD", False, "0 IPs Aracloud com SMTP")
        if GLOBAL.get("emergency_stop"):
            raise KeyboardInterrupt()

        with GLOBAL_IP_REG_LOCK:
            num_ips_ativos = len(GLOBAL.get("aracloud_ips_ativos", []))
        minimo_ips = min(4, num_ips_ativos) if num_ips_ativos > 0 else 1
        if num_ips_ativos == 0 and not fase_ja_completa("FASE25_ARACLOUD"):
            dizer("  FASE 5 SALTADA (fail-fast): FASE25 falhou com 0 IPs")
        else:
            aguardar_ips_aracloud(minimo_ips, timeout_seg=ESPERA_POOL_ANTES_ENVIO)
        if GLOBAL.get("emergency_stop"):
            raise KeyboardInterrupt()

        fase_validacao_massiva(mxs, senders)

    except KeyboardInterrupt:
        GLOBAL["emergency_stop"] = True
        dizer("Interrompido pelo utilizador / paragem de emergencia")
    except Exception as e:
        dizer("ERRO GLOBAL: " + str(e))
        debug_log("main:\n" + traceback.format_exc())
        try:
            traceback.print_exc()
        except Exception:
            pass
    finally:
        GLOBAL["monitor_running"] = False
        try:
            dizer("[CHECKPOINT] Salvamento final do estado...")
            salvar_checkpoint_smtp()
            with GLOBAL["aracloud_lock"]:
                aracloud_snap = dict(GLOBAL.get("aracloud_contas", {}))
            with GLOBAL_IP_REG_LOCK:
                ips_hoje_snap = list(GLOBAL.get("aracloud_ips_usados_hoje", set()))
            CHECKPOINT.salvar_aracloud(aracloud_snap, ips_hoje_snap, GLOBAL.get("aracloud_data_reset"))
            with GLOBAL["rate_limits_lock"]:
                rl_snap = dict(GLOBAL.get("rate_limits_aprendidos", {}))
            CHECKPOINT.salvar_rate_limits(rl_snap)
            final_status = GLOBAL.get("status", "RUNNING")
            if final_status not in ("COMPLETED", "TIME_LIMIT_SHUTDOWN"):
                final_status = "RUNNING"
            CHECKPOINT.salvar_config(GLOBAL["exec_id"], GLOBAL.get("ip_colab"), status=final_status)
            CHECKPOINT.salvar_tudo()
            upload_all_checkpoints_to_hf()
            dizer("[CHECKPOINT] Estado salvo e enviado para HF")
        except Exception as e:
            dizer("ERRO ao salvar checkpoint final: " + str(e))
        try:
            gerar_ficheiros_finais()
        except Exception as e:
            dizer("ERRO ao gerar ficheiros finais: " + str(e))
        try:
            salvar_logs_hf()
        except Exception as e:
            debug_log("salvar_logs_hf: " + str(e))

        with GLOBAL["por_provedor_lock"]:
            por_prov_snap = dict(GLOBAL.get("por_provedor", {}))
        val_tot = 0
        tent_tot = 0
        uk_tot = 0
        for r in por_prov_snap.values():
            val_tot += r.get("aceites", 0)
            tent_tot += r.get("tentados", 0)
            uk_tot += r.get("user_unknown", 0)

        with GLOBAL["user_unknowns_lock"]:
            uk_bl = len(GLOBAL["user_unknowns"])
        with GLOBAL_IP_REG_LOCK:
            ips_at_f = len(GLOBAL.get("aracloud_ips_ativos", []))
        with GLOBAL["vps_quarantine_lock"]:
            n_quar_f = len(GLOBAL.get("vps_quarantine", {}))
        with GLOBAL["stats_lock"]:
            s_4xx_f = GLOBAL.get("smtp_4xx", 0)
            s_5xx_f = GLOBAL.get("smtp_5xx", 0)
            ret_f = GLOBAL.get("smtp_retries", 0)
            ab_f = GLOBAL.get("smtp_abandonados", 0)
            con_f = GLOBAL.get("smtp_conexoes", 0)
            err_f = GLOBAL.get("smtp_erros", 0)

        print("\n" + "=" * 70, flush=True)
        print("VALIDACAO TERMINADA - " + str(GLOBAL.get('exec_id')), flush=True)
        print("  RCPT tentados    : " + "{:,}".format(tent_tot), flush=True)
        print("  Validos (250)    : " + "{:,}".format(val_tot), flush=True)
        print("  USER_UNKNOWN     : " + "{:,}".format(uk_tot) + " (novos)", flush=True)
        print("  Blacklist total  : " + "{:,}".format(uk_bl), flush=True)
        print("  Conexoes         : " + "{:,}".format(con_f), flush=True)
        print("  Erros            : " + "{:,}".format(err_f), flush=True)
        print("  4xx / 5xx        : " + "{:,}".format(s_4xx_f) + " / " + "{:,}".format(s_5xx_f), flush=True)
        print("  Retries / Aband. : " + "{:,}".format(ret_f) + " / " + "{:,}".format(ab_f), flush=True)
        print("  IPs Aracloud     : " + str(ips_at_f), flush=True)
        print("  VPS Quarentena   : " + str(n_quar_f), flush=True)
        print("  STATUS FINAL     : " + str(GLOBAL.get("status", "UNKNOWN")), flush=True)
        print("=" * 70, flush=True)

if __name__ == "__main__":
    main()
