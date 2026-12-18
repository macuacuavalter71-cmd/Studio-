# -*- coding: utf-8 -*-
"""
VERISCOPE VALIDATOR V5.2 - COMPLETO E CORRIGIDO
================================================
BASE: Script de teste servidor-11-nebula (10/10 IPs SMTP OK)
META: 10 servidores x 10 IPs = 100 IPs x 5 workers/IP = 500 workers

CORREÇÕES V5.2 (resolve "so 2 servidores" e "10 min parado"):
[A1] SSH paralelo com timeout 6s (identico ao script de teste que funcionou)
     - antes: 10 IPs em serie x 15s x 2 users = 300s por conta morta
[A2] Orcamento de tempo por FASE 2.5 (threads daemon + join limitado)
     - contas penduradas nao bloqueiam mais o arranque
[A3] RELATORIO CONTA-A-CONTA: cada pasta servidor-* imprime OK ou FALHOU(motivo)
     - nunca mais ha servidores "esquecidos" em silencio
[A4] Retry paralelo (1x) das contas falhadas
[A5] Pool SSH com slots fixos: 5 conexoes DISTINTAS por IP (500 workers reais)
[A6] Probes SMTP com concorrencia limitada a 8 (respeita MaxSessions do sshd)
[A7] Dashboard so refresca a 5s em TTY; em GitHub Actions refresca a 30s
     - menos ruido no log da run

Mantem F1-F6 (V5.0) e B1-B12 (V5.1).
MODO: EHLO -> STARTTLS -> EHLO -> MAIL FROM -> RCPT TO -> RSET -> QUIT
SEM DATA | SEM DNS | SEM deSEC | SEM DKIM | SEM templates
"""
import os, sys, ssl, time, socket, json, tempfile, base64, ipaddress, shlex
import subprocess, threading, resource, re, gc, csv, queue
import concurrent.futures, traceback, glob, shutil, random
from datetime import datetime, timezone
from collections import defaultdict, deque
from itertools import islice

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

def install_packages():
    for pkg, imp in {"requests": "requests", "dnspython": "dns",
                     "pandas": "pandas", "pyarrow": "pyarrow",
                     "huggingface_hub": "huggingface_hub", "psutil": "psutil",
                     "pysocks": "socks", "paramiko": "paramiko"}.items():
        try:
            __import__(imp)
        except ImportError:
            subprocess.check_call([sys.executable, "-m", "pip", "install", "-q", pkg])

install_packages()

import logging
for _lg in ["huggingface_hub", "datasets", "fsspec", "httpx", "pyarrow", "urllib3", "asyncio", "filelock", "paramiko"]:
    logging.getLogger(_lg).setLevel(logging.ERROR)
import warnings
warnings.filterwarnings("ignore")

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

# ============================================================
# CONSTANTES
# ============================================================
CLEAR_SCREEN = "\033[2J\033[H"
STOP_FILE = "/tmp/veriscope_validator_stop"
MAX_EXECUTION_SECONDS = 5 * 3600 + 40 * 60

GLOBAL_HF_SEMAPHORE = threading.Semaphore(16)
GLOBAL_FILEWRITE_SEMAPHORE = threading.Semaphore(32)
UNKNOWN_FILE_LOCK = threading.Lock()
GLOBAL_IP_REG_LOCK = threading.Lock()
GLOBAL_SSH_POOL_LOCK = threading.Lock()
RELATORIO_LOCK = threading.Lock()
PROBE_SEM = threading.Semaphore(8)          # [A6]

HF_LOGS_REPO = "Valter3B/Campaign_Logs"
HF_TRADER_REPO = "Valter3B/Trader_Emails"
HF_ARACLOUD_REPO = "Valter3B/aracloud-servers"

EMAILS_JANELA_ENVIO = 50_000
WORKERS_DOWNLOAD = 3200
WORKERS_MX = 6400
SNAPSHOT_MAX_WORKERS = 1600
APAGAR_PARQUETS_APOS_USO = True
USAR_SNAPSHOT_PRIMEIRO = True

SMTP_TIMEOUT = 20
SMTP_RECV_TIMEOUT = 30
MAX_RCPT_POR_CONEXAO = 100
WORKERS_POR_IP = 5                          # 100 IPs x 5 = 500 workers

MAX_RETRY_ATTEMPTS = 4
RETRY_BACKOFF_BASE = 30
RETRY_BACKOFF_MULTIPLIER = 2.0
RETRY_QUEUE_MAX_SIZE = 50_000

CHECKPOINT_SAVE_INTERVAL = 2000
CHECKPOINT_TIME_INTERVAL = 3600

ARACLOUD_AUTH_URL = "https://vhi.servermania.com:5000/v3"
SSH_CONNECT_TIMEOUT = 6                     # [A1] igual ao script de teste
SSH_EXEC_TIMEOUT = 60
FASE25_BUDGET_SEG = 240                     # [A2] tecto da FASE 2.5
FASE25_RETRY_BUDGET_SEG = 180               # [A4]
MAX_PENDING_WAIT_CYCLES = 20

GREYLIST_DELAY_1 = 120
GREYLIST_DELAY_2 = 240
RATE_REDUCAO_452 = 0.75
RATE_INCREM_SUCESSO = 5
TAXA_SUCESSO_AUMENTAR = 0.90

ARACLOUD_MGR_SINGLETON = None
SMTP_RAW_UPLOAD_INTERVAL = 7200
SMTP_RAW_MAX_SIZE_MB = 100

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
# CAMINHOS DINAMICOS
# ============================================================
def _obter_base_dir():
    candidatos = []
    gh = os.environ.get("GITHUB_WORKSPACE")
    if gh:
        candidatos.append(gh)
    candidatos.append("/content")
    try:
        candidatos.append(os.path.expanduser("~"))
    except Exception:
        pass
    candidatos.append("/tmp")
    for c in candidatos:
        try:
            os.makedirs(c, exist_ok=True)
            t = os.path.join(c, ".vp_test_" + str(os.getpid()))
            with open(t, "w") as f:
                f.write("ok")
            os.remove(t)
            return c
        except Exception:
            continue
    return "/tmp"

_BASE = _obter_base_dir()
print("[PATHS] Base: " + _BASE, flush=True)

BASE_LOCAL = os.path.join(_BASE, "validator_v5")
DIR_EMAILS = os.path.join(_BASE, "emails_db")
LOG_DIR = os.path.join(BASE_LOCAL, "logs")
DIR_REPO = os.path.join(_BASE, "trader_repo")
DIR_ARACLOUD = os.path.join(_BASE, "aracloud")
UNKNOWN_FILE_LOCAL = os.path.join(BASE_LOCAL, "user_unknowns_acumulado.csv")
SAIDA_UNKNOWN = os.path.join(_BASE, "user_unknowns_final.csv")
SMTP_RAW_LOG = os.path.join(LOG_DIR, "smtp_raw.txt")
CP_FASES = os.path.join(BASE_LOCAL, "cp_fases.json")
CP_PROVEDORES = os.path.join(BASE_LOCAL, "cp_provedores.json")
CP_SMTP = os.path.join(BASE_LOCAL, "cp_validacao.json")
CP_CONFIG = os.path.join(BASE_LOCAL, "cp_config.json")
CP_ARACLOUD = os.path.join(BASE_LOCAL, "cp_aracloud.json")
CP_RATE_LIMITS = os.path.join(BASE_LOCAL, "cp_rate_limits.json")
CP_IPS = os.path.join(BASE_LOCAL, "cp_ips_servidores.json")

FASES_OBRIGATORIAS = ["FASE0_IP", "FASE1_SENDERS", "FASE2B_MX", "FASE25_ARACLOUD"]

RELATORIO_CONTAS = {}   # [A3] nome -> "OK n IPs" / "FALHOU (motivo)"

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
    print("DIAGNOSTICO HF", flush=True)
    print("=" * 80 + "\n", flush=True)
    t = os.environ.get("HF_TOKEN", "")
    print("[ENV] HF_TOKEN: " + ("SIM" if t else "NAO"), flush=True)
    try:
        api = HfApi(token=t if t else None)
        info = api.whoami()
        print("[HF] whoami OK: " + str(info.get('name')), flush=True)
    except Exception as e:
        print("[HF] whoami FALHOU: " + str(e), flush=True)
    print("=" * 80 + "\n", flush=True)


# ============================================================
# CHECKPOINT MANAGER
# ============================================================
class CheckpointManager:
    def __init__(self):
        self.locks = {
            "fases": threading.Lock(), "provedores": threading.Lock(),
            "smtp": threading.Lock(), "config": threading.Lock(),
            "aracloud": threading.Lock(), "rate_limits": threading.Lock(),
            "ips": threading.Lock()
        }
        self.states = {
            "fases": {}, "provedores": {},
            "smtp": {
                "smtp_tentativas": 0, "smtp_aceites": 0, "smtp_rejeitados": 0,
                "smtp_user_unknown": 0, "smtp_erros": 0, "smtp_conexoes": 0,
                "smtp_4xx": 0, "smtp_5xx": 0, "smtp_retries": 0, "smtp_abandonados": 0,
                "provedor_index": {}, "por_provedor": {}
            },
            "config": {"exec_id": None, "ip_colab": None, "start_time": None,
                       "last_save": None, "status": "NEW"},
            "aracloud": {"contas": {}, "ips_usados_hoje": [], "data_ultimo_reset": None},
            "rate_limits": {"aprendidos": {}},
            "ips": {"servidores": {}},
        }
        self.paths = {
            "fases": CP_FASES, "provedores": CP_PROVEDORES, "smtp": CP_SMTP,
            "config": CP_CONFIG, "aracloud": CP_ARACLOUD, "rate_limits": CP_RATE_LIMITS,
            "ips": CP_IPS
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
                        if nome in ("smtp", "aracloud", "rate_limits", "config", "ips"):
                            base = self.states[nome]
                            for k, v in dados.items():
                                base[k] = v
                        else:
                            self.states[nome] = dados
                except Exception:
                    pass

    def _salvar_um(self, nome):
        with self.locks[nome]:
            try:
                path = self.paths[nome]
                tmp = path + ".tmp"
                with GLOBAL_FILEWRITE_SEMAPHORE:
                    with open(tmp, "w", encoding="utf-8") as f:
                        json.dump(self.states[nome], f, indent=2, ensure_ascii=False)
                os.replace(tmp, path)
                return True
            except Exception:
                return False

    def existe_checkpoint(self):
        try:
            return os.path.exists(CP_CONFIG) and os.path.getsize(CP_CONFIG) > 10
        except Exception:
            return False

    def atualizar_fase(self, chave, ok, detalhe=""):
        with self.locks["fases"]:
            self.states["fases"][chave] = {
                "ok": bool(ok), "detalhe": str(detalhe)[:200],
                "ts": datetime.now().isoformat()
            }
        self._salvar_um("fases")

    def fase_completa(self, chave):
        with self.locks["fases"]:
            return self.states["fases"].get(chave, {}).get("ok", False)

    def fases_faltantes(self, lista):
        with self.locks["fases"]:
            return [f for f in lista if not self.states["fases"].get(f, {}).get("ok", False)]

    def registrar_provedor_baixado(self, prov, emails, pqs):
        with self.locks["provedores"]:
            self.states["provedores"][prov] = {
                "emails": emails, "parquets": pqs, "concluido": True,
                "ts": datetime.now().isoformat()
            }
        self._salvar_um("provedores")

    def obter_provedores_baixados(self):
        with self.locks["provedores"]:
            return [p for p, i in self.states["provedores"].items() if i.get("concluido")]

    def salvar_smtp_stats(self, sd):
        with self.locks["smtp"]:
            for k, v in sd.items():
                if k not in ("provedor_index", "por_provedor"):
                    self.states["smtp"][k] = v
        self._salvar_um("smtp")

    def atualizar_provedor_index(self, prov, offset, aceites, concluido=False, total_linhas=0):
        with self.locks["smtp"]:
            if "provedor_index" not in self.states["smtp"]:
                self.states["smtp"]["provedor_index"] = {}
            self.states["smtp"]["provedor_index"][prov] = {
                "offset": offset, "aceites": aceites, "concluido": concluido,
                "total_linhas": total_linhas, "ts": datetime.now().isoformat()
            }
        self._salvar_um("smtp")

    def obter_provedor_index(self, prov):
        with self.locks["smtp"]:
            v = self.states["smtp"].get("provedor_index", {}).get(prov)
            return dict(v) if isinstance(v, dict) else v

    def salvar_por_provedor(self, pp):
        with self.locks["smtp"]:
            self.states["smtp"]["por_provedor"] = pp
        self._salvar_um("smtp")

    def obter_por_provedor(self):
        with self.locks["smtp"]:
            return dict(self.states["smtp"].get("por_provedor", {}))

    def obter_smtp_stats(self):
        with self.locks["smtp"]:
            return {k: self.states["smtp"].get(k, 0) for k in
                    ["smtp_tentativas", "smtp_aceites", "smtp_rejeitados",
                     "smtp_user_unknown", "smtp_erros", "smtp_conexoes",
                     "smtp_4xx", "smtp_5xx", "smtp_retries", "smtp_abandonados"]}

    def salvar_config(self, eid, ip, status="RUNNING"):
        with self.locks["config"]:
            self.states["config"]["exec_id"] = eid
            self.states["config"]["ip_colab"] = ip
            self.states["config"]["status"] = status
            if not self.states["config"].get("start_time"):
                self.states["config"]["start_time"] = datetime.now().isoformat()
            self.states["config"]["last_save"] = datetime.now().isoformat()
        self._salvar_um("config")

    def obter_config(self):
        with self.locks["config"]:
            return dict(self.states["config"])

    def salvar_aracloud(self, contas, ips, data):
        with self.locks["aracloud"]:
            self.states["aracloud"]["contas"] = contas
            self.states["aracloud"]["ips_usados_hoje"] = list(ips)
            self.states["aracloud"]["data_ultimo_reset"] = data
        self._salvar_um("aracloud")

    def obter_aracloud(self):
        with self.locks["aracloud"]:
            return dict(self.states["aracloud"])

    def salvar_ips_servidores(self, ips_dict):
        with self.locks["ips"]:
            self.states["ips"]["servidores"] = ips_dict
        self._salvar_um("ips")

    def obter_ips_servidores(self):
        with self.locks["ips"]:
            return dict(self.states["ips"].get("servidores", {}))

    def salvar_rate_limits(self, rl):
        with self.locks["rate_limits"]:
            self.states["rate_limits"]["aprendidos"] = dict(rl)
        self._salvar_um("rate_limits")

    def obter_rate_limits(self):
        with self.locks["rate_limits"]:
            return dict(self.states["rate_limits"].get("aprendidos", {}))

    def salvar_tudo(self):
        for n in self.paths.keys():
            self._salvar_um(n)


CHECKPOINT = CheckpointManager()
GLOBAL = {}
LOG_FILE = None
DEBUG_LOG = None

PROVEDOR_EM_USO = set()
PROVEDOR_EM_USO_LOCK = threading.Lock()


def reclamar_provedor(p):
    with PROVEDOR_EM_USO_LOCK:
        if p in PROVEDOR_EM_USO:
            return False
        PROVEDOR_EM_USO.add(p)
        return True


def libertar_provedor(p):
    with PROVEDOR_EM_USO_LOCK:
        PROVEDOR_EM_USO.discard(p)


def reset_global_state():
    global GLOBAL
    eid = "val_" + str(int(time.time())) + "_" + str(random.randint(1000, 9999))
    GLOBAL.clear()
    GLOBAL.update({
        "exec_id": eid, "monitor_running": True, "start_time": time.time(),
        "log_buffer": deque(maxlen=12), "stats_lock": threading.Lock(),
        "emergency_stop": False,
        "ip_colab": None, "fase_atual": "INICIO", "fases": {},
        "pq_total": 0, "pq_downloaded": 0, "pq_falhados": 0,
        "prov_total": 0, "prov_processed": 0, "emails_read": 0, "mx_found": 0,
        "snapshot_ok": False, "repo_files_cache": None,
        "smtp_tentativas": 0, "smtp_aceites": 0, "smtp_rejeitados": 0,
        "smtp_user_unknown": 0, "smtp_erros": 0, "smtp_conexoes": 0,
        "smtp_4xx": 0, "smtp_5xx": 0, "smtp_retries": 0, "smtp_abandonados": 0,
        "smtp_tail": deque(maxlen=8),
        "smtp_respostas_provedores": deque(maxlen=15),
        "smtp_aceites_ultima_checkpoint": 0,
        "provs_concluidos": 0, "prov_total_validacao": 0,
        "por_provedor": {}, "por_provedor_lock": threading.Lock(),
        "provedores_concluidos_set": set(),
        "senders": [], "logs_uploaded": False,
        "user_unknowns": set(), "user_unknowns_lock": threading.Lock(),
        "status": "NEW", "modo_recuperacao": False,
        "aracloud_contas": {}, "aracloud_lock": threading.Lock(),
        "aracloud_ips_ativos": [], "aracloud_ips_usados_hoje": set(),
        "aracloud_data_reset": None,
        "workers": [], "workers_lock": threading.Lock(), "workers_ativos": 0,
        "greylist_queue": {}, "greylist_lock": threading.Lock(),
        "rate_limits_aprendidos": dict(RCPT_LIMITS),
        "rate_limits_lock": threading.Lock(),
        "retry_attempts_map": {}, "greylist_attempts_map": {},
        "_fase2c_provedores": [],
        "vps_quarantine": {}, "vps_quarantine_lock": threading.Lock(),
        "provedor_cooldown": {}, "cooldown_lock": threading.Lock(),
        "servidores_info": {},
    })
    return eid


def obter_batch_size(prov):
    with GLOBAL["rate_limits_lock"]:
        return GLOBAL["rate_limits_aprendidos"].get(prov, RCPT_DEFAULT)


def adaptar_batch_size(prov, resultado):
    with GLOBAL["rate_limits_lock"]:
        la = GLOBAL["rate_limits_aprendidos"].get(prov, RCPT_DEFAULT)
        ms = RCPT_LIMITS.get(prov, RCPT_DEFAULT)
        if resultado.get("too_many_at"):
            nl = int(resultado["too_many_at"] * RATE_REDUCAO_452)
            GLOBAL["rate_limits_aprendidos"][prov] = max(5, nl)
            return GLOBAL["rate_limits_aprendidos"][prov], "reduzido"
        return la, "mantido"


def limpar_logs_antigos(preservar_cp=True, preservar_saida=False):
    if os.path.exists(LOG_DIR):
        shutil.rmtree(LOG_DIR, ignore_errors=True)
    os.makedirs(LOG_DIR, exist_ok=True)
    if not preservar_cp and os.path.exists(DIR_EMAILS):
        for f in glob.glob(os.path.join(DIR_EMAILS, "*.txt")):
            try:
                os.remove(f)
            except Exception:
                pass
    else:
        os.makedirs(DIR_EMAILS, exist_ok=True)
    os.makedirs(BASE_LOCAL, exist_ok=True)
    os.makedirs(DIR_ARACLOUD, exist_ok=True)
    if not preservar_saida:
        try:
            if os.path.exists(SAIDA_UNKNOWN):
                os.remove(SAIDA_UNKNOWN)
        except Exception:
            pass


def excepthook_cru(et, ev, etb):
    if LOG_FILE:
        try:
            with open(LOG_FILE, "a", encoding="utf-8") as f:
                f.write("\n=== ERRO NAO TRATADO ===\n")
                traceback.print_exception(et, ev, etb, file=f)
        except Exception:
            pass
    try:
        CHECKPOINT.salvar_tudo()
    except Exception:
        pass
    sys.__excepthook__(et, ev, etb)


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


def smtp_log_raw(wid, ip, prov, msg):
    try:
        if not os.path.exists(LOG_DIR):
            os.makedirs(LOG_DIR, exist_ok=True)
        if os.path.exists(SMTP_RAW_LOG):
            try:
                size_mb = os.path.getsize(SMTP_RAW_LOG) / (1024 * 1024)
                if size_mb > SMTP_RAW_MAX_SIZE_MB:
                    ts = datetime.now().strftime('%Y%m%d_%H%M%S')
                    os.rename(SMTP_RAW_LOG, SMTP_RAW_LOG + "." + ts)
                    logs = sorted(glob.glob(SMTP_RAW_LOG + ".*"))
                    for old in logs[:-3]:
                        try:
                            os.remove(old)
                        except Exception:
                            pass
            except Exception:
                pass
        ts = datetime.now().strftime("%Y-%m-%d %H:%M:%S.%f")[:-3]
        linha = "[" + ts + "] [" + str(wid or "---") + "] [" + str(ip or "---") + "] [" + str(prov or "---") + "] " + str(msg)
        with GLOBAL_FILEWRITE_SEMAPHORE:
            with open(SMTP_RAW_LOG, "a", encoding="utf-8") as f:
                f.write(linha + "\n")
                f.flush()
        if GLOBAL and "smtp_tail" in GLOBAL:
            GLOBAL["smtp_tail"].append("[" + str(wid or "---") + "/" + str(ip or "---") + "] " + str(msg)[:60])
        if GLOBAL and "smtp_respostas_provedores" in GLOBAL:
            ms = str(msg)
            if any(k in ms for k in ["<-", "EHLO", "MAIL FROM", "RCPT", "250", "450",
                                      "451", "452", "550", "554", "421", "UNKNOWN"]):
                GLOBAL["smtp_respostas_provedores"].append(
                    "[" + str(prov or "---") + "/" + str(wid or "---") + "] " + ms[:80])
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
    dizer("[HF SYNC] A enviar checkpoints...")
    try:
        api = HfApi(token=HF_TOKEN)
        for nome, path in CHECKPOINT.paths.items():
            if os.path.exists(path):
                try:
                    api.upload_file(path_or_fileobj=path,
                                    path_in_repo="checkpoints_validator/" + nome + ".json",
                                    repo_id=HF_LOGS_REPO, repo_type="dataset", token=HF_TOKEN)
                except Exception:
                    pass
        if os.path.exists(UNKNOWN_FILE_LOCAL):
            try:
                api.upload_file(path_or_fileobj=UNKNOWN_FILE_LOCAL,
                                path_in_repo="blacklists/user_unknowns_acumulado.csv",
                                repo_id=HF_LOGS_REPO, repo_type="dataset", token=HF_TOKEN)
            except Exception:
                pass
        dizer("[HF SYNC] OK.")
    except Exception as e:
        dizer("[HF SYNC] ERRO: " + str(e)[:100])


def download_all_checkpoints_from_hf():
    dizer("[HF SYNC] A baixar checkpoints...")
    try:
        os.makedirs(BASE_LOCAL, exist_ok=True)
        for nome, path in CHECKPOINT.paths.items():
            try:
                local = hf_hub_download(repo_id=HF_LOGS_REPO,
                                        filename="checkpoints_validator/" + nome + ".json",
                                        repo_type="dataset", token=HF_TOKEN, force_download=True)
                shutil.copy(local, path)
            except Exception:
                pass
    except Exception:
        pass


def trigger_next_run():
    pat = os.environ.get("GITHUB_PAT")
    repo = os.environ.get("GITHUB_REPOSITORY")
    if not pat or not repo:
        return
    url = "https://api.github.com/repos/" + repo + "/actions/workflows/validator_run.yml/dispatches"
    try:
        r = requests.post(url,
                          headers={"Authorization": "token " + pat,
                                   "Accept": "application/vnd.github.v3+json"},
                          json={"ref": "main"}, timeout=30)
        if r.status_code in (200, 204):
            dizer("[AUTO-RESTART] OK")
    except Exception:
        pass


def definir_fase(nome):
    GLOBAL["fase_atual"] = nome
    dizer("=" * 68)
    dizer(">>> " + nome)
    dizer("=" * 68)


def marcar_fase(chave, ok, detalhe=""):
    try:
        with GLOBAL["stats_lock"]:
            GLOBAL["fases"][chave] = {
                "ok": bool(ok), "detalhe": str(detalhe)[:180],
                "ts": datetime.now().strftime("%H:%M:%S")
            }
    except Exception:
        pass
    CHECKPOINT.atualizar_fase(chave, ok, detalhe)
    dizer(("[OK] " if ok else "[FALHOU] ") + chave + " -> " + str(detalhe)[:150])


def validar_fase2c_no_disco(provedores):
    if not provedores:
        return 0, False
    ok = 0
    for p in provedores:
        pp = os.path.join(DIR_EMAILS, p + ".txt")
        try:
            if os.path.exists(pp) and os.path.getsize(pp) > 0:
                ok += 1
        except Exception:
            pass
    return ok, ok > 0


def fases_faltantes_para_validacao():
    return CHECKPOINT.fases_faltantes(FASES_OBRIGATORIAS)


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


# ============================================================
# MONITORING  ([A7] intervalo adaptativo)
# ============================================================
def render_dashboard_text():
    if not GLOBAL:
        return
    el = max(0.001, time.time() - GLOBAL["start_time"])
    h, m, s = int(el // 3600), int((el % 3600) // 60), int(el % 60)
    with GLOBAL["stats_lock"]:
        val = GLOBAL["smtp_aceites"]
        tent = GLOBAL["smtp_tentativas"]
        uk = GLOBAL["smtp_user_unknown"]
        err = GLOBAL["smtp_erros"]
        con = GLOBAL["smtp_conexoes"]
        s4 = GLOBAL.get("smtp_4xx", 0)
        s5 = GLOBAL.get("smtp_5xx", 0)
        ret = GLOBAL.get("smtp_retries", 0)
        ab = GLOBAL.get("smtp_abandonados", 0)
        pc = GLOBAL["provs_concluidos"]
        pt = GLOBAL["prov_total_validacao"]
        rate = tent / max(1, el)
    taxa = uk / max(1, tent) * 100
    disco = espaco_disco_livre_gb()
    ds = ("{:.0f}GB".format(disco)) if disco >= 0 else "?"
    modo = "REC" if GLOBAL.get("modo_recuperacao") else "NEW"
    with GLOBAL["user_unknowns_lock"]:
        ukc = len(GLOBAL.get("user_unknowns", set()))
    with GLOBAL["workers_lock"]:
        wa = GLOBAL.get("workers_ativos", 0)
    ips_tot = len(GLOBAL.get("aracloud_ips_ativos", []))
    print(CLEAR_SCREEN, end="", flush=True)
    print("+" + "=" * 76 + "+", flush=True)
    print("| VERISCOPE VALIDATOR V5.2 | " + modo + " | {:02d}:{:02d}:{:02d} | {}".format(h, m, s, ds), flush=True)
    print("| STATUS: " + str(GLOBAL.get("status", "UNKNOWN")), flush=True)
    print("| FASE: " + str(GLOBAL.get("fase_atual", "?"))[:70], flush=True)
    print("+" + "-" * 76 + "+", flush=True)
    print("| IP: {} | Emails: {:,} | MXs: {}".format(
        str(GLOBAL.get('ip_colab') or "---"), GLOBAL.get('emails_read', 0),
        GLOBAL.get('mx_found', 0)), flush=True)
    print("| IPs: {} | Workers: {} | Provs: {}/{} | {:.0f} RCPT/s".format(
        ips_tot, wa, pc, pt, rate), flush=True)
    print("+" + "-" * 76 + "+", flush=True)
    print("| RCPT: {:,} | Validos: {:,} | UNKNOWN: {:,} ({:.1f}%)".format(tent, val, uk, taxa), flush=True)
    print("| Blacklist: {:,} | Retry: {:,} | Aband: {:,}".format(ukc, ret, ab), flush=True)
    print("| 4xx: {:,} | 5xx: {:,} | Err: {:,} | Con: {:,}".format(s4, s5, err, con), flush=True)
    print("+" + "-" * 76 + "+", flush=True)
    for log in list(GLOBAL.get("log_buffer", []))[-4:]:
        print("| " + log[:75], flush=True)
    print("+" + "-" * 76 + "+", flush=True)
    for resp in list(GLOBAL.get("smtp_respostas_provedores", []))[-4:]:
        print("| " + resp[:75], flush=True)
    print("+" + "=" * 76 + "+", flush=True)


def monitor_live():
    e = GLOBAL.get("exec_id")
    intervalo = 5 if sys.stdout.isatty() else 30   # [A7]
    while GLOBAL.get("monitor_running") and not GLOBAL.get("emergency_stop"):
        if GLOBAL.get("exec_id") != e:
            break
        try:
            render_dashboard_text()
        except Exception:
            pass
        time.sleep(intervalo)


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
        if time.time() - GLOBAL["start_time"] >= MAX_EXECUTION_SECONDS:
            dizer("[TIME LIMIT] Shutdown...")
            GLOBAL["emergency_stop"] = True
            GLOBAL["status"] = "TIME_LIMIT_SHUTDOWN"
            time.sleep(5)
            try:
                salvar_checkpoint_smtp()
                CHECKPOINT.salvar_config(GLOBAL["exec_id"], GLOBAL.get("ip_colab"),
                                         status="TIME_LIMIT_SHUTDOWN")
                upload_unknowns_hf()
                upload_all_checkpoints_to_hf()
                SSH_POOL.close_all()
            except Exception:
                pass
            if GLOBAL.get("status") != "COMPLETED":
                trigger_next_run()
            sys.exit(0)
        time.sleep(30)


def periodic_checkpoint_thread():
    while GLOBAL.get("monitor_running") and not GLOBAL.get("emergency_stop"):
        time.sleep(CHECKPOINT_TIME_INTERVAL)
        if GLOBAL.get("emergency_stop"):
            break
        try:
            salvar_checkpoint_smtp()
            CHECKPOINT.salvar_config(GLOBAL["exec_id"], GLOBAL.get("ip_colab"), status="RUNNING")
            upload_all_checkpoints_to_hf()
        except Exception:
            pass


def upload_smtp_raw_periodico():
    while GLOBAL.get("monitor_running") and not GLOBAL.get("emergency_stop"):
        time.sleep(SMTP_RAW_UPLOAD_INTERVAL)
        if GLOBAL.get("emergency_stop"):
            break
        try:
            if os.path.exists(SMTP_RAW_LOG) and os.path.getsize(SMTP_RAW_LOG) > 0:
                api = HfApi(token=HF_TOKEN)
                ts = datetime.now().strftime('%Y%m%d_%H%M%S')
                api.upload_file(path_or_fileobj=SMTP_RAW_LOG,
                                path_in_repo="live_smtp_raw/validator_smtp_raw_" + ts + ".txt",
                                repo_id=HF_LOGS_REPO, repo_type="dataset", token=HF_TOKEN)
        except Exception:
            pass


def check_stop_file():
    if os.path.exists(STOP_FILE):
        GLOBAL["emergency_stop"] = True
        return True
    return False


# ============================================================
# FASE 0 - IP COLAB
# ============================================================
def obter_ip_colab():
    definir_fase("FASE 0 - IP do Colab + blacklists")
    config = CHECKPOINT.obter_config()
    if config.get("ip_colab"):
        ip = config["ip_colab"]
        try:
            ipaddress.ip_address(ip)
            GLOBAL["ip_colab"] = ip
            marcar_fase("FASE0_IP", True, "IP recuperado " + ip)
            return ip
        except Exception:
            pass
    servicos = ["https://api.ipify.org", "https://ifconfig.me/ip",
                "https://icanhazip.com", "https://ipinfo.io/ip",
                "https://checkip.amazonaws.com"]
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
        marcar_fase("FASE0_IP", False, "nenhum servico")
        raise RuntimeError("Sem IP")
    ip = max(set(ips), key=ips.count)
    GLOBAL["ip_colab"] = ip
    verificar_blacklists(ip)
    marcar_fase("FASE0_IP", True, "IP " + ip)
    return ip


def verificar_blacklists(ip):
    ri = ".".join(ip.split(".")[::-1])
    listas = {"Spamhaus ZEN": "zen.spamhaus.org",
              "Barracuda": "b.barracudacentral.org",
              "SpamCop": "bl.spamcop.net"}
    listado = []
    for nome, zona in listas.items():
        try:
            dns.resolver.resolve(ri + "." + zona, "A")
            listado.append(nome)
        except Exception:
            pass
    if listado:
        dizer("AVISO: IP listado em: " + ", ".join(listado))
    else:
        dizer("IP limpo em " + str(len(listas)) + " listas")


# ============================================================
# FASE 1 - SENDERS
# ============================================================
def carregar_senders():
    definir_fase("FASE 1 - Remetentes MAIL FROM")
    if fase_ja_completa("FASE1_SENDERS") and GLOBAL.get("senders"):
        return GLOBAL["senders"]
    senders = []
    seen = set()
    try:
        p = download_hf_com_retry(HF_LOGS_REPO, "campaign_data/phase1_accounts_keys.csv", "dataset")
        with open(p, "r", encoding="utf-8") as f:
            rows = list(csv.DictReader(f))
        for r in rows:
            se = (r.get("sender_email") or "").strip()
            if "@" not in se:
                continue
            if se.lower() in seen:
                continue
            seen.add(se.lower())
            senders.append({
                "sender_email": se,
                "identity_id": (r.get("identity_id") or "").strip(),
                "domain": (r.get("domain") or "").strip()
            })
        senders = senders[:110]
    except Exception as e:
        dizer("  AVISO: " + str(e)[:120])
    if not senders:
        senders = [{"identity_id": "fallback",
                    "sender_email": "validator@veriscope-validator.net",
                    "domain": "veriscope-validator.net"}]
    GLOBAL["senders"] = senders
    marcar_fase("FASE1_SENDERS", True, str(len(senders)) + " senders")
    return senders


def download_hf_com_retry(repo_id, filename, repo_type, max_retries=4):
    ultima = None
    for t in range(max_retries):
        if GLOBAL.get("emergency_stop"):
            raise RuntimeError("stop")
        try:
            with GLOBAL_HF_SEMAPHORE:
                return hf_hub_download(repo_id=repo_id, filename=filename,
                                       repo_type=repo_type, token=HF_TOKEN, etag_timeout=60)
        except Exception as e:
            ultima = e
            txt = str(e).lower()
            espera = 30 if ("429" in txt or "rate" in txt) else (2 ** t)
            time.sleep(espera)
    raise ultima if ultima else RuntimeError("fail")


def listar_ficheiros_repo():
    if GLOBAL.get("repo_files_cache"):
        return GLOBAL["repo_files_cache"]
    api = HfApi(token=HF_TOKEN)
    ultima = None
    for t in range(4):
        try:
            with GLOBAL_HF_SEMAPHORE:
                todos = list(api.list_repo_files(HF_TRADER_REPO, repo_type="dataset"))
                GLOBAL["repo_files_cache"] = todos
                return todos
        except Exception as e:
            ultima = e
            time.sleep(10 * (t + 1))
    raise ultima if ultima else RuntimeError("fail")


# ============================================================
# FASE 2B - PROVEDORES + MX
# ============================================================
def descobrir_provedores_reais():
    definir_fase("FASE 2B - Provedores + MX")
    todos = listar_ficheiros_repo()
    provs = set()
    for f in todos:
        if f.startswith("Trader_Emails/") and f.endswith(".parquet"):
            parts = f.split("/")
            if len(parts) >= 2 and parts[1]:
                provs.add(parts[1])
    provs = provs.intersection(PROVEDORES_66_TESTADOS)
    dizer("  " + str(len(provs)) + " provedores activos")
    GLOBAL["prov_total"] = len(provs)
    if not provs:
        marcar_fase("FASE2B_MX", False, "0 provedores")
        raise RuntimeError("Sem provedores")
    return sorted(provs)


def resolver_mx_um(prov):
    try:
        ans = dns.resolver.resolve(prov, 'MX')
        mxs = sorted([(r.preference, str(r.exchange).rstrip('.')) for r in ans])
        if mxs:
            return prov, [m[1] for m in mxs]
        return prov, None
    except Exception:
        return prov, None


def resolver_mxs_paralelo(provedores):
    dizer("A resolver MX de " + str(len(provedores)) + " provedores...")
    out = {}
    tr = max(8, min(WORKERS_MX, len(provedores) or 1, 64))
    with concurrent.futures.ThreadPoolExecutor(max_workers=tr) as ex:
        for prov, mxs in ex.map(resolver_mx_um, provedores):
            if mxs:
                out[prov] = mxs
    with GLOBAL["stats_lock"]:
        GLOBAL["mx_found"] += len(out)
    dizer("MX valido: " + str(len(out)))
    marcar_fase("FASE2B_MX", len(out) > 0, str(len(out)) + "/" + str(len(provedores)))
    return out


# ============================================================
# FASE 2C - DOWNLOAD EMAILS
# ============================================================
def _heartbeat_snapshot(ev):
    ultimo = -1
    while not ev.is_set():
        try:
            n = 0
            if os.path.isdir(DIR_REPO):
                for _r, _d, fs in os.walk(DIR_REPO):
                    for f in fs:
                        if f.endswith(".parquet"):
                            n += 1
            if n != ultimo:
                dizer("  ... snapshot: " + str(n) + " parquets | {:.1f}GB livres".format(
                    espaco_disco_livre_gb()))
                ultimo = n
        except Exception:
            pass
        ev.wait(30)


def baixar_snapshot_repo():
    if not USAR_SNAPSHOT_PRIMEIRO:
        return None
    padroes = ["Trader_Emails/", "Trader_Emails/*/", "Trader_Emails/*/*/",
               "Trader_Emails/*.parquet", "Trader_Emails/**/*.parquet"]
    os.makedirs(DIR_REPO, exist_ok=True)
    ev = threading.Event()
    hb = threading.Thread(target=_heartbeat_snapshot, args=(ev,), daemon=True)
    hb.start()
    resultado = None
    try:
        for t in range(3):
            if GLOBAL.get("emergency_stop"):
                break
            try:
                dizer("  snapshot_download tentativa " + str(t + 1) + "/3 ...")
                inicio = time.time()
                local = snapshot_download(
                    repo_id=HF_TRADER_REPO, repo_type="dataset", token=HF_TOKEN,
                    allow_patterns=padroes, local_dir=DIR_REPO,
                    max_workers=max(8, min(SNAPSHOT_MAX_WORKERS, 32)), etag_timeout=60)
                decorrido = time.time() - inicio
                contar = sum(1 for _r, _d, fs in os.walk(local or DIR_REPO)
                             for f in fs if f.endswith(".parquet"))
                dizer("  Snapshot OK em {:.0f}s ({} parquets)".format(decorrido, contar))
                resultado = local or DIR_REPO
                GLOBAL["snapshot_ok"] = True
                break
            except Exception as e:
                dizer("  snapshot falhou: " + str(e)[:200])
                time.sleep(20 * (t + 1))
    finally:
        ev.set()
    return resultado


def baixar_todos_emails_paralelo(provedores):
    definir_fase("FASE 2C - Download + extraccao de emails")
    os.makedirs(DIR_EMAILS, exist_ok=True)
    GLOBAL["_fase2c_provedores"] = list(provedores)
    ja_no_disco = []
    for p in CHECKPOINT.obter_provedores_baixados():
        pp = os.path.join(DIR_EMAILS, p + ".txt")
        if os.path.exists(pp) and os.path.getsize(pp) > 0:
            ja_no_disco.append(p)
    if ja_no_disco:
        dizer("  Ja no disco: " + str(len(ja_no_disco)))
    todos = listar_ficheiros_repo()
    por_prov = defaultdict(list)
    for f in todos:
        if f.endswith(".parquet") and f.startswith("Trader_Emails/"):
            parts = f.split("/")
            if len(parts) >= 2 and parts[1] in provedores:
                por_prov[parts[1]].append(f)
    args = [(p, por_prov[p]) for p in provedores if p in por_prov]
    GLOBAL["pq_total"] = sum(len(v) for v in por_prov.values())
    emails_rec = 0
    for p in ja_no_disco:
        try:
            with open(os.path.join(DIR_EMAILS, p + ".txt"), "r",
                      encoding="utf-8", errors="ignore") as f:
                n = sum(1 for _ in f)
            with GLOBAL["stats_lock"]:
                GLOBAL["emails_read"] += n
                GLOBAL["prov_processed"] += 1
                GLOBAL["pq_downloaded"] += len(por_prov.get(p, []))
            emails_rec += n
        except Exception:
            pass
    if emails_rec > 0:
        dizer("  Emails recuperados: " + "{:,}".format(emails_rec))
    sem_ficheiro = [p for p in provedores if p not in ja_no_disco and p in por_prov]
    raiz_local = None
    if sem_ficheiro:
        dizer("  " + str(len(sem_ficheiro)) + " provedores precisam download.")
        raiz_local = baixar_snapshot_repo()
    if raiz_local:
        itens_args = [(p, [(rel, os.path.join(raiz_local, rel)
                            if os.path.exists(os.path.join(raiz_local, rel)) else None)
                           for rel in rels])
                      for p, rels in args if p in sem_ficheiro]
    else:
        itens_args = [(p, [(rel, None) for rel in rels])
                      for p, rels in args if p in sem_ficheiro]
    if not itens_args:
        fok, dok = validar_fase2c_no_disco(provedores)
        marcar_fase("FASE2C_DOWNLOAD", dok, str(fok) + " ficheiros")
        return
    trabalhadores = max(8, min(WORKERS_DOWNLOAD, len(itens_args) or 1, 32))
    with concurrent.futures.ThreadPoolExecutor(max_workers=trabalhadores) as ex:
        futs = [ex.submit(processar_provedor_emails, a) for a in itens_args]
        for fu in concurrent.futures.as_completed(futs):
            try:
                fu.result()
            except Exception:
                pass
            if GLOBAL.get("emergency_stop"):
                break
    fok, dok = validar_fase2c_no_disco(provedores)
    dizer("  Emails extraidos: " + "{:,}".format(GLOBAL['emails_read']))
    marcar_fase("FASE2C_DOWNLOAD", dok, str(fok) + "/" + str(len(provedores)) + " ficheiros")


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
                veio_snap = False
                pf = None
                try:
                    if local and os.path.exists(local):
                        origem = local
                        veio_snap = True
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
                except Exception:
                    falha_pq += 1
                finally:
                    pf = None
                if APAGAR_PARQUETS_APOS_USO and veio_snap and origem:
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
    if total > 0:
        CHECKPOINT.registrar_provedor_baixado(prov, total, ok_pq)
    with GLOBAL["stats_lock"]:
        GLOBAL["pq_downloaded"] += ok_pq
        GLOBAL["pq_falhados"] += falha_pq
        GLOBAL["prov_processed"] += 1
        GLOBAL["emails_read"] += total
    return prov, total


# ============================================================
# FASE 2D - BLACKLIST
# ============================================================
def baixar_unknowns_acumulado():
    definir_fase("FASE 2D - Blacklist USER_UNKNOWN (dedup)")
    unknowns = set()
    if os.path.exists(UNKNOWN_FILE_LOCAL):
        try:
            with open(UNKNOWN_FILE_LOCAL, "r", encoding="utf-8", errors="ignore") as f:
                for row in csv.DictReader(f):
                    if row and "email" in row and row["email"]:
                        unknowns.add(row["email"].lower().strip())
            dizer("  Local: " + "{:,}".format(len(unknowns)) + " unknowns")
        except Exception:
            pass
    try:
        local = download_hf_com_retry(HF_LOGS_REPO,
                                      "blacklists/user_unknowns_acumulado.csv", "dataset")
        if local and os.path.exists(local):
            with open(local, "r", encoding="utf-8", errors="ignore") as f:
                for row in csv.DictReader(f):
                    if row and "email" in row and row["email"]:
                        unknowns.add(row["email"].lower().strip())
            dizer("  blacklists/ acumulado: " + "{:,}".format(len(unknowns)))
    except Exception as e:
        dizer("  (1a execucao normal: " + str(e)[:80] + ")")
    try:
        api = HfApi(token=HF_TOKEN)
        todos = list(api.list_repo_files(HF_LOGS_REPO, repo_type="dataset"))
        results_files = [f for f in todos
                         if f.startswith("results/") and "user_unknowns" in f
                         and f.endswith(".csv")]
        dizer("  results/ encontrados: " + str(len(results_files)))
        for fname in results_files:
            try:
                local = hf_hub_download(repo_id=HF_LOGS_REPO, filename=fname,
                                        repo_type="dataset", token=HF_TOKEN,
                                        force_download=True)
                if local and os.path.exists(local):
                    with open(local, "r", encoding="utf-8", errors="ignore") as f:
                        for row in csv.DictReader(f):
                            if row and "email" in row and row["email"]:
                                unknowns.add(row["email"].lower().strip())
            except Exception:
                pass
        bl_files = [f for f in todos
                    if f.startswith("blacklists/") and "user_unknowns" in f
                    and f.endswith(".csv")]
        for fname in bl_files:
            try:
                local = hf_hub_download(repo_id=HF_LOGS_REPO, filename=fname,
                                        repo_type="dataset", token=HF_TOKEN,
                                        force_download=True)
                if local and os.path.exists(local):
                    with open(local, "r", encoding="utf-8", errors="ignore") as f:
                        for row in csv.DictReader(f):
                            if row and "email" in row and row["email"]:
                                unknowns.add(row["email"].lower().strip())
            except Exception:
                pass
    except Exception as e:
        dizer("  ERRO ao listar results/: " + str(e)[:100])
    with GLOBAL["user_unknowns_lock"]:
        GLOBAL["user_unknowns"].update(unknowns)
    dizer("  Blacklist total deduplicada: " + "{:,}".format(len(GLOBAL["user_unknowns"])))
    try:
        os.makedirs(os.path.dirname(UNKNOWN_FILE_LOCAL) or ".", exist_ok=True)
        with open(UNKNOWN_FILE_LOCAL, "w", encoding="utf-8", newline="") as f:
            w = csv.writer(f)
            w.writerow(["email", "provedor", "primeiro_visto", "vezes_rejeitado"])
            for email in sorted(unknowns):
                w.writerow([email, "historico", datetime.now().isoformat(), 1])
    except Exception:
        pass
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
            fe = os.path.exists(UNKNOWN_FILE_LOCAL) and os.path.getsize(UNKNOWN_FILE_LOCAL) > 0
            with open(UNKNOWN_FILE_LOCAL, "a", encoding="utf-8", newline="") as f:
                w = csv.writer(f)
                if not fe:
                    w.writerow(["email", "provedor", "primeiro_visto", "vezes_rejeitado"])
                w.writerow([email, provedor, datetime.now().isoformat(), 1])
    except Exception:
        pass


def upload_unknowns_hf():
    if not os.path.exists(UNKNOWN_FILE_LOCAL):
        return
    try:
        api = HfApi(token=HF_TOKEN)
        api.upload_file(path_or_fileobj=UNKNOWN_FILE_LOCAL,
                        path_in_repo="blacklists/user_unknowns_acumulado.csv",
                        repo_id=HF_LOGS_REPO, repo_type="dataset", token=HF_TOKEN)
        ts = datetime.now().strftime('%Y%m%d_%H%M%S')
        api.upload_file(path_or_fileobj=UNKNOWN_FILE_LOCAL,
                        path_in_repo="results/user_unknowns_acumulado_" + ts + ".csv",
                        repo_id=HF_LOGS_REPO, repo_type="dataset", token=HF_TOKEN)
        with GLOBAL["user_unknowns_lock"]:
            uk = len(GLOBAL["user_unknowns"])
        dizer("  Blacklist enviada (" + "{:,}".format(uk) + ")")
    except Exception as e:
        dizer("  AVISO upload blacklist: " + str(e)[:100])


# ============================================================
# FASE 2.5 - ARACLOUD
# ============================================================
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


POLICY_ROUTING_SCRIPT = r"""
import sys,json,subprocess as sp
nics=json.loads(sys.argv[1])
def sh(c):
    r=sp.run(c,shell=True,stdout=sp.PIPE,stderr=sp.STDOUT,universal_newlines=True)
    return r.returncode,r.stdout.strip()
links={}
for l in sh('ip -o link')[1].splitlines():
    p=l.split()
    if 'link/ether' in p:
        links[p[p.index('link/ether')+1].lower()]=p[1].rstrip(':').split('@')[0]
for k in ('all','default'):
    sh('sysctl -qw net.ipv4.conf.%s.rp_filter=2'%k)
    sh('sysctl -qw net.ipv4.conf.%s.arp_ignore=1'%k)
    sh('sysctl -qw net.ipv4.conf.%s.arp_announce=2'%k)
ok_count=0
for i,n in enumerate(nics):
    dev=links.get(n.get('mac','').lower())
    if not dev:
        print('AVISO sem interface para',n['ip']); continue
    sh('ip link set %s up'%dev)
    sh('sysctl -qw net.ipv4.conf.%s.rp_filter=2'%dev)
    have=sh('ip -4 -o addr show dev %s'%dev)[1]
    if n['ip']+'/' not in have:
        if n.get('cidr'):
            rc,out=sh('ip addr add %s/%s dev %s'%(n['ip'],n['cidr'].split('/')[1],dev))
            if rc==0: print('addr add',n['ip'],dev,'OK')
        else:
            print('AVISO',n['ip'],'sem cidr'); continue
    if n.get('gw') and n.get('cidr'):
        t=100+i
        sh('ip route replace %s dev %s src %s table %d'%(n['cidr'],dev,n['ip'],t))
        sh('ip route replace default via %s dev %s table %d'%(n['gw'],dev,t))
        while sh('ip rule del from %s/32 table %d'%(n['ip'],t))[0]==0: pass
        sh('ip rule add from %s/32 table %d priority %d'%(n['ip'],t,1000+i))
        ok_count+=1
        print('OK',dev,n['ip'],'tabela',t)
    else:
        print('AVISO',n['ip'],'sem gateway')
print('TOTAL_OK:'+str(ok_count))
"""


def executar_setup_remoto(ssh_client, nics_enriched, timeout=60):
    nics_json = json.dumps(nics_enriched)
    quoted = shlex.quote(nics_json)
    cmd = "sudo -n python3 - " + quoted
    try:
        stdin, stdout, stderr = ssh_client.exec_command(cmd, timeout=timeout)
        stdin.write(POLICY_ROUTING_SCRIPT)
        stdin.channel.shutdown_write()
        out = stdout.read().decode(errors='replace')
        err = stderr.read().decode(errors='replace')
        rc = stdout.channel.recv_exit_status()
        debug_log("Setup remoto out: " + out[:500] + " | err: " + err[:200] + " | rc: " + str(rc))
        expected_ok = len(nics_enriched)
        if "TOTAL_OK:" in out:
            try:
                actual_ok = int(out.split("TOTAL_OK:")[-1].split()[0])
                if actual_ok >= expected_ok * 0.8:
                    return True, out, err
                else:
                    debug_log("Setup parcial: " + str(actual_ok) + "/" + str(expected_ok))
                    return False, out, err
            except Exception:
                pass
        return False, out, err
    except Exception as e:
        debug_log("executar_setup_remoto erro: " + str(e))
        return False, "", str(e)


SMTP_PROBE_SCRIPT = r"""
import sys,socket,ssl,json
alvos=json.loads(sys.argv[1])
src_ip=sys.argv[2]
res=[]
for nome,host in alvos:
    o={'nome':nome}
    try:
        dst=socket.getaddrinfo(host,25,socket.AF_INET,socket.SOCK_STREAM)[0][4][0]
        s=socket.socket(); s.settimeout(10); s.bind((src_ip,0)); s.connect((dst,25))
        b=s.recv(1024).decode(errors='ignore')
        if not b.startswith('220'):
            o['erro']='NO_BANNER'; res.append(o); s.close(); continue
        s.sendall(b'EHLO mx.validator.net\r\n')
        r=s.recv(4096).decode(errors='ignore')
        if 'STARTTLS' in r.upper():
            s.sendall(b'STARTTLS\r\n')
            t=s.recv(1024).decode(errors='ignore')
            if t.startswith('220'):
                ctx=ssl.create_default_context()
                ctx.check_hostname=False; ctx.verify_mode=ssl.CERT_NONE
                s=ctx.wrap_socket(s,server_hostname=host)
                s.sendall(b'EHLO mx.validator.net\r\n')
                ehlo2=s.recv(4096).decode(errors='ignore')
                if not ehlo2.startswith('250'):
                    o['erro']='EHLO_TLS_FAIL'; res.append(o); s.close(); continue
        s.sendall(b'MAIL FROM:<teste@example.com>\r\n')
        m=s.recv(1024).decode(errors='ignore')
        o['mail']=m[:3] if m else '---'
        try: s.sendall(b'RSET\r\n'); s.recv(1024)
        except: pass
        try: s.sendall(b'QUIT\r\n')
        except: pass
        s.close()
    except Exception as e:
        o['erro']=type(e).__name__+':'+str(e)[:80]
    res.append(o)
print(json.dumps(res))
"""


def probe_smtp_remoto_paralelo(ssh_client, ips_to_test, timeout=30):
    alvos = [
        ["gmail", "gmail-smtp-in.l.google.com"],
        ["outlook", "outlook-com.olc.protection.outlook.com"],
    ]
    results = {}
    lock = threading.Lock()

    def probe_one(ip):
        with PROBE_SEM:                       # [A6] max 8 canais em simultaneo
            alvos_json = json.dumps(alvos)
            quoted = shlex.quote(alvos_json)
            quoted_ip = shlex.quote(ip)
            cmd = "python3 - " + quoted + " " + quoted_ip
            try:
                stdin, stdout, stderr = ssh_client.exec_command(cmd, timeout=timeout)
                stdin.write(SMTP_PROBE_SCRIPT)
                stdin.channel.shutdown_write()
                out = stdout.read().decode(errors='replace').strip()
                if not out:
                    with lock:
                        results[ip] = False
                    return
                res = json.loads(out)
                ok = False
                for r in res:
                    mail = r.get("mail", "")
                    if mail.startswith("250") or mail.startswith("220"):
                        ok = True
                        break
                    if "erro" not in r:
                        ok = True
                        break
                    erro = r.get("erro", "")
                    if not ("timed out" in erro.lower() or "connection refused" in erro.lower()):
                        ok = True
                        break
                with lock:
                    results[ip] = ok
            except Exception as e:
                debug_log("probe erro " + ip + ": " + str(e))
                with lock:
                    results[ip] = False

    threads = []
    for ip in ips_to_test:
        t = threading.Thread(target=probe_one, args=(ip,))
        t.daemon = True
        t.start()
        threads.append(t)
    for t in threads:
        t.join(timeout=timeout + 5)
    return results


VALIDAR_BATCH_SCRIPT = r"""
import sys,socket,ssl,json,base64
payload=base64.b64decode(sys.argv[1]).decode()
args=json.loads(payload)
src_ip=args['src_ip']
mx_host=args['mx_host']
sender=args['sender']
emails=args['emails']
timeout=int(args.get('timeout',45))
results=[]
try:
    s=socket.socket(socket.AF_INET,socket.SOCK_STREAM)
    s.settimeout(timeout)
    s.bind((src_ip,0))
    s.connect((mx_host,25))
    def recv():
        buf=b''
        while True:
            try:
                d=s.recv(4096)
                if not d: break
                buf+=d
                try:
                    txt=buf.decode(errors='ignore')
                    lines=[x for x in txt.split('\r\n') if x]
                    if lines and len(lines[-1])>=4 and lines[-1][3]==' ': return lines
                except: pass
            except socket.timeout: break
            except: break
        try: return [buf.decode(errors='ignore')]
        except: return []
    def send(c): s.sendall((c+'\r\n').encode())
    banner=recv()
    if not banner or not banner[0].startswith('220'):
        print(json.dumps([{'error':'no_banner','resp':str(banner)[:80]}])); sys.exit(0)
    send('EHLO mx.validator.net')
    ehlo1=recv()
    tls_ok=any('STARTTLS' in l.upper() for l in ehlo1)
    if tls_ok:
        send('STARTTLS')
        st=recv()
        if st and st[0].startswith('220'):
            try:
                ctx=ssl.create_default_context()
                ctx.check_hostname=False; ctx.verify_mode=ssl.CERT_NONE
                s=ctx.wrap_socket(s,server_hostname=mx_host)
                send('EHLO mx.validator.net'); recv()
            except Exception as e:
                print(json.dumps([{'error':'tls_fail','resp':str(e)[:80]}])); sys.exit(0)
    send('MAIL FROM:<'+sender+'>')
    mf=recv()
    if not mf:
        print(json.dumps([{'error':'mf_drop'}])); sys.exit(0)
    if not mf[0].startswith('250'):
        print(json.dumps([{'error':'mf_rejected','code':mf[0][:3],'resp':mf[0][:100]}])); sys.exit(0)
    for em in emails:
        send('RCPT TO:<'+em+'>')
        rr=recv()
        if not rr:
            results.append({'email':em,'code':'000','resp':'drop'}); break
        code=rr[0][:3] if rr else '000'
        results.append({'email':em,'code':code,'resp':rr[0][:150]})
    try: send('RSET'); recv()
    except: pass
    try: send('QUIT'); s.close()
    except: pass
except Exception as e:
    results.append({'error':str(e)[:100]})
print(json.dumps(results))
"""


def validar_batch_remoto(ssh_client, src_ip, mx_host, sender_email, emails_batch, timeout=45):
    payload = {
        "src_ip": src_ip,
        "mx_host": mx_host,
        "sender": sender_email,
        "emails": emails_batch,
        "timeout": timeout,
    }
    payload_json = json.dumps(payload)
    b64_payload = base64.b64encode(payload_json.encode()).decode()
    quoted = shlex.quote(b64_payload)
    cmd = "python3 - " + quoted
    try:
        stdin, stdout, stderr = ssh_client.exec_command(cmd, timeout=timeout + 10)
        stdin.write(VALIDAR_BATCH_SCRIPT)
        stdin.channel.shutdown_write()
        out = stdout.read().decode(errors='replace').strip()
        err = stderr.read().decode(errors='replace').strip()
        if not out:
            return [{"error": "no_output", "stderr": err[:150]}]
        try:
            data = json.loads(out)
            return data if isinstance(data, list) else [data]
        except Exception:
            return [{"error": "parse", "raw": out[:150]}]
    except Exception as e:
        return [{"error": "exec", "msg": str(e)[:100]}]


# ============================================================
# [A5] SSH CLIENT POOL com slots fixos por IP
# ============================================================
class SSHClientPool:
    def __init__(self):
        self.pools = {}
        self.locks = {}

    def _novo_client(self, ip, pem_path, usuario):
        try:
            client = paramiko.SSHClient()
            client.set_missing_host_key_policy(paramiko.AutoAddPolicy())
            client.connect(hostname=ip, username=usuario, key_filename=pem_path,
                           timeout=SSH_CONNECT_TIMEOUT, banner_timeout=SSH_CONNECT_TIMEOUT,
                           auth_timeout=SSH_CONNECT_TIMEOUT,
                           allow_agent=False, look_for_keys=False)
            return client
        except Exception:
            try:
                pkey = paramiko.RSAKey.from_private_key_file(pem_path)
                client = paramiko.SSHClient()
                client.set_missing_host_key_policy(paramiko.AutoAddPolicy())
                client.connect(hostname=ip, username=usuario, pkey=pkey,
                               timeout=SSH_CONNECT_TIMEOUT, banner_timeout=SSH_CONNECT_TIMEOUT,
                               auth_timeout=SSH_CONNECT_TIMEOUT,
                               allow_agent=False, look_for_keys=False)
                return client
            except Exception as e:
                debug_log("SSHClientPool novo " + ip + ": " + str(e)[:100])
                return None

    def _is_alive(self, client):
        try:
            transport = client.get_transport()
            return transport is not None and transport.is_active()
        except Exception:
            return False

    def garantir_slots(self, ip, pem_path, usuario, n):
        """Cria/garante n conexoes DISTINTAS para este IP."""
        with GLOBAL_SSH_POOL_LOCK:
            if ip not in self.pools:
                self.pools[ip] = []
                self.locks[ip] = threading.Lock()
        with self.locks[ip]:
            self.pools[ip] = [c for c in self.pools[ip] if self._is_alive(c)]
            while len(self.pools[ip]) < n:
                client = self._novo_client(ip, pem_path, usuario)
                if client is None:
                    break
                self.pools[ip].append(client)
            return list(self.pools[ip])

    def close_all(self):
        with GLOBAL_SSH_POOL_LOCK:
            for ip, clients in self.pools.items():
                for client in clients:
                    try:
                        client.close()
                    except Exception:
                        pass
            self.pools.clear()

SSH_POOL = SSHClientPool()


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
        except Exception:
            return credenciais
        pastas = sorted({f.split("/")[0] for f in fs if f.startswith("servidor-") and "/" in f})
        dizer("  Aracloud: " + str(len(pastas)) + " pastas servidor-* no repo: " + ", ".join(pastas))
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
                local_cred = hf_hub_download(repo_id=HF_ARACLOUD_REPO, filename=fcred,
                                             repo_type="dataset", token=HF_TOKEN,
                                             force_download=True)
                with open(local_cred, "r", encoding="utf-8") as f:
                    dados = json.load(f)
                if "api" not in dados:
                    dados["api"] = {}
                if fcontas:
                    local_contas = hf_hub_download(repo_id=HF_ARACLOUD_REPO, filename=fcontas,
                                                   repo_type="dataset", token=HF_TOKEN,
                                                   force_download=True)
                    with open(local_contas, "r", encoding="utf-8") as f:
                        cd = json.load(f)
                    for k in ("domain_id", "project_id", "identity_url"):
                        if k in cd:
                            dados["api"][k] = cd[k]
                pem_path = ""
                if fpem in fs:
                    pem_path = hf_hub_download(repo_id=HF_ARACLOUD_REPO, filename=fpem,
                                               repo_type="dataset", token=HF_TOKEN,
                                               force_download=True)
                    try:
                        os.chmod(pem_path, 0o600)
                    except Exception:
                        pass
                credenciais[pasta] = {"cred": dados, "pem_path": pem_path}
            except Exception as e:
                debug_log("aracloud cred " + pasta + ": " + str(e)[:120])
        return credenciais

    def _autenticar(self, nome, cred):
        api = cred.get("api", {})
        user = api.get("utilizador") or api.get("user", "")
        password = api.get("password") or api.get("pass", "")
        domain_id = api.get("domain_id", "default")
        project_id = api.get("project_id", "")
        auth_url = (api.get("identity_url") or self.auth_url).rstrip("/")
        if not user or not password:
            return None
        identity = {"methods": ["password"],
                    "password": {"user": {"name": user, "domain": {"id": domain_id},
                                          "password": password}}}
        try:
            token = None
            catalog = []
            if project_id:
                r = requests.post(auth_url + "/auth/tokens",
                                  json={"auth": {"identity": identity,
                                                 "scope": {"project": {"id": project_id}}}},
                                  timeout=30, verify=False)
                if r.status_code in (200, 201):
                    token = r.headers.get("X-Subject-Token")
                    try:
                        catalog = r.json().get("token", {}).get("catalog", [])
                    except Exception:
                        pass
            if not token:
                r1 = requests.post(auth_url + "/auth/tokens",
                                   json={"auth": {"identity": identity}},
                                   timeout=30, verify=False)
                if r1.status_code not in (200, 201):
                    return None
                t1 = r1.headers.get("X-Subject-Token")
                projects = []
                try:
                    rp = requests.get(auth_url + "/auth/projects",
                                      headers={"X-Auth-Token": t1}, timeout=30, verify=False)
                    if rp.status_code == 200:
                        projects = rp.json().get("projects", [])
                except Exception:
                    pass
                if not projects:
                    return None
                pid = project_id or projects[0].get("id")
                r2 = requests.post(auth_url + "/auth/tokens",
                                   json={"auth": {"identity": identity,
                                                  "scope": {"project": {"id": pid}}}},
                                   timeout=30, verify=False)
                if r2.status_code not in (200, 201):
                    return None
                token = r2.headers.get("X-Subject-Token")
                try:
                    catalog = r2.json().get("token", {}).get("catalog", [])
                except Exception:
                    pass
            if token:
                self.tokens[nome] = token
                for service in catalog:
                    if service.get("type") == "compute":
                        for ep in service.get("endpoints", []):
                            if ep.get("interface") == "public":
                                self.compute_urls[nome] = ep.get("url", "").rstrip("/")
                                break
                    if service.get("type") == "network":
                        for ep in service.get("endpoints", []):
                            if ep.get("interface") == "public":
                                self.network_urls[nome] = ep.get("url", "").rstrip("/")
                                break
                return token
        except Exception:
            pass
        return None

    def _listar_servidor(self, nome, cred):
        token = self.tokens.get(nome)
        cu = self.compute_urls.get(nome)
        if not token or not cu:
            return None
        hostname = cred.get("hostname", "") or cred.get("name", "") or cred.get("api", {}).get("name", "")
        try:
            r = requests.get(cu + "/servers/detail",
                             headers={"X-Auth-Token": token}, timeout=30, verify=False)
            if r.status_code == 200:
                servers = r.json().get("servers", [])
                for s in servers:
                    if hostname and (s.get("name") == hostname or hostname in s.get("name", "")):
                        return s
                if servers:
                    return servers[0]
        except Exception:
            pass
        return None

    # [A1] SSH PARALELO identico ao script de teste que funcionou
    def _abrir_ssh_paralelo(self, nome, ips, pem_path):
        if paramiko is None or not pem_path or not os.path.exists(pem_path):
            return None, None, None

        def tenta(ip):
            for usuario in ("ubuntu", "root"):
                try:
                    client = paramiko.SSHClient()
                    client.set_missing_host_key_policy(paramiko.AutoAddPolicy())
                    try:
                        client.connect(hostname=ip, username=usuario, key_filename=pem_path,
                                       timeout=SSH_CONNECT_TIMEOUT,
                                       banner_timeout=SSH_CONNECT_TIMEOUT,
                                       auth_timeout=SSH_CONNECT_TIMEOUT,
                                       allow_agent=False, look_for_keys=False)
                    except Exception:
                        pkey = paramiko.RSAKey.from_private_key_file(pem_path)
                        client.connect(hostname=ip, username=usuario, pkey=pkey,
                                       timeout=SSH_CONNECT_TIMEOUT,
                                       banner_timeout=SSH_CONNECT_TIMEOUT,
                                       auth_timeout=SSH_CONNECT_TIMEOUT,
                                       allow_agent=False, look_for_keys=False)
                    return ip, client, usuario
                except Exception:
                    continue
            return ip, None, None

        resultados = []
        with concurrent.futures.ThreadPoolExecutor(max_workers=min(10, len(ips) or 1)) as ex:
            for r in ex.map(tenta, ips):
                resultados.append(r)
        for ip, cli, usr in resultados:
            if cli is not None:
                return ip, cli, usr
        return None, None, None

    def _enriquecer_nics_via_neutron(self, nome, server_id, nics_basic):
        token = self.tokens.get(nome)
        nu = self.network_urls.get(nome)
        if not token or not nu:
            return nics_basic
        base = nu.rstrip('/')
        if not base.endswith('/v2.0'):
            base += '/v2.0'
        try:
            ports_r = requests.get(base + '/ports',
                                   params={'device_id': server_id},
                                   headers={"X-Auth-Token": token},
                                   timeout=20)
            if ports_r.status_code != 200:
                return nics_basic
            ports = ports_r.json().get("ports", [])
            subs = {}
            for p in ports:
                for fx in p.get('fixed_ips', []):
                    sid = fx.get('subnet_id')
                    if sid and sid not in subs:
                        sr = requests.get(base + '/subnets/' + sid,
                                          headers={"X-Auth-Token": token}, timeout=20)
                        if sr.status_code == 200:
                            subs[sid] = sr.json().get('subnet', {})
            for n in nics_basic:
                for p in ports:
                    for fx in p.get('fixed_ips', []):
                        if fx.get('ip_address') == n['ip']:
                            n['mac'] = p.get('mac_address', '').lower()
                            sid = fx.get('subnet_id')
                            if sid and sid in subs:
                                n['cidr'] = subs[sid].get('cidr')
                                n['gw'] = subs[sid].get('gateway_ip')
        except Exception as e:
            debug_log("_enriquecer_nics_via_neutron: " + str(e)[:150])
        return nics_basic

    # [A3] retorna (info, motivo) - nunca falha em silencio
    def _inicializar_conta(self, nome, dados, ips_cache):
        if GLOBAL.get("emergency_stop"):
            return None, "emergency_stop"
        cred = dados["cred"]
        pem = dados["pem_path"]
        if not pem:
            return None, "sem k.pem no repo"
        token = self._autenticar(nome, cred)
        if not token:
            return None, "auth falhou (401/sem token)"
        sv = self._listar_servidor(nome, cred)
        if not sv:
            return None, "servidor nao encontrado na API"
        sv_id = sv.get("id")

        ips_basicos = []
        if ips_cache and ips_cache.get("ips_smtp_ok"):
            ips_basicos = ips_cache["ips_smtp_ok"]
        else:
            for rede, lista in sv.get("addresses", {}).items():
                for a in lista:
                    if a.get("version") == 4 and ip_publico_valido(a.get("addr")):
                        ips_basicos.append({
                            "ip": a["addr"],
                            "mac": a.get("OS-EXT-IPS-MAC:mac_addr", "").lower()
                        })
        if not ips_basicos:
            return None, "sem IPs publicos na VM"
        dizer("  " + nome + ": " + str(len(ips_basicos)) + " IPs descobertos")

        ips_enriquecidos = self._enriquecer_nics_via_neutron(nome, sv_id, ips_basicos)

        primary_ip, ssh_client, usuario = self._abrir_ssh_paralelo(
            nome, [n["ip"] for n in ips_enriquecidos], pem)
        if not ssh_client:
            return None, "sem SSH em nenhum IP (timeout 6s)"
        dizer("  " + nome + ": SSH ok via " + str(primary_ip))

        ok_setup, out, err = executar_setup_remoto(ssh_client, ips_enriquecidos, timeout=60)
        if ok_setup:
            dizer("  " + nome + ": policy routing OK")
        else:
            dizer("  AVISO " + nome + ": policy routing falhou (sudo?)")
            debug_log("Setup " + nome + " out: " + out[:300] + " err: " + err[:300])

        ips_para_testar = [nic["ip"] for nic in ips_enriquecidos]
        dizer("  " + nome + ": testando SMTP em " + str(len(ips_para_testar)) + " IPs (paralelo)...")
        probe_results = probe_smtp_remoto_paralelo(ssh_client, ips_para_testar)
        ips_smtp_ok = [nic for nic in ips_enriquecidos if probe_results.get(nic["ip"], False)]
        dizer("  " + nome + ": " + str(len(ips_smtp_ok)) + "/" +
              str(len(ips_enriquecidos)) + " IPs com SMTP OK")
        if not ips_smtp_ok:
            try:
                ssh_client.close()
            except Exception:
                pass
            with GLOBAL["vps_quarantine_lock"]:
                GLOBAL["vps_quarantine"][primary_ip] = {
                    "nome": nome, "motivo": "porta 25 bloqueada"}
            return None, "todos os IPs sem SMTP (porta 25)"

        return {"pem": pem, "primario": primary_ip, "usuario": usuario,
                "ssh_client": ssh_client, "ips_smtp_ok": ips_smtp_ok,
                "server_id": sv_id}, "OK"

    # [A2]+[A3]+[A4] inicializacao com budget, relatorio e retry
    def inicializar(self):
        hoje = datetime.now(timezone.utc).strftime("%Y-%m-%d")
        if GLOBAL.get("aracloud_data_reset") != hoje:
            GLOBAL["aracloud_ips_usados_hoje"] = set()
            GLOBAL["aracloud_data_reset"] = hoje
        credenciais = self._carregar_credenciais_hf()
        dizer("  Aracloud: " + str(len(credenciais)) + " contas com credenciais")
        ips_salvos = CHECKPOINT.obter_ips_servidores()

        resultados = {}
        lock_rel = threading.Lock()

        def runner(nome, dados, cache):
            try:
                info, motivo = self._inicializar_conta(nome, dados, cache)
            except Exception as e:
                info, motivo = None, "excecao: " + str(e)[:80]
            with lock_rel:
                resultados[nome] = (info, motivo)

        threads = []
        for nome, dados in credenciais.items():
            t = threading.Thread(target=runner, args=(nome, dados, ips_salvos.get(nome)),
                                 daemon=True)
            threads.append(t)
            t.start()
        for t in threads:
            t.join(FASE25_BUDGET_SEG)
        for t in threads:
            if t.is_alive():
                dizer("  AVISO: conta ainda pendurada apos budget - continua em background")

        # [A4] retry paralelo das falhadas
        falhados = [n for n, (i, m) in resultados.items() if i is None]
        if falhados and not GLOBAL.get("emergency_stop"):
            dizer("  Retry de " + str(len(falhados)) + " contas falhadas: " + ", ".join(falhados))
            threads2 = []
            for nome in falhados:
                t = threading.Thread(target=runner, args=(nome, credenciais[nome], None),
                                     daemon=True)
                threads2.append(t)
                t.start()
            for t in threads2:
                t.join(FASE25_RETRY_BUDGET_SEG)

        # [A3] relatorio conta-a-conta
        dizer("  RELATORIO DE CONTAS ARA CLOUD:")
        for nome in sorted(resultados.keys()):
            info, motivo = resultados[nome]
            estado = ("OK " + str(len(info["ips_smtp_ok"])) + " IPs") if info else ("FALHOU (" + str(motivo) + ")")
            dizer("    - " + nome + ": " + estado)
            with RELATORIO_LOCK:
                RELATORIO_CONTAS[nome] = estado

        servidores_info = {n: i for n, (i, m) in resultados.items() if i}
        with GLOBAL["aracloud_lock"]:
            GLOBAL["servidores_info"] = servidores_info

        CHECKPOINT.salvar_ips_servidores(
            {n: {"pem": v.get("pem", ""), "primario": v.get("primario", ""),
                 "ips_smtp_ok": [{"ip": ip["ip"], "mac": ip.get("mac", ""), "cidr": ip.get("cidr", ""), "gw": ip.get("gw", "")} for ip in v.get("ips_smtp_ok", [])],
                 "server_id": v.get("server_id", "")}
             for n, v in servidores_info.items()})

        total_ips = 0
        with GLOBAL_IP_REG_LOCK:
            for info in servidores_info.values():
                for ip_info in info.get("ips_smtp_ok", []):
                    ip = ip_info["ip"]
                    if ip not in GLOBAL["aracloud_ips_ativos"]:
                        GLOBAL["aracloud_ips_ativos"].append(ip)
                    GLOBAL["aracloud_ips_usados_hoje"].add(ip)
                    total_ips += 1 if ip in GLOBAL["aracloud_ips_ativos"] else 0
        total_ips = sum(len(v.get("ips_smtp_ok", [])) for v in servidores_info.values())

        if len(servidores_info) < len(credenciais):
            dizer("  AVISO: apenas " + str(len(servidores_info)) + "/" + str(len(credenciais)) +
                  " contas funcionais - motivos no relatorio acima")
        dizer("  " + str(len(servidores_info)) + " servidores, " + str(total_ips) + " IPs SMTP OK")
        marcar_fase("FASE25_ARACLOUD", total_ips > 0,
                    str(total_ips) + " IPs em " + str(len(servidores_info)) + " servidores")
        return total_ips


# ============================================================
# CLASSIFICAR RESPOSTA SMTP
# ============================================================
def classificar_resposta_smtp(smtp_code, smtp_message, provedor):
    code = int(smtp_code) if smtp_code else 0
    msg_low = str(smtp_message or "").lower()
    if 200 <= code < 300:
        return "ACEITE"
    if code == 421:
        return "CONEXAO_FECHADA"
    if code == 450:
        return "MAILBOX_BUSY"
    if code == 451:
        if "greylist" in msg_low or provedor in PROVEDORES_GREYLIST:
            return "GREYLIST"
        return "TEMPORARIA"
    if code == 452:
        return "TOO_MANY"
    if 400 <= code < 500:
        tks = ["too many", "rate limit", "try again", "temporarily", "throttl",
               "limit exceeded", "greylist", "quota exceeded"]
        if any(k in msg_low for k in tks):
            return "THROTTLE"
        return "TEMPORARIA"
    if code == 530 and "starttls" in msg_low:
        return "TLS_OBRIGATORIO"
    if code == 550:
        return "USER_UNKNOWN"
    if code == 552:
        return "QUOTA_EXCEEDED"
    if code == 553:
        return "INVALID_DOMAIN"
    if code == 554:
        return "BLACKLIST"
    if 500 <= code < 600:
        if any(k in msg_low for k in ["user unknown", "no such user", "does not exist",
                                       "invalid recipient", "mailbox not found",
                                       "unknown user", "recipient rejected"]):
            return "USER_UNKNOWN"
        if any(k in msg_low for k in ["spam", "blocked", "blacklist", "rbl", "reputation"]):
            return "REPUTACAO"
        return "PERMANENTE"
    return "DESCONHECIDA"


# ============================================================
# RETRY + GREYLIST
# ============================================================
class RetryQueue:
    def __init__(self):
        self.items = deque()
        self.lock = threading.Lock()

    def adicionar(self, email, provedor, attempts=1):
        if attempts > MAX_RETRY_ATTEMPTS:
            with GLOBAL["stats_lock"]:
                GLOBAL["smtp_abandonados"] += 1
            return False
        with self.lock:
            if len(self.items) >= RETRY_QUEUE_MAX_SIZE:
                with GLOBAL["stats_lock"]:
                    GLOBAL["smtp_abandonados"] += 1
                return False
        delay = RETRY_BACKOFF_BASE * (RETRY_BACKOFF_MULTIPLIER ** (attempts - 1))
        with self.lock:
            self.items.append((email, provedor, attempts, time.time() + delay))
        with GLOBAL["stats_lock"]:
            GLOBAL["smtp_retries"] += 1
        return True

    def obter_prontos(self, max_items=500):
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

    def pendentes_provedor(self, provedor):
        with self.lock:
            return sum(1 for it in self.items if it[1] == provedor)


RETRY_QUEUE = RetryQueue()


def adicionar_greylist(provedor, emails, tentativa):
    delay = GREYLIST_DELAY_1 if tentativa == 1 else GREYLIST_DELAY_2
    with GLOBAL["greylist_lock"]:
        GLOBAL["greylist_queue"].setdefault(provedor, [])
        for em in emails:
            GLOBAL["greylist_queue"][provedor].append(
                {"email": em, "tentativa": tentativa, "retry_em": time.time() + delay})


def obter_greylist_prontos(provedor, max_items=500):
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


def greylist_pendentes(provedor):
    with GLOBAL["greylist_lock"]:
        return len(GLOBAL["greylist_queue"].get(provedor, []))


def pendencias_provedor(provedor):
    return RETRY_QUEUE.pendentes_provedor(provedor) + greylist_pendentes(provedor)


def salvar_checkpoint_smtp():
    try:
        with GLOBAL["stats_lock"]:
            stats = {k: GLOBAL.get(k, 0) for k in
                     ["smtp_tentativas", "smtp_aceites", "smtp_rejeitados",
                      "smtp_user_unknown", "smtp_erros", "smtp_conexoes",
                      "smtp_4xx", "smtp_5xx", "smtp_retries", "smtp_abandonados"]}
            uk = GLOBAL["smtp_aceites"]
        CHECKPOINT.salvar_smtp_stats(stats)
        with GLOBAL["por_provedor_lock"]:
            CHECKPOINT.salvar_por_provedor(dict(GLOBAL.get("por_provedor", {})))
        with GLOBAL["stats_lock"]:
            GLOBAL["smtp_aceites_ultima_checkpoint"] = uk
    except Exception:
        pass


def talvez_salvar_checkpoint():
    with GLOBAL["stats_lock"]:
        diff = GLOBAL["smtp_aceites"] - GLOBAL.get("smtp_aceites_ultima_checkpoint", 0)
    if diff >= CHECKPOINT_SAVE_INTERVAL:
        salvar_checkpoint_smtp()


def agregar_por_provedor(prov, res):
    campos = ("aceites", "tentados", "rejeitados", "erros", "user_unknown",
              "smtp_4xx", "smtp_5xx", "smtp_retries")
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
# NUCLEO: VALIDAR PROVEDOR
# ============================================================
def validar_para_provedor(task):
    prov, mx_list, senders_pool, worker_ctx = task
    wid = worker_ctx.get("worker_id", "---")
    wip = worker_ctx.get("ip", "---")
    ssh_client = worker_ctx.get("ssh_client")
    path = os.path.join(DIR_EMAILS, prov + ".txt")
    res = {"provedor": prov, "aceites": 0, "tentados": 0, "rejeitados": 0,
           "erros": 0, "user_unknown": 0, "smtp_4xx": 0, "smtp_5xx": 0,
           "smtp_retries": 0, "concluido": False, "circuit_breaker": False}

    if not os.path.exists(path) or os.path.getsize(path) == 0 or not senders_pool or not ssh_client:
        return res
    try:
        transport = ssh_client.get_transport()
        if not transport or not transport.is_active():
            return res
    except Exception:
        return res
    with GLOBAL["cooldown_lock"]:
        if GLOBAL["provedor_cooldown"].get(prov, 0) > time.time():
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
    if cp_info and (cp_info.get("concluido", False) or
                    (total_linhas > 0 and offset_inicial >= total_linhas)):
        res["concluido"] = True
        return res

    rcpt_limit = obter_batch_size(prov)
    try:
        fh = open(path, "r", encoding="utf-8", errors="ignore")
    except Exception:
        return res
    linhas_consumidas = offset_inicial
    try:
        for _ in range(offset_inicial):
            if not fh.readline():
                break
    except Exception:
        pass

    sender_idx = random.randint(0, max(0, len(senders_pool) - 1))
    prover_abort = False
    conn_fails = 0
    ciclos_espera = 0

    try:
        while not GLOBAL.get("emergency_stop") and not prover_abort:
            if check_stop_file():
                break
            janela_bruta = [l.strip() for l in islice(fh, EMAILS_JANELA_ENVIO)]
            if not janela_bruta:
                if linhas_consumidas >= total_linhas:
                    if pendencias_provedor(prov) > 0 and ciclos_espera < MAX_PENDING_WAIT_CYCLES:
                        ciclos_espera += 1
                        time.sleep(30)
                        continue
                    res["concluido"] = True
                break
            linhas_consumidas += len(janela_bruta)
            janela = []
            janela_set = set()
            for email in janela_bruta:
                if not email or "@" not in email:
                    continue
                email = email.lower().strip()
                if email.startswith("@") or email.endswith("@"):
                    continue
                with GLOBAL["user_unknowns_lock"]:
                    if email in GLOBAL["user_unknowns"]:
                        continue
                if email not in janela_set:
                    janela_set.add(email)
                    janela.append(email)
            for re_mail, re_prov, re_att in RETRY_QUEUE.obter_prontos(max_items=500):
                if re_prov == prov and re_mail not in janela_set:
                    janela_set.add(re_mail)
                    janela.append(re_mail)
            for g_item in obter_greylist_prontos(prov, max_items=500):
                if g_item["email"] not in janela_set:
                    janela_set.add(g_item["email"])
                    janela.append(g_item["email"])
            if not janela:
                continue
            random.shuffle(janela)
            fila = deque(janela)
            ciclos_espera = 0

            while fila and not GLOBAL.get("emergency_stop") and not prover_abort:
                if check_stop_file():
                    break
                mx_host = None
                for mx in mx_list:
                    mx_ip = resolver_hostname_para_ip(mx)
                    if mx_ip:
                        mx_host = mx
                        break
                if not mx_host:
                    res["erros"] += 1
                    conn_fails += 1
                    with GLOBAL["stats_lock"]:
                        GLOBAL["smtp_erros"] += 1
                    if conn_fails >= 20:
                        prover_abort = True
                        res["circuit_breaker"] = True
                        with GLOBAL["cooldown_lock"]:
                            GLOBAL["provedor_cooldown"][prov] = time.time() + 1800
                        break
                    continue

                sender = senders_pool[sender_idx % len(senders_pool)]
                sender_idx += 1
                bs = min(rcpt_limit, len(fila), MAX_RCPT_POR_CONEXAO)
                if bs <= 0:
                    bs = 1
                batch = [fila.popleft() for _ in range(bs)]
                if not batch:
                    break

                res["tentados"] += len(batch)
                with GLOBAL["stats_lock"]:
                    GLOBAL["smtp_tentativas"] += len(batch)
                    GLOBAL["smtp_conexoes"] += 1

                results = validar_batch_remoto(
                    ssh_client, wip, mx_host, sender['sender_email'],
                    batch, timeout=SSH_EXEC_TIMEOUT)

                if not results:
                    res["erros"] += 1
                    conn_fails += 1
                    with GLOBAL["stats_lock"]:
                        GLOBAL["smtp_erros"] += 1
                    fila.extendleft(reversed(batch))
                    continue

                if (isinstance(results, list) and len(results) == 1 and
                        results[0].get("error") and "email" not in results[0]):
                    err = results[0].get("error", "")
                    if err in ("no_banner", "tls_fail", "exec", "no_output", "parse"):
                        res["erros"] += 1
                        conn_fails += 1
                        with GLOBAL["stats_lock"]:
                            GLOBAL["smtp_erros"] += 1
                        fila.extendleft(reversed(batch))
                        if conn_fails >= 10:
                            with GLOBAL["cooldown_lock"]:
                                GLOBAL["provedor_cooldown"][prov] = time.time() + 300
                        continue
                    if err == "mf_drop":
                        res["smtp_4xx"] += 1
                        with GLOBAL["stats_lock"]:
                            GLOBAL["smtp_4xx"] += 1
                        with GLOBAL["cooldown_lock"]:
                            GLOBAL["provedor_cooldown"][prov] = time.time() + 300
                        prover_abort = True
                        break
                    if err == "mf_rejected":
                        res["smtp_5xx"] += 1
                        with GLOBAL["stats_lock"]:
                            GLOBAL["smtp_5xx"] += 1
                        fila.extendleft(reversed(batch))
                        continue

                conn_fails = 0
                aceitos = []
                grey_batch = []
                too_many = False

                for r in results:
                    if "error" in r:
                        continue
                    em = r.get("email", "")
                    code = r.get("code", "000")
                    resp = r.get("resp", "")
                    if code.startswith("25"):
                        aceitos.append(em)
                    else:
                        classe = classificar_resposta_smtp(code, resp, prov)
                        if classe == "USER_UNKNOWN":
                            res["user_unknown"] += 1
                            with GLOBAL["stats_lock"]:
                                GLOBAL["smtp_user_unknown"] += 1
                            salvar_unknown(em, prov)
                        elif classe == "GREYLIST":
                            res["smtp_4xx"] += 1
                            with GLOBAL["stats_lock"]:
                                GLOBAL["smtp_4xx"] += 1
                            grey_batch.append(em)
                        elif classe == "TOO_MANY":
                            res["smtp_4xx"] += 1
                            with GLOBAL["stats_lock"]:
                                GLOBAL["smtp_4xx"] += 1
                            too_many = True
                            fila.appendleft(em)
                        elif classe in ("TEMPORARIA", "THROTTLE", "CONEXAO_FECHADA"):
                            res["smtp_4xx"] += 1
                            with GLOBAL["stats_lock"]:
                                GLOBAL["smtp_4xx"] += 1
                            with GLOBAL["stats_lock"]:
                                prev = GLOBAL.setdefault("retry_attempts_map", {}).get((prov, em), 0)
                            RETRY_QUEUE.adicionar(em, prov, attempts=prev + 1)
                        elif classe in ("BLACKLIST", "REPUTACAO"):
                            res["smtp_5xx"] += 1
                            with GLOBAL["stats_lock"]:
                                GLOBAL["smtp_5xx"] += 1
                            res["rejeitados"] += 1
                            with GLOBAL["cooldown_lock"]:
                                GLOBAL["provedor_cooldown"][prov] = time.time() + 1800
                            prover_abort = True
                            break
                        else:
                            res["smtp_5xx"] += 1
                            with GLOBAL["stats_lock"]:
                                GLOBAL["smtp_5xx"] += 1
                            res["rejeitados"] += 1

                if grey_batch:
                    for em_gl in grey_batch:
                        with GLOBAL["stats_lock"]:
                            prev_gl = GLOBAL.setdefault("greylist_attempts_map", {}).get((prov, em_gl), 0)
                        new_t = prev_gl + 1
                        if new_t > MAX_RETRY_ATTEMPTS:
                            with GLOBAL["stats_lock"]:
                                GLOBAL["smtp_abandonados"] += 1
                                GLOBAL["greylist_attempts_map"].pop((prov, em_gl), None)
                            continue
                        with GLOBAL["stats_lock"]:
                            GLOBAL["greylist_attempts_map"][(prov, em_gl)] = new_t
                        adicionar_greylist(prov, [em_gl], tentativa=new_t)

                if too_many:
                    novo_lim, _ = adaptar_batch_size(prov, {"too_many_at": len(batch)})
                    rcpt_limit = novo_lim

                if aceitos:
                    res["aceites"] += len(aceitos)
                    with GLOBAL["stats_lock"]:
                        GLOBAL["smtp_aceites"] += len(aceitos)
                    for em_a in aceitos:
                        GLOBAL.get("retry_attempts_map", {}).pop((prov, em_a), None)
                        GLOBAL.get("greylist_attempts_map", {}).pop((prov, em_a), None)
                    talvez_salvar_checkpoint()

                if prover_abort:
                    nao_proc = [b for b in batch if b not in set(aceitos)]
                    if nao_proc:
                        fila.extendleft(reversed(nao_proc))
                    break

    except Exception:
        debug_log("validar_para_provedor " + prov + ": " + traceback.format_exc())
    finally:
        try:
            fh.close()
        except Exception:
            pass

    try:
        concluido = bool(total_linhas > 0 and linhas_consumidas >= total_linhas
                         and pendencias_provedor(prov) == 0)
        res["concluido"] = concluido
        CHECKPOINT.atualizar_provedor_index(prov, linhas_consumidas,
                                            aceites_iniciais + res["aceites"],
                                            concluido=concluido, total_linhas=total_linhas)
    except Exception:
        pass

    agregar_por_provedor(prov, res)
    if res["concluido"]:
        with GLOBAL["stats_lock"]:
            GLOBAL["provedores_concluidos_set"].add(prov)
            GLOBAL["provs_concluidos"] = len(GLOBAL["provedores_concluidos_set"])
    return res


# ============================================================
# WORKER LOOP
# ============================================================
def worker_loop_validacao(worker_ctx, mxs, senders):
    wid = worker_ctx.get("worker_id", "---")
    wip = worker_ctx.get("ip", "---")
    idx = worker_ctx.get("idx", 0)
    todos = list(PROVEDORES_USAVEIS)
    if not todos:
        with GLOBAL["workers_lock"]:
            GLOBAL["workers_ativos"] = max(0, GLOBAL.get("workers_ativos", 0) - 1)
        return
    rot = idx % len(todos)
    queue_p = deque(todos[rot:] + todos[:rot])
    ciclos = 0
    try:
        while queue_p and not GLOBAL.get("emergency_stop"):
            if check_stop_file():
                break
            prov = queue_p.popleft()
            if prov not in mxs or not mxs[prov]:
                continue
            with GLOBAL["cooldown_lock"]:
                if GLOBAL["provedor_cooldown"].get(prov, 0) > time.time():
                    queue_p.append(prov)
                    ciclos += 1
                    time.sleep(random.uniform(3, 8))
                    continue
            cp_info = CHECKPOINT.obter_provedor_index(prov)
            if cp_info and cp_info.get("concluido", False):
                continue
            if not reclamar_provedor(prov):
                queue_p.append(prov)
                ciclos += 1
                time.sleep(random.uniform(2, 6))
                continue
            try:
                task = (prov, mxs[prov], senders, worker_ctx)
                resultado = validar_para_provedor(task)
                if resultado.get("tentados", 0) > 0:
                    ciclos = 0
                else:
                    ciclos += 1
                if resultado.get("circuit_breaker"):
                    continue
                with GLOBAL["cooldown_lock"]:
                    if GLOBAL["provedor_cooldown"].get(prov, 0) > time.time():
                        continue
                if not resultado.get("concluido"):
                    queue_p.append(prov)
            except Exception:
                ciclos += 1
            finally:
                libertar_provedor(prov)
            if ciclos > len(todos) * 2:
                time.sleep(60)
                ciclos = 0
            time.sleep(random.uniform(0.2, 0.5))
    finally:
        with GLOBAL["workers_lock"]:
            GLOBAL["workers_ativos"] = max(0, GLOBAL.get("workers_ativos", 0) - 1)


# ============================================================
# FASE 6 - VALIDACAO MASSIVA (500 WORKERS)
# ============================================================
def fase_validacao_massiva(mxs, senders):
    definir_fase("FASE 6 - Validacao massiva RCPT-ONLY (500 workers)")
    faltam = fases_faltantes_para_validacao()
    if faltam:
        dizer("  FASE 6 BLOQUEADA: " + ", ".join(faltam))
        marcar_fase("FASE6_VALIDACAO", False, "bloqueada")
        return
    if not senders:
        marcar_fase("FASE6_VALIDACAO", False, "sem senders")
        return

    ficheiros_ok = 0
    for prov in mxs.keys():
        path = os.path.join(DIR_EMAILS, prov + ".txt")
        if os.path.exists(path) and os.path.getsize(path) > 0:
            ficheiros_ok += 1
    if ficheiros_ok == 0:
        dizer("  NENHUM ficheiro. A re-baixar...")
        baixar_todos_emails_paralelo(sorted(mxs.keys()))
        ficheiros_ok = sum(1 for p in mxs.keys()
                           if os.path.exists(os.path.join(DIR_EMAILS, p + ".txt"))
                           and os.path.getsize(os.path.join(DIR_EMAILS, p + ".txt")) > 0)
    if ficheiros_ok == 0:
        marcar_fase("FASE6_VALIDACAO", False, "0 ficheiros")
        return

    mxs_validos = {}
    for prov, mx_list in mxs.items():
        path = os.path.join(DIR_EMAILS, prov + ".txt")
        if os.path.exists(path) and os.path.getsize(path) > 0:
            mxs_validos[prov] = mx_list
    dizer("  Provedores com ficheiro: " + str(len(mxs_validos)) + "/" + str(len(mxs)))

    if not fase_ja_completa("FASE2C_DOWNLOAD") and mxs_validos:
        marcar_fase("FASE2C_DOWNLOAD", True,
                    str(len(mxs_validos)) + " ficheiros (self-heal)")

    with GLOBAL["aracloud_lock"]:
        servidores = dict(GLOBAL.get("servidores_info", {}))
    if not servidores:
        marcar_fase("FASE6_VALIDACAO", False, "0 servidores")
        return

    # [A5] warmup paralelo: 5 conexoes DISTINTAS por IP
    ip_creds = []
    for nome_serv, info in servidores.items():
        pem = info.get("pem", "")
        usuario = info.get("usuario", "ubuntu")
        for ip_info in info.get("ips_smtp_ok", []):
            ip = ip_info["ip"] if isinstance(ip_info, dict) else ip_info
            ip_creds.append((ip, pem, usuario, nome_serv))

    dizer("  A criar pool SSH: " + str(len(ip_creds)) + " IPs x " +
          str(WORKERS_POR_IP) + " conexoes = " + str(len(ip_creds) * WORKERS_POR_IP))
    slots_por_ip = {}
    lock_slots = threading.Lock()

    def warm(ip, pem, usr):
        clients = SSH_POOL.garantir_slots(ip, pem, usr, WORKERS_POR_IP)
        with lock_slots:
            slots_por_ip[ip] = clients

    with concurrent.futures.ThreadPoolExecutor(max_workers=min(50, len(ip_creds) or 1)) as ex:
        list(ex.map(lambda a: warm(a[0], a[1], a[2]), ip_creds))

    workers_config = []
    wid_counter = 1
    for ip, pem, usuario, nome_serv in ip_creds:
        clients = slots_por_ip.get(ip, [])
        for k in range(WORKERS_POR_IP):
            if k >= len(clients):
                break
            workers_config.append({
                "worker_id": "W" + str(wid_counter).zfill(3),
                "ip": ip,
                "ssh_client": clients[k],
                "servidor": nome_serv,
                "idx": wid_counter - 1,
            })
            wid_counter += 1

    if not workers_config:
        marcar_fase("FASE6_VALIDACAO", False, "0 workers")
        return

    num_ips_unicos = len(set(w["ip"] for w in workers_config))
    esperado = len(ip_creds) * WORKERS_POR_IP
    dizer("  Workers: " + str(len(workers_config)) + " (" + str(num_ips_unicos) +
          " IPs x " + str(WORKERS_POR_IP) + " workers/IP) | esperado: " + str(esperado))
    if len(workers_config) < esperado:
        dizer("  AVISO: pool SSH incompleto (" + str(len(workers_config)) + "/" +
              str(esperado) + ") - ver relatorio de contas")
    GLOBAL["prov_total_validacao"] = len(mxs_validos)
    GLOBAL["workers"] = workers_config
    with GLOBAL["workers_lock"]:
        GLOBAL["workers_ativos"] = len(workers_config)

    threads = []
    for wc in workers_config:
        t = threading.Thread(target=worker_loop_validacao,
                             args=(wc, mxs_validos, senders),
                             daemon=True, name="val-" + wc.get("worker_id", "w"))
        threads.append(t)
        t.start()

    try:
        while any(t.is_alive() for t in threads) and not GLOBAL.get("emergency_stop"):
            time.sleep(5)
            if check_stop_file():
                break
    except Exception:
        pass

    salvar_checkpoint_smtp()
    CHECKPOINT.salvar_config(GLOBAL["exec_id"], GLOBAL.get("ip_colab"), status="RUNNING")
    if not GLOBAL.get("emergency_stop"):
        dizer("[STATUS] VALIDACAO CONCLUIDA.")
        GLOBAL["status"] = "COMPLETED"
        with GLOBAL["stats_lock"]:
            uk = GLOBAL["smtp_user_unknown"]
            val = GLOBAL["smtp_aceites"]
        CHECKPOINT.salvar_config(GLOBAL["exec_id"], GLOBAL.get("ip_colab"),
                                 status="COMPLETED")
        marcar_fase("FASE6_VALIDACAO", True,
                    str(val) + " validos / " + str(uk) + " unknowns")


# ============================================================
# FICHEIROS FINAIS
# ============================================================
def gerar_ficheiros_finais():
    definir_fase("FICHEIROS FINAIS")
    try:
        if os.path.exists(UNKNOWN_FILE_LOCAL):
            os.makedirs(os.path.dirname(SAIDA_UNKNOWN) or ".", exist_ok=True)
            shutil.copy(UNKNOWN_FILE_LOCAL, SAIDA_UNKNOWN)
    except Exception:
        pass
    upload_unknowns_hf()


def salvar_logs_hf():
    if GLOBAL.get("logs_uploaded"):
        return
    try:
        api = HfApi(token=HF_TOKEN)
        enviados = 0
        for fname, fpath in [("log", LOG_FILE), ("debug", DEBUG_LOG),
                             ("smtp_raw", SMTP_RAW_LOG)]:
            if fpath and os.path.exists(fpath):
                try:
                    api.upload_file(path_or_fileobj=fpath,
                                    path_in_repo="logs/validator_" + fname + "_" +
                                                 str(GLOBAL['exec_id']) + ".txt",
                                    repo_id=HF_LOGS_REPO, repo_type="dataset",
                                    token=HF_TOKEN)
                    enviados += 1
                except Exception:
                    pass
        dizer("  Logs enviados: " + str(enviados) + "/3")
        GLOBAL["logs_uploaded"] = True
    except Exception:
        pass


# ============================================================
# MAIN
# ============================================================
def main():
    global LOG_FILE, DEBUG_LOG, ARACLOUD_MGR_SINGLETON

    if not HF_TOKEN:
        print("[ERRO CRITICO] HF_TOKEN nao definido.", flush=True)
        sys.exit(1)

    diagnostico_ambiente_hf()
    execution_id = reset_global_state()
    download_all_checkpoints_from_hf()
    CHECKPOINT._carregar_tudo()
    config = CHECKPOINT.obter_config()
    if config.get("status") == "COMPLETED":
        print("[FIM] Validacao ja concluida. A sair.", flush=True)
        sys.exit(0)
    tem_checkpoint = CHECKPOINT.existe_checkpoint()
    if tem_checkpoint:
        print("[RECUPERACAO] Checkpoint detectado", flush=True)
        GLOBAL["modo_recuperacao"] = True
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
        for pn, pi in GLOBAL["por_provedor"].items():
            if isinstance(pi, dict) and pi.get("concluido", False):
                with GLOBAL["stats_lock"]:
                    GLOBAL["provedores_concluidos_set"].add(pn)
        with GLOBAL["stats_lock"]:
            GLOBAL["provs_concluidos"] = len(GLOBAL["provedores_concluidos_set"])
            for chave, info in CHECKPOINT.states["fases"].items():
                GLOBAL["fases"][chave] = info
        rate_limits_cp = CHECKPOINT.obter_rate_limits()
        if rate_limits_cp:
            with GLOBAL["rate_limits_lock"]:
                GLOBAL["rate_limits_aprendidos"].update(rate_limits_cp)
        if os.path.exists(UNKNOWN_FILE_LOCAL):
            try:
                with open(UNKNOWN_FILE_LOCAL, "r", encoding="utf-8", errors="ignore") as f:
                    for row in csv.DictReader(f):
                        if row and "email" in row and row["email"]:
                            with GLOBAL["user_unknowns_lock"]:
                                GLOBAL["user_unknowns"].add(row["email"].lower().strip())
            except Exception:
                pass
        limpar_logs_antigos(preservar_cp=True, preservar_saida=True)
    else:
        limpar_logs_antigos(preservar_cp=False, preservar_saida=False)

    LOG_FILE = os.path.join(LOG_DIR, "log_" + execution_id + ".txt")
    DEBUG_LOG = os.path.join(LOG_DIR, "debug_" + execution_id + ".txt")
    try:
        for fp in (LOG_FILE, DEBUG_LOG, SMTP_RAW_LOG):
            os.makedirs(os.path.dirname(fp) or ".", exist_ok=True)
            open(fp, "w", encoding="utf-8").close()
    except Exception:
        pass

    threading.Thread(target=monitor_live, daemon=True).start()
    threading.Thread(target=keep_alive_thread, daemon=True).start()
    threading.Thread(target=time_limit_watcher, daemon=True).start()
    threading.Thread(target=periodic_checkpoint_thread, daemon=True).start()
    threading.Thread(target=upload_smtp_raw_periodico, daemon=True).start()
    time.sleep(1)

    dizer("VERISCOPE VALIDATOR V5.2 RCPT-ONLY [" + execution_id + "]")
    dizer("100 IPs x 5 workers = 500 workers | SEM DATA/DNS/deSEC/DKIM")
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
        if GLOBAL.get("emergency_stop"):
            raise KeyboardInterrupt()

        baixar_unknowns_acumulado()
        if GLOBAL.get("emergency_stop"):
            raise KeyboardInterrupt()

        definir_fase("FASE 2.5 - Aracloud: SSH + Policy Routing + SMTP probe")
        aracloud_mgr = AracloudManager()
        ARACLOUD_MGR_SINGLETON = aracloud_mgr
        total_ips = aracloud_mgr.inicializar()
        if total_ips == 0:
            dizer("  AVISO: 0 IPs SMTP")
            marcar_fase("FASE25_ARACLOUD", False, "0 IPs")
        if GLOBAL.get("emergency_stop"):
            raise KeyboardInterrupt()

        fase_validacao_massiva(mxs, senders)

    except KeyboardInterrupt:
        GLOBAL["emergency_stop"] = True
        dizer("Interrompido")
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
            dizer("[SSH] Fechando conexoes...")
            SSH_POOL.close_all()
            with GLOBAL["aracloud_lock"]:
                servidores = GLOBAL.get("servidores_info", {})
                for nome, info in servidores.items():
                    ssh_client = info.get("ssh_client")
                    if ssh_client:
                        try:
                            ssh_client.close()
                        except Exception:
                            pass
        except Exception as e:
            dizer("ERRO ao fechar SSH: " + str(e))
        try:
            dizer("[CHECKPOINT] Salvamento final...")
            salvar_checkpoint_smtp()
            with GLOBAL["aracloud_lock"]:
                snap = {}
                for n, v in GLOBAL.get("servidores_info", {}).items():
                    snap[n] = {"pem": v.get("pem", ""), "primario": v.get("primario", ""),
                               "ips_smtp_ok": v.get("ips_smtp_ok", [])}
            with GLOBAL_IP_REG_LOCK:
                ips_h = list(GLOBAL.get("aracloud_ips_usados_hoje", set()))
            CHECKPOINT.salvar_aracloud(snap, ips_h, GLOBAL.get("aracloud_data_reset"))
            with GLOBAL["rate_limits_lock"]:
                rl = dict(GLOBAL.get("rate_limits_aprendidos", {}))
            CHECKPOINT.salvar_rate_limits(rl)
            fs = GLOBAL.get("status", "RUNNING")
            if fs not in ("COMPLETED", "TIME_LIMIT_SHUTDOWN"):
                fs = "RUNNING"
            CHECKPOINT.salvar_config(GLOBAL["exec_id"], GLOBAL.get("ip_colab"), status=fs)
            CHECKPOINT.salvar_tudo()
            upload_all_checkpoints_to_hf()
        except Exception as e:
            dizer("ERRO checkpoint: " + str(e))
        try:
            gerar_ficheiros_finais()
        except Exception:
            pass
        try:
            salvar_logs_hf()
        except Exception:
            pass

        with GLOBAL["por_provedor_lock"]:
            por_prov = dict(GLOBAL.get("por_provedor", {}))
        val_tot = tent_tot = uk_tot = 0
        for r in por_prov.values():
            val_tot += r.get("aceites", 0)
            tent_tot += r.get("tentados", 0)
            uk_tot += r.get("user_unknown", 0)
        with GLOBAL["user_unknowns_lock"]:
            uk_bl = len(GLOBAL["user_unknowns"])
        with GLOBAL_IP_REG_LOCK:
            ips_f = len(GLOBAL.get("aracloud_ips_ativos", []))
        with GLOBAL["vps_quarantine_lock"]:
            nq_f = len(GLOBAL.get("vps_quarantine", {}))
        with GLOBAL["stats_lock"]:
            s4 = GLOBAL.get("smtp_4xx", 0)
            s5 = GLOBAL.get("smtp_5xx", 0)
            ret = GLOBAL.get("smtp_retries", 0)
            ab = GLOBAL.get("smtp_abandonados", 0)
            con = GLOBAL.get("smtp_conexoes", 0)
            err = GLOBAL.get("smtp_erros", 0)

        print("\n" + "=" * 70, flush=True)
        print("VALIDACAO TERMINADA - " + str(GLOBAL.get('exec_id')), flush=True)
        print("  RCPT tentados    : " + "{:,}".format(tent_tot), flush=True)
        print("  Validos (250)    : " + "{:,}".format(val_tot), flush=True)
        print("  USER_UNKNOWN     : " + "{:,}".format(uk_tot) + " (novos)", flush=True)
        print("  Blacklist total  : " + "{:,}".format(uk_bl), flush=True)
        print("  Conexoes         : " + "{:,}".format(con), flush=True)
        print("  Erros            : " + "{:,}".format(err), flush=True)
        print("  4xx / 5xx        : " + "{:,}".format(s4) + " / " + "{:,}".format(s5), flush=True)
        print("  Retries / Aband. : " + "{:,}".format(ret) + " / " + "{:,}".format(ab), flush=True)
        print("  IPs Aracloud     : " + str(ips_f), flush=True)
        print("  VPS Quarentena   : " + str(nq_f), flush=True)
        print("  STATUS FINAL     : " + str(GLOBAL.get("status", "UNKNOWN")), flush=True)
        print("=" * 70, flush=True)
        with RELATORIO_LOCK:
            if RELATORIO_CONTAS:
                print("RELATORIO FINAL DE CONTAS:", flush=True)
                for nome in sorted(RELATORIO_CONTAS.keys()):
                    print("  - " + nome + ": " + RELATORIO_CONTAS[nome], flush=True)


if __name__ == "__main__":
    main()
