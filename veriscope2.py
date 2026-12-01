# -*- coding: utf-8 -*-
"""VERISCOPE V23.12 - ARQUITETURA HEADLESS (COLAB CLI + GITHUB ACTIONS)
PARALELISMO HIERÁRQUICO: Todos os IPs Aracloud ativos em simultâneo

CORREÇÕES CRÍTICAS V23.12 (aplicadas sobre V23.11):
[1] CORREÇÃO CRÍTICA vp2→vp3: Proxy reescrito com verificação de IP atribuído
    antes do bind. Aborta se IP não estiver na interface.
[2] CORREÇÃO CRÍTICA FALLBACK: direct-tcpip agora usa (src_ip, 0) como origem
    para forçar o IP correto no túnel SSH.
[3] CORREÇÃO CRÍTICA TLS: SSLChannelWrapper reescrito com ssl.MemoryBIO para
    handshake correto sobre canal Paramiko.
[4] CORREÇÃO CRÍTICA TIMEOUT: EHLO 15s, RCPT 20s, DATA 60s (antes 60/60/60).
[5] CORREÇÃO CRÍTICA CIRCUIT BREAKER: 3 falhas consecutivas no mesmo MX = skip
    por 5 minutos.
[6] CORREÇÃO CRÍTICA EGRESSO: Verificação real via ifconfig.me ANTES de registar
    IP secundário.
[7] CORREÇÃO CRÍTICA SMOKE: Se 0 IPs passam smoke, FASE 6 fica BLOQUEADA.
[8] CORREÇÃO DNS: Mantida string única (deSEC faz chunking automático).
[9] CORREÇÃO RECONEXÃO: SSH com retry 3x + backoff.
[10] CORREÇÃO MONITOR: Cooldown 120s entre rotações de IP.
"""

import os, sys, json, csv, time, socket, re, ssl, hashlib, random, threading, shutil, gc, traceback, subprocess, glob
from datetime import datetime, timezone
from collections import defaultdict, deque
from itertools import islice
from urllib.parse import urlparse, urlunparse
import concurrent.futures

# ============================================================================
# DEPENDÊNCIAS OPCIONAIS
# ============================================================================
try:
    import requests
    from requests.packages.urllib3.exceptions import InsecureRequestWarning
    requests.packages.urllib3.disable_warnings(InsecureRequestWarning)
except ImportError:
    subprocess.check_call([sys.executable, "-m", "pip", "install", "requests", "-q"])
    import requests

try:
    import paramiko
except ImportError:
    subprocess.check_call([sys.executable, "-m", "pip", "install", "paramiko", "-q"])
    import paramiko

try:
    import dns.resolver
except ImportError:
    subprocess.check_call([sys.executable, "-m", "pip", "install", "dnspython", "-q"])
    import dns.resolver

try:
    from huggingface_hub import HfApi, hf_hub_download, snapshot_download
except ImportError:
    subprocess.check_call([sys.executable, "-m", "pip", "install", "huggingface_hub", "-q"])
    from huggingface_hub import HfApi, hf_hub_download, snapshot_download

try:
    import pyarrow.parquet as pq
except ImportError:
    subprocess.check_call([sys.executable, "-m", "pip", "install", "pyarrow", "-q"])
    import pyarrow.parquet as pq

try:
    import resource
    threading.stack_size(256 * 1024)
    _soft, _hard = resource.getrlimit(resource.RLIMIT_NOFILE)
    resource.setrlimit(resource.RLIMIT_NOFILE, (min(65536, _hard), _hard))
except Exception:
    pass

# ============================================================================
# VARIÁVEIS DE AMBIENTE
# ============================================================================
os.environ["HF_HUB_DISABLE_PROGRESS_BARS"] = "1"
os.environ["TQDM_DISABLE"] = "1"
os.environ["HF_HUB_DISABLE_TELEMETRY"] = "1"
os.environ["HF_HUB_ETAG_TIMEOUT"] = "60"
os.environ["HF_HUB_DOWNLOAD_TIMEOUT"] = "120"

# ============================================================================
# CONFIGURAÇÃO GLOBAL
# ============================================================================
CAMPAIGN = {
    "template": "template_v1.html",
    "subject": "Important Market Update",
}

HF_TOKEN = os.environ.get("HF_TOKEN", "")
FINAL_DESTINATARIO = os.environ.get("FINAL_DESTINATARIO", "")

DESEC_TOKENS_ALL = [
    "csv3VnpfaRDUDZUSK432g4MkjEjp", "MnsqVcVq3m5eJvAjMVPXLx4AosXm",
    "DhmMCWEiByevLPC9YtH1LaxZYQMn", "PT188Wgpi1f2dJcRKJZK2b1Zuf55",
    "7vZNhsu9EJS6cHEGdon9pWRfGa3Z", "MnJLB8ruMsoFyu2p7RcSYRS3J2zn",
    "yCFWzyXMZAaP6vHc3umT5HpKvagg", "S1s8dgM4PUx2yxCLoKT3jAfBiGhL",
    "sjtyi2PgJEU3ivQeBYeM969WZJ2n", "PJNyPHreKtt6vJCQTnb7nDHFqsjr",
    "CWCuDYbmC39XUoxCYs8jvZk6YVFY", "5AQfA8btDtVHp6Dg3bT5iKjEgtqM",
    "y7oBETbXpYC7arWcXmhsKK8ZQmH6", "PnbiHeNa8jrQagHvih1yJfBcVCUr",
    "oMKThgLxaoSRF8nGS6iCi1vN9yqo", "4Yamfr48koi4RbzTEJjMLKhqWopG",
]

BASE_LOCAL = "/content/campaign_v23_12"
DIR_EMAILS = "/content/emails_db"
DIR_AUDIT = os.path.join(BASE_LOCAL, "audit")
DIR_PROXIES = "/content/proxies"
DIR_ARACLOUD = "/content/aracloud"
LOG_DIR = os.path.join(BASE_LOCAL, "logs")
DIR_REPO = "/content/trader_repo"
PROXY_STATE_FILE = os.path.join(BASE_LOCAL, "proxy_state.json")
UNKNOWN_FILE_LOCAL = os.path.join(BASE_LOCAL, "user_unknowns_acumulado.csv")
MAIL_FROM_FILE_LOCAL = "mail_from_variations.txt"
SAIDA_ACEITES = "/content/aceitos_finais.csv"
SAIDA_UNKNOWN = "/content/user_unknowns_final.csv"
SAIDA_REJEICOES = "/content/rejeicoes_finais.csv"
DESEC_LOG = os.path.join(BASE_LOCAL, "desec_requests.log")
SMTP_RAW_LOG = os.path.join(LOG_DIR, "smtp_raw.txt")
LOG_FILE = os.path.join(LOG_DIR, "log.txt")
SMTP_LOG = os.path.join(LOG_DIR, "smtp.txt")
DEBUG_LOG = os.path.join(LOG_DIR, "debug.txt")

CP_FASES = os.path.join(BASE_LOCAL, "cp_fases.json")
CP_PROVEDORES = os.path.join(BASE_LOCAL, "cp_provedores.json")
CP_POOL = os.path.join(BASE_LOCAL, "cp_pool.json")
CP_SMTP = os.path.join(BASE_LOCAL, "cp_smtp.json")
CP_CONTAS = os.path.join(BASE_LOCAL, "cp_contas.json")
CP_CONFIG = os.path.join(BASE_LOCAL, "cp_config.json")
CP_ARACLOUD = os.path.join(BASE_LOCAL, "cp_aracloud.json")
CP_DESEC = os.path.join(BASE_LOCAL, "cp_desec.json")
CP_OFFSETS = os.path.join(BASE_LOCAL, "cp_offsets.json")
CP_RATE_LIMITS = os.path.join(BASE_LOCAL, "cp_rate_limits.json")

HF_LOGS_REPO = "Valter3B/Campaign_Logs"
HF_TRADER_REPO = "Valter3B/Trader_Emails"
HF_ARACLOUD_REPO = "Valter3B/aracloud-servers"

# ============================================================================
# PARÂMETROS DE EXECUÇÃO
# ============================================================================
MAX_EXECUTION_SECONDS = 5 * 3600 + 40 * 60
GLOBAL_CONNECTION_SEMAPHORE = threading.Semaphore(300)
GLOBAL_HF_SEMAPHORE = threading.Semaphore(16)
GLOBAL_DESEC_SEMAPHORE = threading.Semaphore(4)
GLOBAL_FILEWRITE_SEMAPHORE = threading.Semaphore(32)
UNKNOWN_FILE_LOCK = threading.Lock()
ACEITES_FILE_LOCK = threading.Lock()
REJEICOES_FILE_LOCK = threading.Lock()
GLOBAL_IP_REG_LOCK = threading.Lock()

WORKERS_DOWNLOAD = 32
WORKERS_PROXY_PIPELINE = 200
JANELA_VALIDACAO_MAX = 250
TARGET_VALID_PROXIES = 100
MIN_PROXIES_REFILL = 10
PROXY_COOLDOWN_SEGUNDOS = 120
RESCRAPE_INTERVALO_MINIMO = 1800
MAX_EMAILS_POR_PROVEDOR_DOWNLOAD = 500000
APAGAR_PARQUETS_APOS_USO = True
DESEC_TTL = 300
DESEC_CHUNK = 50
MAX_SPF_IPS = 250
META_ACEITES_POR_PROVEDOR = 5000
ESPERA_POOL_ANTES_ENVIO = 300
MAX_RETRY_ATTEMPTS = 4
RETRY_BACKOFF_BASE = 30
RETRY_BACKOFF_MULTIPLIER = 2.0
RATE_BASELINE_EMAILS_MIN = 60
RATE_REDUCAO_POR_ERRO = 0.15
RATE_RECUPERACAO_POR_SUCESSO = 0.05
RATE_MINIMO = 5
CHECKPOINT_SAVE_INTERVAL = 1000
CHECKPOINT_TIME_INTERVAL = 3600
DESEC_MIN_DELAY = 5.0
DESEC_BACKOFF_BASE = 30
DESEC_BACKOFF_MULTIPLIER = 2.0
ARACLOUD_AUTH_URL = "https://vhi.servermania.com:5000/v3"
MAX_IPS_POR_CONTA = 21
MAX_IPS_UNICOS_POR_DIA = 250
IP_BUDGET_POR_PROVEDOR = 1000
SSH_CONNECT_TIMEOUT = 15
SSH_TUNNEL_TIMEOUT = 15

# CORREÇÃO V23.12: Timeouts reduzidos
SMTP_EHLO_TIMEOUT = 15
SMTP_RCPT_TIMEOUT = 20
SMTP_DATA_TIMEOUT = 60
SMTP_BANNER_TIMEOUT = 15
SMTP_RECV_TIMEOUT = 20

# CORREÇÃO V23.12: Circuit breaker por MX
MX_CIRCUIT_BREAKER_MAX = 3
MX_CIRCUIT_BREAKER_COOLDOWN = 300

GREYLIST_DELAY_1 = 120
GREYLIST_DELAY_2 = 240
GREYLIST_MAX_TENTATIVAS = 3
RATE_REDUCAO_452 = 0.75
RATE_INCREM_SUCESSO = 5
TAXA_SUCESSO_AUMENTAR = 0.90
MAX_FALHAS_SEGUIDAS_CONTA = 5
ARACLOUD_MGR_SINGLETON = None

# CORREÇÃO V23.12: Versão do proxy
VP_VERSION = "vp3-bindroute-20261202"
MONITOR_ROTATION_COOLDOWN = 120
EMAILS_JANELA_ENVIO = 200

PROVEDORES_66_TESTADOS = {
    "gmail.com", "yahoo.com", "hotmail.com", "outlook.com", "aol.com",
    "icloud.com", "mail.com", "zoho.com", "yandex.com", "qq.com",
    "rambler.ru", "list.ru", "mail.ru", "bk.ru", "inbox.ru",
    "dreamwiz.com", "hanmail.net", "naver.com", "daum.net",
}

PROVEDORES_USAVEIS = list(PROVEDORES_66_TESTADOS)
RCPT_LIMITS = {
    "gmail.com": 20, "yahoo.com": 15, "hotmail.com": 15, "outlook.com": 15,
    "qq.com": 10, "mail.ru": 10, "rambler.ru": 10,
}
RCPT_DEFAULT = 10
DELAY_ENTRE_RCPT = 0.3

FASES_OBRIGATORIAS_ANTES_ENVIO = [
    "FASE1_TOKENS", "FASE2A_CONTAS", "FASE25_ARACLOUD",
    "FASE3_DNS", "FASE4_PROPAGACAO",
]

# ============================================================================
# ESTADO GLOBAL
# ============================================================================
GLOBAL = {}

def reset_global_state():
    global DESEC_TOKENS_VALIDOS, LOG_FILE, SMTP_LOG, DEBUG_LOG
    execution_id = "exec_" + str(int(time.time())) + "_" + str(random.randint(1000, 9999))
    GLOBAL.clear()
    GLOBAL.update({
        "exec_id": execution_id,
        "monitor_running": True,
        "start_time": time.time(),
        "log_buffer": deque(maxlen=12),
        "stats_lock": threading.Lock(),
        "emergency_stop": False,
        "ip_colab": None,
        "fase_atual": "INICIO",
        "fase_inicio": time.time(),
        "fases": {},
        "pq_total": 0, "pq_downloaded": 0, "pq_falhados": 0,
        "prov_total": 0, "prov_processed": 0, "emails_read": 0, "mx_found": 0,
        "snapshot_ok": False,
        "repo_files_cache": None,
        "dns_total": 0, "dns_updated": 0,
        "smtp_tentativas": 0, "smtp_aceites": 0, "smtp_rejeitados": 0,
        "smtp_user_unknown": 0, "smtp_erros": 0, "smtp_conexoes": 0,
        "smtp_via_proxy": 0, "smtp_via_colab": 0,
        "smtp_4xx": 0, "smtp_5xx": 0, "smtp_retries": 0, "smtp_abandonados": 0,
        "hs_ok": 0, "hs_fail_timeout": 0, "hs_fail_reject": 0, "hs_fail_conn": 0,
        "hs_fail_tls_required": 0, "hs_fail_channel": 0, "hs_fallback_direct": 0,
        "smtp_tail": deque(maxlen=8),
        "smtp_respostas_provedores": deque(maxlen=15),
        "smtp_aceites_ultima_checkpoint": 0,
        "provs_concluidos": 0, "prov_total_envio": 0,
        "rcpt_aprendido": {}, "rcpt_lock": threading.Lock(),
        "por_provedor": {},
        "por_provedor_lock": threading.Lock(),
        "provedores_concluidos_set": set(),
        "contas": [],
        "mail_from_variations": [],
        "logs_uploaded": False,
        "pool": [],
        "pool_lock": threading.Lock(),
        "scraping_checkpoint": 0,
        "raw_proxies": [],
        "raw_lock": threading.Lock(),
        "ips_vistos": set(),
        "proxy_state": {},
        "proxy_state_lock": threading.Lock(),
        "proxies_mortos_count": 0,
        "proxies_banidos": 0,
        "scraping_inicial_feito": False,
        "ultimo_rescrape": 0,
        "scrape_lock": threading.Lock(),
        "urls_total": 0, "urls_scraped": 0, "urls_failed": 0,
        "proxies_extracted": 0, "ficheiros_proxy": 0,
        "user_unknowns": set(),
        "user_unknowns_lock": threading.Lock(),
        "user_unknowns_file": None,
        "aceites_emails": set(),
        "aceites_lock": threading.Lock(),
        "active_ips": [],
        "ips_lock": threading.Lock(),
        "ultimo_refresh_spf": 0,
        "spf_sujo": True,
        "rate_controller": {},
        "rate_lock": threading.Lock(),
        "modo_recuperacao": False,
        "desec_requests": 0, "desec_success": 0, "desec_failures": 0,
        "desec_last_request": 0, "desec_dominios": set(),
        "status": "NEW",
        "ultimo_checkpoint_tempo": time.time(),
        "aracloud_contas": {},
        "aracloud_lock": threading.Lock(),
        "aracloud_ips_ativos": [],
        "aracloud_ips_usados_hoje": set(),
        "aracloud_data_reset": None,
        "aracloud_clients_ssh": {},
        "smtp_via_aracloud": 0,
        "workers": [],
        "workers_lock": threading.Lock(),
        "workers_ativos": 0,
        "greylist_queue": {},
        "greylist_lock": threading.Lock(),
        "rate_limits_aprendidos": dict(RCPT_LIMITS),
        "rate_limits_lock": threading.Lock(),
        "orcamento_por_ip": {},
        "orcamento_lock": threading.Lock(),
        "offsets_por_provedor": {},
        "offsets_lock": threading.Lock(),
        "smoke_results": [],
        "smtp_raw_uploads": 0,
        # CORREÇÃO V23.12: Circuit breaker por MX
        "mx_circuit": {},
        "mx_circuit_lock": threading.Lock(),
        # CORREÇÃO V23.12: Contador de rotação do monitor
        "monitor_ultima_rotacao": 0,
    })
    return execution_id

# ============================================================================
# CHECKPOINT MANAGER
# ============================================================================
class CheckpointManager:
    def __init__(self):
        self.locks = {
            "fases": threading.Lock(), "provedores": threading.Lock(),
            "pool": threading.Lock(), "smtp": threading.Lock(),
            "contas": threading.Lock(), "config": threading.Lock(),
            "aracloud": threading.Lock(), "desec": threading.Lock(),
            "offsets": threading.Lock(), "rate_limits": threading.Lock(),
        }
        self.states = {
            "fases": {},
            "provedores": {},
            "pool": {"pool": [], "scraping_checkpoint": 0, "raw_count": 0},
            "smtp": {
                "smtp_tentativas": 0, "smtp_aceites": 0, "smtp_rejeitados": 0,
                "smtp_user_unknown": 0, "smtp_erros": 0, "smtp_conexoes": 0,
                "smtp_via_proxy": 0, "smtp_via_colab": 0,
                "smtp_4xx": 0, "smtp_5xx": 0, "smtp_retries": 0, "smtp_abandonados": 0,
                "provedor_index": {}, "por_provedor": {}, "por_ip": {},
            },
            "contas": {"contas_carregadas": 0, "contas_idx": 0},
            "config": {"exec_id": None, "ip_colab": None, "start_time": None, "last_save": None, "status": "NEW"},
            "aracloud": {"contas": {}, "ips_usados_hoje": [], "data_ultimo_reset": None},
            "desec": {"dominios_ativos": [], "baseline_hash": "", "ultima_atualizacao": None},
            "offsets": {"global_por_provedor": {}},
            "rate_limits": {"aprendidos": {}},
        }
        self.paths = {
            "fases": CP_FASES, "provedores": CP_PROVEDORES, "pool": CP_POOL,
            "smtp": CP_SMTP, "contas": CP_CONTAS, "config": CP_CONFIG,
            "aracloud": CP_ARACLOUD, "desec": CP_DESEC,
            "offsets": CP_OFFSETS, "rate_limits": CP_RATE_LIMITS,
        }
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
                        if nome in ("smtp", "aracloud", "desec", "offsets", "rate_limits"):
                            base = self.states[nome]
                            for k, v in dados.items():
                                base[k] = v
                        else:
                            self.states[nome] = dados
                    print("[CHECKPOINT] Carregado local: " + nome, flush=True)
                except Exception as e:
                    print("[CHECKPOINT] AVISO ao carregar " + nome + ": " + str(e)[:100], flush=True)

    def _salvar_um(self, nome):
        try:
            path = self.paths[nome]
            tmp = path + ".tmp"
            os.makedirs(os.path.dirname(path), exist_ok=True)
            with self.locks[nome]:
                with open(tmp, "w", encoding="utf-8") as f:
                    json.dump(self.states[nome], f, ensure_ascii=False, default=str)
            os.replace(tmp, path)
        except Exception as e:
            print("[CHECKPOINT] ERRO salvar " + nome + ": " + str(e)[:100], flush=True)

    def existe_checkpoint(self):
        return os.path.exists(CP_CONFIG)

    def atualizar_fase(self, chave, ok, detalhe=""):
        with self.locks["fases"]:
            self.states["fases"][chave] = {
                "ok": bool(ok),
                "detalhe": str(detalhe)[:200],
                "ts": datetime.now().isoformat(),
            }
        self._salvar_um("fases")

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
            self.states["provedores"][provedor] = {
                "emails": total_emails, "parquets": total_parquets,
                "ts": datetime.now().isoformat(),
            }
        self._salvar_um("provedores")

    def provedor_ja_baixado(self, provedor):
        with self.locks["provedores"]:
            return provedor in self.states["provedores"]

    def obter_provedores_baixados(self):
        with self.locks["provedores"]:
            return list(self.states["provedores"].keys())

    def salvar_pool(self, pool, scraping_checkpoint, raw_count):
        with self.locks["pool"]:
            self.states["pool"]["pool"] = pool
            self.states["pool"]["scraping_checkpoint"] = scraping_checkpoint
            self.states["pool"]["raw_count"] = raw_count
        self._salvar_um("pool")

    def obter_pool(self):
        with self.locks["pool"]:
            return dict(self.states["pool"])

    def salvar_smtp(self, stats):
        with self.locks["smtp"]:
            for k, v in stats.items():
                if k in self.states["smtp"]:
                    self.states["smtp"][k] = v
        self._salvar_um("smtp")

    def obter_smtp(self):
        with self.locks["smtp"]:
            return dict(self.states["smtp"])

    def atualizar_provedor_index(self, prov, offset, aceites, concluido=False, total_linhas=0):
        with self.locks["smtp"]:
            self.states["smtp"]["provedor_index"][prov] = {
                "offset": offset, "aceites": aceites, "concluido": concluido,
                "total_linhas": total_linhas, "ts": datetime.now().isoformat(),
            }
        self._salvar_um("smtp")

    def obter_provedor_index(self, prov):
        with self.locks["smtp"]:
            return self.states["smtp"]["provedor_index"].get(prov)

    def salvar_por_provedor(self, por_provedor):
        with self.locks["smtp"]:
            self.states["smtp"]["por_provedor"] = por_provedor
        self._salvar_um("smtp")

    def salvar_config(self, exec_id, ip_colab, status=None):
        with self.locks["config"]:
            self.states["config"]["exec_id"] = exec_id
            self.states["config"]["ip_colab"] = ip_colab
            self.states["config"]["start_time"] = self.states["config"].get("start_time") or datetime.now().isoformat()
            self.states["config"]["last_save"] = datetime.now().isoformat()
            if status:
                self.states["config"]["status"] = status
        self._salvar_um("config")

    def obter_config(self):
        with self.locks["config"]:
            return dict(self.states["config"])

    def salvar_contas(self, n_carregadas):
        with self.locks["contas"]:
            self.states["contas"]["contas_carregadas"] = n_carregadas
        self._salvar_um("contas")

    def salvar_aracloud(self, contas, ips_usados_hoje, data_reset):
        with self.locks["aracloud"]:
            self.states["aracloud"]["contas"] = contas
            self.states["aracloud"]["ips_usados_hoje"] = ips_usados_hoje
            self.states["aracloud"]["data_ultimo_reset"] = data_reset
        self._salvar_um("aracloud")

    def obter_aracloud(self):
        with self.locks["aracloud"]:
            return dict(self.states["aracloud"])

    def salvar_desec(self, dominios, hash_val):
        with self.locks["desec"]:
            self.states["desec"]["dominios_ativos"] = dominios
            self.states["desec"]["baseline_hash"] = hash_val
            self.states["desec"]["ultima_atualizacao"] = datetime.now().isoformat()
        self._salvar_um("desec")

    def salvar_offset(self, prov, offset):
        with self.locks["offsets"]:
            self.states["offsets"]["global_por_provedor"][prov] = offset
        self._salvar_um("offsets")

    def salvar_rate_limits(self, limits):
        with self.locks["rate_limits"]:
            self.states["rate_limits"]["aprendidos"] = limits
        self._salvar_um("rate_limits")

    def obter_rate_limits(self):
        with self.locks["rate_limits"]:
            return dict(self.states["rate_limits"].get("aprendidos", {}))

    def salvar_tudo(self):
        for nome in self.paths.keys():
            self._salvar_um(nome)

    def limpar_tudo(self):
        for path in self.paths.values():
            try:
                if os.path.exists(path):
                    os.remove(path)
            except Exception:
                pass

CHECKPOINT = CheckpointManager()

# ============================================================================
# LOGGING
# ============================================================================
def dizer(msg):
    ts = datetime.now().strftime("%H:%M:%S")
    line = "[" + ts + "] " + str(msg)
    print(line, flush=True)
    try:
        GLOBAL["log_buffer"].append(line)
    except Exception:
        pass

def debug_log(msg):
    try:
        os.makedirs(LOG_DIR, exist_ok=True)
        with open(DEBUG_LOG, "a", encoding="utf-8") as f:
            f.write("[" + datetime.now().isoformat() + "] " + str(msg) + "\n")
    except Exception:
        pass

def smtp_log(msg):
    dizer("[SMTP] " + msg)

def smtp_log_raw(worker_id, worker_ip, provedor, msg):
    try:
        os.makedirs(LOG_DIR, exist_ok=True)
        ts = datetime.now().strftime("%Y-%m-%d %H:%M:%S.%f")[:-3]
        line = "[" + ts + "] [W" + str(worker_id).replace("W", "").zfill(2) + "] [" + str(worker_ip) + "] [" + str(provedor) + "] " + str(msg)
        with open(SMTP_RAW_LOG, "a", encoding="utf-8") as f:
            f.write(line + "\n")
    except Exception:
        pass

def log_desec_request(domain, url, method, status_code, response_body, headers, duration_ms, attempt, payload_preview=None):
    try:
        os.makedirs(os.path.dirname(DESEC_LOG), exist_ok=True)
        with open(DESEC_LOG, "a", encoding="utf-8") as f:
            f.write(json.dumps({
                "ts": datetime.now().isoformat(),
                "domain": domain, "url": url, "method": method,
                "status_code": status_code, "duration_ms": int(duration_ms),
                "attempt": attempt, "payload_preview": (payload_preview or "")[:300],
                "response": (response_body or "")[:300],
            }) + "\n")
        GLOBAL["desec_requests"] = GLOBAL.get("desec_requests", 0) + 1
        if 200 <= status_code < 300:
            GLOBAL["desec_success"] = GLOBAL.get("desec_success", 0) + 1
        else:
            GLOBAL["desec_failures"] = GLOBAL.get("desec_failures", 0) + 1
    except Exception as e:
        debug_log("log_desec_request: " + str(e))

# ============================================================================
# CONTROLO DE FASES
# ============================================================================
def definir_fase(nome):
    GLOBAL["fase_atual"] = nome
    GLOBAL["fase_inicio"] = time.time()
    dizer("=" * 68)
    dizer(">>> " + nome)
    dizer("=" * 68)

def marcar_fase(chave, ok, detalhe=""):
    CHECKPOINT.atualizar_fase(chave, ok, detalhe)
    dizer(("[OK] " if ok else "[FALHOU] ") + chave + " -> " + str(detalhe)[:150])

def fases_faltantes_para_envio():
    return CHECKPOINT.fases_faltantes(FASES_OBRIGATORIAS_ANTES_ENVIO)

def fase_ja_completa(chave):
    return CHECKPOINT.fase_completa(chave)

def espaco_disco_livre_gb(path="/content"):
    try:
        st = os.statvfs(path)
        return (st.f_bavail * st.f_frsize) / float(1024 ** 3)
    except Exception:
        return -1.0

# ============================================================================
# VALIDAÇÃO DE IP
# ============================================================================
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
    return True

# ============================================================================
# FASE 0: IP DO COLAB
# ============================================================================
def obter_ip_colab():
    definir_fase("FASE 0 - IP do Colab + verificacao de blacklists")
    config = CHECKPOINT.obter_config()
    if config.get("ip_colab"):
        ip = config["ip_colab"]
        try:
            socket.inet_aton(ip)
            GLOBAL["ip_colab"] = ip
            dizer(" IP recuperado do checkpoint: " + ip)
            marcar_fase("FASE0_IP", True, "IP recuperado " + ip)
            return ip
        except Exception:
            pass
    servicos = [
        "https://api.ipify.org",
        "https://ifconfig.me/ip",
        "https://icanhazip.com",
        "https://ipinfo.io/ip",
        "https://checkip.amazonaws.com",
    ]
    ips = []
    for url in servicos:
        try:
            r = requests.get(url, timeout=10, headers={"User-Agent": "Mozilla/5.0"})
            ip = r.text.strip()
            socket.inet_aton(ip)
            ips.append(ip)
        except Exception:
            pass
    if not ips:
        marcar_fase("FASE0_IP", False, "nenhum servico respondeu")
        raise RuntimeError("Nao foi possivel obter IP do Colab")
    ip = max(set(ips), key=ips.count)
    GLOBAL["ip_colab"] = ip
    CHECKPOINT.salvar_config(GLOBAL["exec_id"], ip)
    marcar_fase("FASE0_IP", True, "IP " + ip)
    return ip

def verificar_blacklists(ip):
    dizer("A verificar blacklists do IP " + str(ip))
    reversed_ip = ".".join(ip.split(".")[::-1])
    listas = {
        "Spamhaus ZEN": "zen.spamhaus.org",
        "Spamhaus PBL": "pbl.spamhaus.org",
        "Barracuda": "b.barracudacentral.org",
        "SpamCop": "bl.spamcop.net",
    }
    listado = []
    limpo = []
    for nome, zona in listas.items():
        try:
            dns.resolver.resolve(reversed_ip + "." + zona, "A")
            listado.append(nome)
        except (dns.resolver.NXDOMAIN, dns.resolver.NoAnswer, dns.resolver.NoNameservers):
            limpo.append(nome)
        except Exception:
            pass
    if listado:
        dizer("AVISO: IP Colab listado em: " + ", ".join(listado))
    else:
        dizer("IP Colab limpo em " + str(len(limpo)) + " listas")
    return listado

# ============================================================================
# FASE 1: TOKENS DESEC
# ============================================================================
DESEC_TOKENS_VALIDOS = []
DOM_TOKEN = {}
DOM_TOKEN_LOCK = threading.Lock()

def testar_tokens_desec():
    definir_fase("FASE 1 - Validacao dos tokens deSEC")
    if fase_ja_completa("FASE1_TOKENS"):
        dizer(" Fase 1 ja concluida no checkpoint - a recarregar tokens")
        DESEC_TOKENS_VALIDOS_LOCAL = list(DESEC_TOKENS_ALL)
        dizer(" " + str(len(DESEC_TOKENS_VALIDOS_LOCAL)) + " tokens disponiveis (assumidos validos)")
        return DESEC_TOKENS_VALIDOS_LOCAL

    def _testar_um(tok):
        if GLOBAL.get("emergency_stop"):
            return None
        try:
            r = requests.get(
                "https://desec.io/api/v1/domains/",
                headers={"Authorization": "Token " + tok},
                timeout=15,
            )
            if r.status_code == 200:
                return tok
        except Exception:
            pass
        return None

    validos = []
    try:
        with concurrent.futures.ThreadPoolExecutor(max_workers=min(16, len(DESEC_TOKENS_ALL) or 1)) as ex:
            for res in ex.map(_testar_um, DESEC_TOKENS_ALL):
                if res:
                    validos.append(res)
    except Exception as e:
        debug_log("testar_tokens_desec: " + str(e))
    dizer("Tokens validos: " + str(len(validos)) + "/" + str(len(DESEC_TOKENS_ALL)))
    if not validos:
        marcar_fase("FASE1_TOKENS", False, "nenhum token valido")
        raise RuntimeError("Nenhum token deSEC valido")
    marcar_fase("FASE1_TOKENS", True, str(len(validos)) + " tokens")
    return validos

def descobrir_dominios_desec():
    definir_fase("FASE 1B - Descoberta de dominios deSEC")
    global DESEC_TOKENS_VALIDOS
    DESEC_TOKENS_VALIDOS = testar_tokens_desec()
    dominios = set()
    for tok in DESEC_TOKENS_VALIDOS:
        try:
            r = requests.get(
                "https://desec.io/api/v1/domains/",
                headers={"Authorization": "Token " + tok},
                timeout=15,
            )
            if r.status_code == 200:
                for d in r.json():
                    if isinstance(d, dict) and d.get("name"):
                        dominios.add(d["name"])
                        with DOM_TOKEN_LOCK:
                            DOM_TOKEN[d["name"]] = tok
        except Exception:
            pass
    dizer("Dominios deSEC: " + str(len(dominios)))
    return list(dominios)

def token_para_dominio(domain):
    with DOM_TOKEN_LOCK:
        if domain in DOM_TOKEN:
            return DOM_TOKEN[domain]
    for tok in DESEC_TOKENS_VALIDOS:
        try:
            r = requests.get(
                "https://desec.io/api/v1/domains/" + domain + "/",
                headers={"Authorization": "Token " + tok},
                timeout=15,
            )
            if r.status_code == 200:
                with DOM_TOKEN_LOCK:
                    DOM_TOKEN[domain] = tok
                return tok
        except Exception:
            continue
    return None

def desec_put_com_retry(url, headers, payload, domain, max_retries=5):
    payload_preview = None
    try:
        if isinstance(payload, list) and len(payload) > 0:
            for rrset in payload:
                if rrset.get("type") == "TXT":
                    payload_preview = json.dumps(rrset, indent=2)
                    break
    except Exception:
        pass
    inicio_req = time.time()
    tempo_desde_ultima = time.time() - GLOBAL.get("desec_last_request", 0)
    if tempo_desde_ultima < DESEC_MIN_DELAY:
        time.sleep(DESEC_MIN_DELAY - tempo_desde_ultima)
    for tentativa in range(max_retries):
        try:
            with GLOBAL_DESEC_SEMAPHORE:
                r = requests.put(url, headers=headers, json=payload, timeout=180)
            duracao_ms = (time.time() - inicio_req) * 1000
            log_desec_request(
                domain=domain, url=url, method="PUT",
                status_code=r.status_code, response_body=r.text,
                headers=dict(r.headers), duration_ms=duracao_ms,
                attempt=tentativa + 1, payload_preview=payload_preview,
            )
            if r.status_code in (200, 201, 204):
                return True, r.status_code
            if r.status_code == 429:
                try:
                    wait = int(r.headers.get("Retry-After", DESEC_BACKOFF_BASE))
                except Exception:
                    wait = DESEC_BACKOFF_BASE
                wait = int(DESEC_BACKOFF_BASE * (DESEC_BACKOFF_MULTIPLIER ** tentativa))
                # CORREÇÃO V23.12: jitter
                wait += random.uniform(0, 5)
                dizer(" Rate limit deSEC (tentativa " + str(tentativa + 1) + "/" + str(max_retries) + "). A esperar " + str(int(wait)) + "s...")
                time.sleep(wait + 1)
                continue
            if r.status_code in (500, 502, 503, 504):
                wait = 5 * (tentativa + 1)
                dizer(" Erro de servidor deSEC (" + str(r.status_code) + "). A esperar " + str(wait) + "s...")
                time.sleep(wait)
                continue
            if r.status_code == 400:
                dizer(" Erro 400 deSEC (formato invalido): " + r.text[:200])
                return False, str(r.status_code) + ": " + r.text[:200]
            dizer(" Erro deSEC: " + str(r.status_code) + " - " + r.text[:150])
            return False, str(r.status_code) + ": " + r.text[:150]
        except Exception as e:
            duracao_ms = (time.time() - inicio_req) * 1000
            log_desec_request(
                domain=domain, url=url, method="PUT", status_code=-1,
                response_body=str(e), headers={}, duration_ms=duracao_ms,
                attempt=tentativa + 1, payload_preview=payload_preview,
            )
            if tentativa < max_retries - 1:
                time.sleep(3 * (tentativa + 1))
                continue
            return False, "MAX_RETRIES"
    return False, "MAX_RETRIES"

# ============================================================================
# FASE 2A: CONTAS + TEMPLATE
# ============================================================================
def download_hf_com_retry(repo_id, filename, repo_type, max_retries=4):
    ultima = None
    for tentativa in range(max_retries):
        try:
            with GLOBAL_HF_SEMAPHORE:
                local = hf_hub_download(
                    repo_id=repo_id, filename=filename,
                    repo_type=repo_type, token=HF_TOKEN, force_download=True,
                )
            return local
        except Exception as e:
            ultima = e
            debug_log("download_hf " + filename + " tentativa " + str(tentativa + 1) + ": " + str(e)[:200])
            time.sleep(10 * (tentativa + 1))
    raise ultima if ultima else RuntimeError("download falhou: " + filename)

def carregar_contas():
    definir_fase("FASE 2A - Contas DKIM + template da campanha")
    if fase_ja_completa("FASE2A_CONTAS"):
        dizer(" Fase 2A ja concluida no checkpoint - a recarregar contas")
        p = download_hf_com_retry(HF_LOGS_REPO, "campaign_data/phase1_accounts_keys.csv", "dataset")
        with open(p, "r", encoding="utf-8") as f:
            rows = list(csv.DictReader(f))
        contas = []
        for r in rows:
            priv = (r.get("dkim_private_key_pem") or "").strip().replace("\\n", "\n")
            if not priv.startswith("-BEGIN"):
                continue
            contas.append({
                "identity_id": (r.get("identity_id") or "").strip(),
                "sender_email": (r.get("sender_email") or "").strip(),
                "domain": (r.get("domain") or "").strip(),
                "base": (r.get("base") or "").strip(),
                "selector": (r.get("dkim_selector") or "default").strip(),
                "private_key_pem": priv,
                "public_key_txt": (r.get("dkim_public_txt") or "").strip(),
            })
        GLOBAL["contas"] = contas
        CHECKPOINT.salvar_contas(len(contas))
        return contas

    p = download_hf_com_retry(HF_LOGS_REPO, "campaign_data/phase1_accounts_keys.csv", "dataset")
    with open(p, "r", encoding="utf-8") as f:
        rows = list(csv.DictReader(f))
    contas_all = []
    for r in rows:
        priv = (r.get("dkim_private_key_pem") or "").strip()
        if not priv.startswith("-BEGIN"):
            continue
        contas_all.append({
            "identity_id": (r.get("identity_id") or "").strip(),
            "sender_email": (r.get("sender_email") or "").strip(),
            "domain": (r.get("domain") or "").strip(),
            "base": (r.get("base") or "").strip(),
            "selector": (r.get("dkim_selector") or "default").strip(),
            "private_key_pem": priv,
            "public_key_txt": (r.get("dkim_public_txt") or "").strip(),
        })

    dominios_desec = descobrir_dominios_desec()
    if dominios_desec:
        contas = [c for c in contas_all if c["domain"] in dominios_desec]
        dizer(" Contas seleccionadas em dominios deSEC proprios: " + str(len(contas)))
    else:
        contas = contas_all[:12]
        dizer(" AVISO: sem mapa de dominios deSEC - a usar as primeiras 12 contas")

    GLOBAL["contas"] = contas
    CHECKPOINT.salvar_contas(len(contas))
    if not contas:
        marcar_fase("FASE2A_CONTAS", False, "0 contas com chave DKIM")
        raise RuntimeError("Nenhuma conta valida carregada")
    marcar_fase("FASE2A_CONTAS", True, str(len(contas)) + " contas")
    return contas

def carregar_template():
    p = download_hf_com_retry(HF_LOGS_REPO, "campaign_data/templates/" + CAMPAIGN['template'], "dataset")
    with open(p, "r", encoding="utf-8") as f:
        html = f.read()
    dizer("Template carregado: " + CAMPAIGN['template'] + " (" + str(len(html)) + " bytes)")
    return html

def carregar_mail_from_variations():
    ficheiro = MAIL_FROM_FILE_LOCAL
    variations = []
    if os.path.exists(ficheiro):
        try:
            with open(ficheiro, "r", encoding="utf-8") as f:
                for linha in f:
                    linha = linha.strip()
                    if linha and not linha.startswith("#"):
                        variations.append(linha)
        except Exception as e:
            dizer(" AVISO: Erro ao ler " + ficheiro + ": " + str(e)[:120])
    GLOBAL["mail_from_variations"] = variations
    return variations

def obter_display_name(conta, idx_conta):
    variations = GLOBAL.get("mail_from_variations", [])
    if idx_conta == 0 or not variations:
        sender = conta.get("sender_email", "")
        base = conta.get("base", "")
        if base:
            nome_limpo = base.replace("-", " ").replace("_", " ").title()
            return nome_limpo
        return "Alex"
    idx_var = (idx_conta - 1) % len(variations)
    return variations[idx_var]

# ============================================================================
# FASE 2B: PROVEDORES + MX
# ============================================================================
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
    GLOBAL["prov_total"] = len(provs)
    dizer(" Provedores identificados: " + str(len(provs)))
    marcar_fase("FASE2B_PROVEDORES", len(provs) > 0, str(len(provs)) + " provedores")
    return list(provs)

def resolver_mx(provedor):
    try:
        answers = dns.resolver.resolve(provedor, 'MX')
        mxs = sorted([(r.preference, str(r.exchange).rstrip('.')) for r in answers])
        return mxs
    except Exception as e:
        debug_log("resolver_mx " + provedor + ": " + str(e)[:100])
        return []

def resolver_mxs_paralelo(provedores):
    mxs = {}
    with concurrent.futures.ThreadPoolExecutor(max_workers=min(32, len(provedores) or 1)) as ex:
        future_to_prov = {ex.submit(resolver_mx, p): p for p in provedores}
        for fut in concurrent.futures.as_completed(future_to_prov):
            p = future_to_prov[fut]
            try:
                res = fut.result()
                if res:
                    mxs[p] = res
                    GLOBAL["mx_found"] += len(res)
            except Exception as e:
                debug_log("mx " + p + ": " + str(e)[:100])
    dizer(" MXs resolvidos: " + str(len(mxs)) + " provedores com MX")
    return mxs

# ============================================================================
# FASE 2C: DOWNLOAD DE EMAILS
# ============================================================================
def baixar_ficheiros_campanha():
    definir_fase("FASE 2C - Download HuggingFace (snapshot) + extraccao de emails")
    livres = espaco_disco_livre_gb()
    dizer(" Espaco livre em /content: " + "{:.1f}".format(livres) + " GB")
    if 0 <= livres < 10:
        dizer(" AVISO: pouco espaco em disco - activada limpeza agressiva de parquets")

    ja_baixados = CHECKPOINT.obter_provedores_baixados()
    if ja_baixados:
        dizer(" Provedores ja baixados no checkpoint: " + str(len(ja_baixados)))

    todos = listar_ficheiros_repo()
    por_prov = defaultdict(list)
    for f in todos:
        if f.endswith(".parquet") and f.startswith("Trader_Emails/"):
            parts = f.split("/")
            if len(parts) >= 2 and parts[1] in PROVEDORES_66_TESTADOS:
                por_prov[parts[1]].append(f)

    provedores = descobrir_provedores_reais()
    args = []
    for p in provedores:
        if p in por_prov:
            args.append((p, por_prov[p]))

    GLOBAL["pq_total"] = sum(len(v) for v in por_prov.values())
    dizer(" Parquets identificados: " + str(GLOBAL['pq_total']) + " em " + str(len(args)) + " provedores")

    emails_recuperados = 0
    for p in ja_baixados:
        path_p = os.path.join(DIR_EMAILS, p + ".txt")
        if os.path.exists(path_p):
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
        dizer(" Emails recuperados do checkpoint: " + "{:,}".format(emails_recuperados))

    os.makedirs(DIR_EMAILS, exist_ok=True)
    itens_args = [(p, por_prov[p]) for p in provedores if p in por_prov and p not in ja_baixados]
    if not itens_args:
        dizer(" Todos os provedores ja baixados - a saltar download")
        marcar_fase("FASE2C_DOWNLOAD", True, "recuperado do checkpoint")
        return

    dizer(" A extrair emails para " + DIR_EMAILS + " ...")
    trabalhadores = max(8, min(WORKERS_DOWNLOAD, len(itens_args) or 1, 200))
    dizer(" Threads de extraccao: " + str(trabalhadores))

    with concurrent.futures.ThreadPoolExecutor(max_workers=trabalhadores) as ex:
        futs = [ex.submit(processar_provedor_emails, a) for a in itens_args]
        for fu in concurrent.futures.as_completed(futs):
            try:
                fu.result()
            except Exception as e:
                debug_log("processar_provedor_emails: " + str(e))
            if GLOBAL.get("emergency_stop"):
                break

    dizer(" Emails extraidos: " + "{:,}".format(GLOBAL['emails_read']))
    dizer(" Parquets processados: " + str(GLOBAL['pq_downloaded']) + "/" + str(GLOBAL['pq_total']) + " | falhas: " + str(GLOBAL['pq_falhados']))
    dizer(" Provedores com ficheiro: " + str(GLOBAL['prov_processed']) + "/" + str(GLOBAL['prov_total']))

    completos = (GLOBAL['pq_downloaded'] + GLOBAL['pq_falhados']) >= GLOBAL['pq_total']
    marcar_fase("FASE2C_DOWNLOAD", completos and GLOBAL['pq_downloaded'] > 0, str(GLOBAL['pq_downloaded']) + "/" + str(GLOBAL['pq_total']) + " parquets")

def processar_provedor_emails(args):
    prov, itens = args
    if GLOBAL.get("emergency_stop"):
        return prov, 0
    if CHECKPOINT.provedor_ja_baixado(prov):
        path = os.path.join(DIR_EMAILS, prov + ".txt")
        if os.path.exists(path):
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

    path = os.path.join(DIR_EMAILS, prov + ".txt")
    seen = set()
    total = 0
    ok_pq = 0
    falha_pq = 0

    try:
        with open(path, "w", encoding="utf-8") as fout:
            buf = []
            for rel in itens:
                if GLOBAL.get("emergency_stop"):
                    break
                if total >= MAX_EMAILS_POR_PROVEDOR_DOWNLOAD:
                    break
                origem = None
                veio_do_snapshot = False
                pf = None
                try:
                    local = hf_hub_download(
                        repo_id=HF_TRADER_REPO, filename=rel,
                        repo_type="dataset", token=HF_TOKEN,
                    )
                    origem = local
                    pf = pq.ParquetFile(local)
                    for batch in pf.iter_batches(batch_size=5000):
                        df = batch.to_pandas()
                        col_email = None
                        for cand in ("email", "Email", "EMAIL", "recipient", "to"):
                            if cand in df.columns:
                                col_email = cand
                                break
                        if not col_email:
                            continue
                        for em in df[col_email].astype(str):
                            em = em.strip().lower()
                            if em and "@" in em and em not in seen:
                                seen.add(em)
                                buf.append(em + "\n")
                                total += 1
                                if len(buf) >= 1000:
                                    fout.write("".join(buf))
                                    buf = []
                                if total >= MAX_EMAILS_POR_PROVEDOR_DOWNLOAD:
                                    break
                    if buf:
                        fout.write("".join(buf))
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
            try:
                os.fsync(fout.fileno())
            except Exception:
                pass
    except Exception as e:
        debug_log("processar " + str(prov) + ": " + str(e)[:200])
        try:
            if os.path.exists(path):
                os.remove(path)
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

# ============================================================================
# FASE 2D: BLACKLIST USER_UNKNOWN
# ============================================================================
def baixar_unknowns_acumulado():
    definir_fase("FASE 2D - Blacklist persistente de USER_UNKNOWN")
    dizer("A carregar blacklist de USER_UNKNOWN...")
    try:
        local = download_hf_com_retry(HF_LOGS_REPO, "blacklists/user_unknowns_acumulado.csv", "dataset")
        if local and os.path.exists(local):
            shutil.copy(local, UNKNOWN_FILE_LOCAL)
            dizer(" Ficheiro de blacklist descarregado do HuggingFace")
        with GLOBAL["user_unknowns_lock"]:
            if os.path.exists(UNKNOWN_FILE_LOCAL):
                with open(UNKNOWN_FILE_LOCAL, "r", encoding="utf-8") as f:
                    reader = csv.reader(f)
                    next(reader, None)
                    for row in reader:
                        if row:
                            GLOBAL["user_unknowns"].add(row[0].lower())
                dizer(" USER_UNKNOWN carregados: " + "{:,}".format(len(GLOBAL["user_unknowns"])))
    except Exception as e:
        debug_log("baixar_unknowns: " + str(e)[:160])
        dizer(" AVISO: blacklist USER_UNKNOWN nao disponivel")

# ============================================================================
# ARA CLOUD MANAGER (CORREÇÕES V23.12)
# ============================================================================
class AracloudManager:
    def __init__(self):
        self.auth_url = ARACLOUD_AUTH_URL
        self.tokens = {}
        self.compute_urls = {}
        self.network_urls = {}
        self.pub_nets_cache = {}

    def _carregar_credenciais_hf(self):
        os.makedirs(DIR_ARACLOUD, exist_ok=True)
        credenciais = {}
        try:
            api = HfApi(token=HF_TOKEN)
            fs = list(api.list_repo_files(repo_id=HF_ARACLOUD_REPO, repo_type="dataset"))
        except Exception as e:
            dizer(" AVISO: falha ao listar repo " + HF_ARACLOUD_REPO + ": " + str(e)[:120])
            return credenciais

        dizer(" Repo " + HF_ARACLOUD_REPO + ": " + str(len(fs)) + " ficheiros")
        pastas = sorted({f.split("/")[0] for f in fs if f.startswith("servidor-") and "/" in f})
        dizer(" Pastas de servidor: " + str(len(pastas)) + " -> " + ", ".join(pastas))

        for pasta in pastas:
            try:
                fcred = pasta + "/credenciais.json"
                fpem = pasta + "/k.pem"
                if fcred not in fs:
                    dizer(" AVISO: " + pasta + " sem credenciais.json")
                    continue
                fcontas = None
                for cand in (pasta + "/Contas.json", pasta + "/contas.json", pasta + "/conta.json"):
                    if cand in fs:
                        fcontas = cand
                        break
                local_cred = hf_hub_download(
                    repo_id=HF_ARACLOUD_REPO, filename=fcred,
                    repo_type="dataset", token=HF_TOKEN, force_download=True,
                )
                with open(local_cred, "r", encoding="utf-8") as f:
                    dados = json.load(f)
                if "api" not in dados:
                    dados["api"] = {}
                if fcontas:
                    local_contas = hf_hub_download(
                        repo_id=HF_ARACLOUD_REPO, filename=fcontas,
                        repo_type="dataset", token=HF_TOKEN, force_download=True,
                    )
                    with open(local_contas, "r", encoding="utf-8") as f:
                        cd = json.load(f)
                    for k in ("domain_id", "project_id", "identity_url"):
                        if k in cd:
                            dados["api"][k] = cd[k]
                    if "api_users" in cd:
                        dados["api"]["api_users"] = cd["api_users"]
                    dizer(" ✅ " + pasta + ": " + fcontas.split("/")[-1] + " OK")
                else:
                    dizer(" ⚠️ " + pasta + ": sem Contas.json")
                pem_path = ""
                if fpem in fs:
                    pem_path = hf_hub_download(
                        repo_id=HF_ARACLOUD_REPO, filename=fpem,
                        repo_type="dataset", token=HF_TOKEN, force_download=True,
                    )
                    try:
                        os.chmod(pem_path, 0o600)
                    except Exception:
                        pass
                else:
                    dizer(" ⚠️ " + pasta + ": sem k.pem")
                credenciais[pasta] = {"cred": dados, "pem_path": pem_path}
            except Exception as e:
                dizer(" ⚠️ ERRO em " + pasta + ": " + str(e)[:120])
                debug_log("aracloud cred " + pasta + ": " + traceback.format_exc())
        return credenciais

    def _autenticar(self, nome_conta, cred):
        auth_url = self.auth_url
        identity = cred.get("api", {}).get("identity", {}) or cred.get("identity", {})
        project_id = cred.get("api", {}).get("project_id") or cred.get("project_id")
        if not identity:
            debug_log("aracloud auth " + nome_conta + ": sem identity")
            return None
        try:
            r = requests.post(
                auth_url + "/auth/tokens",
                json={"auth": {"identity": identity, "scope": {"project": {"id": project_id}}}},
                timeout=30, verify=False,
            )
            if r.status_code in (200, 201):
                token = r.headers.get("X-Subject-Token")
                try:
                    catalog = r.json().get("token", {}).get("catalog", [])
                except Exception:
                    catalog = []
                if not token:
                    r1 = requests.post(
                        auth_url + "/auth/tokens",
                        json={"auth": {"identity": identity}},
                        timeout=30, verify=False,
                    )
                    if r1.status_code not in (200, 201):
                        debug_log("aracloud auth unscoped " + nome_conta + ": HTTP " + str(r1.status_code))
                        return None
                    token = r1.headers.get("X-Subject-Token")
                    try:
                        catalog = r1.json().get("token", {}).get("catalog", [])
                    except Exception:
                        catalog = []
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
                        dizer(" ✅ " + nome_conta + ": compute_url = " + cu[:60])
                    else:
                        dizer(" ⚠️ " + nome_conta + ": sem endpoint compute")
                    if nu:
                        self.network_urls[nome_conta] = nu
                    else:
                        dizer(" ⚠️ " + nome_conta + ": sem endpoint network")
                    return token
            debug_log("aracloud auth scoped2 " + nome_conta + ": HTTP " + str(r.status_code))
            return None
        except Exception as e:
            debug_log("aracloud auth " + nome_conta + ": " + str(e)[:160])
            return None

    def _listar_servidor(self, nome_conta, cred):
        token = self.tokens.get(nome_conta)
        compute_url = self.compute_urls.get(nome_conta)
        if not token or not compute_url:
            return None
        hostname = cred.get("hostname", "") or cred.get("name", "") or cred.get("api", {}).get("name", "")
        # CORREÇÃO V23.12: retry 3x
        for tentativa in range(3):
            try:
                r = requests.get(
                    compute_url + "/servers/detail",
                    headers={"X-Auth-Token": token}, timeout=30, verify=False,
                )
                if r.status_code == 200:
                    servers = r.json().get("servers", [])
                    for s in servers:
                        if hostname and (s.get("name") == hostname or hostname in s.get("name", "")):
                            return s["id"]
                    if servers:
                        return servers[0]["id"]
            except Exception as e:
                debug_log("aracloud listar " + nome_conta + " tentativa " + str(tentativa + 1) + ": " + str(e)[:160])
                time.sleep(3 * (tentativa + 1))
        return None

    def _obter_ports_servidor(self, nome_conta, server_id):
        token = self.tokens.get(nome_conta)
        network_url = self.network_urls.get(nome_conta)
        if not token or not network_url:
            return []
        try:
            r = requests.get(
                network_url + "/v2.0/ports",
                headers={"X-Auth-Token": token},
                params={"device_id": server_id}, timeout=30, verify=False,
            )
            if r.status_code == 200:
                return r.json().get("ports", [])
            debug_log("aracloud ports " + nome_conta + ": HTTP " + str(r.status_code) + " " + r.text[:200])
        except Exception as e:
            debug_log("aracloud ports " + nome_conta + ": " + str(e)[:160])
        return []

    def _obter_port_id_servidor(self, nome_conta, server_id):
        ports = self._obter_ports_servidor(nome_conta, server_id)
        if ports:
            return ports[0].get("id")
        return None

    def _ips_publicos_servidor(self, nome_conta, server_id):
        token = self.tokens.get(nome_conta)
        network_url = self.network_urls.get(nome_conta)
        ips = []
        if not token or not network_url:
            return ips
        try:
            ports = self._obter_ports_servidor(nome_conta, server_id)
            for p in ports:
                for fx in p.get("fixed_ips", []):
                    ip_addr = fx.get("ip_address")
                    if ip_addr and ip_publico_valido(ip_addr):
                        ips.append(ip_addr)
        except Exception as e:
            debug_log("aracloud ips_servidor " + nome_conta + ": " + str(e)[:160])
        return ips

    def _descobrir_redes_publicas(self, nome_conta, server_id):
        if nome_conta in self.pub_nets_cache:
            return self.pub_nets_cache[nome_conta]
        token = self.tokens.get(nome_conta)
        network_url = self.network_urls.get(nome_conta)
        cands = []
        if token and network_url:
            try:
                anexadas = {p.get("network_id") for p in self._obter_ports_servidor(nome_conta, server_id) if p.get("network_id")}
                r = requests.get(
                    network_url + "/v2.0/networks",
                    headers={"X-Auth-Token": token}, timeout=30, verify=False,
                )
                if r.status_code == 200:
                    prim = None
                    for p in self._obter_ports_servidor(nome_conta, server_id):
                        if p.get("network_id"):
                            prim = p.get("network_id")
                            break
                    for n in r.json().get("networks", []):
                        nid = n.get("id")
                        nome_rede = n.get("name") or ""
                        if not nid:
                            continue
                        pub = nome_rede.startswith("Pub_") or n.get("router:external") is True or n.get("shared") is True
                        if not pub:
                            continue
                        cands.append({"id": nid, "name": nome_rede, "anexada": nid in anexadas})
                    cands.sort(key=lambda c: (0 if c["id"] == prim else (1 if not c["anexada"] else 2)))
            except Exception as e:
                debug_log("aracloud redes_publicas " + nome_conta + ": " + str(e)[:160])
        self.pub_nets_cache[nome_conta] = cands
        return cands

    def _obter_subnet(self, nome_conta, network_id):
        token = self.tokens.get(nome_conta)
        network_url = self.network_urls.get(nome_conta)
        if not token or not network_url or not network_id:
            return None, None
        try:
            r = requests.get(
                network_url + "/v2.0/subnets",
                headers={"X-Auth-Token": token},
                params={"network_id": network_id}, timeout=30, verify=False,
            )
            if r.status_code == 200:
                subnets = r.json().get("subnets", [])
                for s in subnets:
                    cidr = s.get("cidr")
                    gw = s.get("gateway_ip")
                    if cidr and gw:
                        return cidr, gw
        except Exception as e:
            debug_log("aracloud subnet " + nome_conta + ": " + str(e)[:160])
        return None, None

    # CORREÇÃO V23.12: SSH com retry
    def _abrir_ssh(self, nome_conta, ip, pem_path, max_retries=3):
        if paramiko is None:
            debug_log("paramiko indisponivel - sem SSH")
            return None
        if not pem_path or not os.path.exists(pem_path):
            return None
        for tentativa in range(max_retries):
            for usuario in ("ubuntu", "root"):
                try:
                    client = paramiko.SSHClient()
                    client.set_missing_host_key_policy(paramiko.AutoAddPolicy())
                    try:
                        client.connect(
                            hostname=ip, username=usuario, key_filename=pem_path,
                            timeout=SSH_CONNECT_TIMEOUT, allow_agent=False, look_for_keys=False,
                        )
                        return client
                    except Exception:
                        pkey = paramiko.RSAKey.from_private_key_file(pem_path)
                        client.connect(
                            hostname=ip, username=usuario, pkey=pkey,
                            timeout=SSH_CONNECT_TIMEOUT, allow_agent=False, look_for_keys=False,
                        )
                        return client
                except Exception as e:
                    debug_log("aracloud ssh " + nome_conta + " " + ip + " (" + usuario + ") tentativa " + str(tentativa + 1) + ": " + str(e)[:120])
            time.sleep(3 * (tentativa + 1))
        return None

    # CORREÇÃO V23.12: Proxy vp3
    def _garantir_proxy_vm(self, ssh_client, forcar=False):
        if ssh_client is None:
            return False
        try:
            if not forcar:
                stdin, stdout, stderr = ssh_client.exec_command("cat /tmp/vp.ver 2>/dev/null", timeout=10)
                ver_atual = stdout.read().decode(errors="ignore").strip()
                if ver_atual == VP_VERSION:
                    return True
            script = VP_SCRIPT
            cmd = (
                "cat > /tmp/vp.py << 'PYEOF'\n" + script + "\nPYEOF\n"
                "chmod +x /tmp/vp.py\n"
                "echo '" + VP_VERSION + "' > /tmp/vp.ver\n"
            )
            stdin, stdout, stderr = ssh_client.exec_command(cmd, timeout=20)
            stdout.read()
            return True
        except Exception as e:
            debug_log("garantir_proxy_vm: " + str(e)[:160])
            return False

    # CORREÇÃO V23.12: Configuração de interface COM rota policy-based
    def _configurar_iface_vm(self, ssh_client, ip_novo, mac, cidr, gw, tbl):
        if ssh_client is None:
            return False
        try:
            iface_out = None
            stdin, stdout, stderr = ssh_client.exec_command("ip -o link show | grep -i '" + mac + "' | awk '{print $2}' | tr -d ':'", timeout=10)
            out = stdout.read().decode(errors="ignore").strip()
            if out:
                iface_out = out.split("@")[0].strip()
            if not iface_out:
                stdin, stdout, stderr = ssh_client.exec_command("ls /sys/class/net/ | grep -v lo", timeout=10)
                out = stdout.read().decode(errors="ignore").strip().split()
                if len(out) >= 2:
                    iface_out = out[1]
            if not iface_out:
                debug_log("configurar_iface_vm: interface nao encontrada para MAC " + mac)
                return False

            # CORREÇÃO V23.12: Configuração completa
            cmds = [
                "sudo ip link set " + iface_out + " up",
                "sudo ip addr flush dev " + iface_out,
                "sudo ip addr add " + ip_novo + "/32 dev " + iface_out,
                "sudo ip route add " + gw + " dev " + iface_out + " scope link 2>/dev/null || true",
                "sudo ip route add default via " + gw + " dev " + iface_out + " table " + str(tbl),
                "sudo ip rule add from " + ip_novo + " table " + str(tbl) + " priority " + str(tbl),
                "sudo ip route flush cache 2>/dev/null || true",
            ]
            for c in cmds:
                stdin, stdout, stderr = ssh_client.exec_command(c, timeout=15)
                stdout.read()

            # Verificar se o IP foi realmente atribuído
            stdin, stdout, stderr = ssh_client.exec_command("ip addr show " + iface_out, timeout=10)
            out = stdout.read().decode(errors="ignore")
            return str(ip_novo) in out
        except Exception as e:
            debug_log("configurar_iface_vm: " + str(e)[:160])
            return False

    def _limpar_regras_vm(self, ssh_client, ip_antigo, tbl):
        if ssh_client is None or not tbl:
            return
        try:
            ssh_client.exec_command(
                "sudo ip rule del from " + str(ip_antigo) + " table " + str(tbl) + " 2>/dev/null; "
                "sudo ip route flush table " + str(tbl) + " 2>/dev/null; true",
                timeout=20,
            )
        except Exception:
            pass

    # CORREÇÃO V23.12: Verificação de egresso REAL
    def _verificar_egresso(self, ssh_client, ip_esperado):
        if ssh_client is None:
            return False
        servicos = [
            "https://ifconfig.me/ip",
            "https://api.ipify.org",
            "https://icanhazip.com",
        ]
        for svc in servicos:
            cmd = "curl -s --max-time 10 " + svc
            try:
                stdin, stdout, stderr = ssh_client.exec_command(cmd, timeout=15)
                out = stdout.read().decode(errors="ignore").strip()
                if ip_publico_valido(out) and out == str(ip_esperado):
                    return True
                debug_log("egresso " + svc + ": esperado=" + str(ip_esperado) + " obtido=" + out)
            except Exception as e:
                debug_log("verificar_egresso " + svc + ": " + str(e)[:120])
        return False

    def _registar_ip(self, conta_estado, ip, item_id, tipo, ssh_client, tbl=None, conta_lock=None):
        if conta_lock:
            with conta_lock:
                conta_estado["ips_ativos"].append({"ip": ip, "id": item_id, "tipo": tipo, "tbl": tbl})
                if tipo != "primario":
                    conta_estado["total_ips_unicos"] = conta_estado.get("total_ips_unicos", 0) + 1
        else:
            conta_estado["ips_ativos"].append({"ip": ip, "id": item_id, "tipo": tipo, "tbl": tbl})
            if tipo != "primario":
                conta_estado["total_ips_unicos"] = conta_estado.get("total_ips_unicos", 0) + 1
        with GLOBAL_IP_REG_LOCK:
            GLOBAL["aracloud_ips_usados_hoje"].add(ip)
            if ip not in GLOBAL["aracloud_ips_ativos"]:
                GLOBAL["aracloud_ips_ativos"].append(ip)
            if ssh_client is not None:
                GLOBAL["aracloud_clients_ssh"][ip] = ssh_client
            with GLOBAL["orcamento_lock"]:
                GLOBAL["orcamento_por_ip"].setdefault(ip, {})

    def _reset_diario_se_necessario(self):
        hoje = datetime.now(timezone.utc).strftime("%Y-%m-%d")
        if GLOBAL.get("aracloud_data_reset") != hoje:
            dizer(" Aracloud: novo dia UTC - a resetar IPs usados hoje")
            GLOBAL["aracloud_ips_usados_hoje"] = set()
            GLOBAL["aracloud_data_reset"] = hoje

    # CORREÇÃO V23.12: Inicialização paralela com verificação de egresso
    def inicializar(self):
        self._reset_diario_se_necessario()
        credenciais = self._carregar_credenciais_hf()
        dizer(" Aracloud: " + str(len(credenciais)) + " contas com credenciais")
        total_ips = 0
        contas_funcionais = 0
        max_workers_contas = min(12, len(credenciais) or 1)

        dizer(" 🚀 A inicializar " + str(len(credenciais)) + " contas em paralelo (" + str(max_workers_contas) + " workers)...")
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
                    dizer(" AVISO: Erro critico na conta " + nome_conta + ": " + str(e)[:100])

        CHECKPOINT.salvar_aracloud(GLOBAL["aracloud_contas"], list(GLOBAL["aracloud_ips_usados_hoje"]), GLOBAL.get("aracloud_data_reset"))
        dizer(" Aracloud: " + str(contas_funcionais) + " contas funcionais, " + str(total_ips) + " IPs activos")
        dizer(" Arquitectura real: " + str(total_ips) + " workers (primario + Pub_ por conta)")
        marcar_fase("FASE25_ARACLOUD", total_ips > 0, str(total_ips) + " IPs activos (" + str(contas_funcionais) + " contas)")
        return total_ips

    def _inicializar_conta(self, nome_conta, dados):
        if GLOBAL.get("emergency_stop"):
            return 0, False
        cred = dados["cred"]
        pem_path = dados["pem_path"]
        if not pem_path:
            dizer(" AVISO: " + nome_conta + " sem k.pem - saltado")
            return 0, False
        token = self._autenticar(nome_conta, cred)
        if not token:
            dizer(" AVISO: falha de autenticacao em " + nome_conta)
            return 0, False
        server_id = self._listar_servidor(nome_conta, cred)
        if not server_id:
            dizer(" AVISO: servidor nao encontrado em " + nome_conta)
            return 0, False
        ports = self._obter_ports_servidor(nome_conta, server_id)
        port_id = ports[0].get("id") if ports else None
        conta_estado = GLOBAL["aracloud_contas"].get(nome_conta, {}) or {}
        conta_estado["server_id"] = server_id
        conta_estado["port_id"] = port_id
        conta_estado["pem_path"] = pem_path
        hoje = datetime.now(timezone.utc).strftime("%Y-%m-%d")
        if conta_estado.get("data") != hoje:
            conta_estado["total_ips_unicos"] = 0
            conta_estado["data"] = hoje
        conta_estado["tbl_counter"] = 0
        conta_estado["ips_ativos"] = []

        ips_base = self._ips_publicos_servidor(nome_conta, server_id)
        primary_ip = None
        ssh_prim = None
        for ipb in ips_base:
            cli = self._abrir_ssh(nome_conta, ipb, pem_path)
            if cli is not None:
                primary_ip = ipb
                ssh_prim = cli
                break
        if not primary_ip:
            dizer(" AVISO: " + nome_conta + " sem IP publico acessivel por SSH - saltado")
            GLOBAL["aracloud_contas"][nome_conta] = conta_estado
            return 0, False

        if self._garantir_proxy_vm(ssh_prim, forcar=True):
            dizer(" ✅ Proxy " + VP_VERSION + " instalado em " + nome_conta + " (" + primary_ip + ")")
        else:
            dizer(" ⚠️ FALHA ao instalar proxy em " + nome_conta + " - envios vao cair no fallback")

        conta_lock = threading.Lock()
        def get_next_tbl():
            with conta_lock:
                tbl = 100 + int(conta_estado.get("tbl_counter", 0))
                conta_estado["tbl_counter"] = int(conta_estado.get("tbl_counter", 0)) + 1
                return tbl

        # Registar IP primário
        self._registar_ip(conta_estado, primary_ip, port_id, "primario", ssh_prim, None, conta_lock)
        ips_configurados = 1

        # CORREÇÃO V23.12: Configurar IPs secundários com verificação de egresso
        redes = self._descobrir_redes_publicas(nome_conta, server_id)
        ips_a_configurar = []
        for rede in redes:
            if rede.get("anexada"):
                continue
            if conta_estado.get("total_ips_unicos", 0) >= MAX_IPS_UNICOS_POR_DIA:
                break
            if len(ips_a_configurar) >= MAX_IPS_POR_CONTA - 1:
                break
            ips_a_configurar.append(rede)

        ips_sucesso = 0
        futures = []
        with concurrent.futures.ThreadPoolExecutor(max_workers=4) as ex:
            for rede in ips_a_configurar:
                if GLOBAL.get("emergency_stop"):
                    break
                futures.append(ex.submit(self._configurar_ip_secundario, nome_conta, conta_estado, rede, ssh_prim, pem_path, get_next_tbl, conta_lock))
            for f in concurrent.futures.as_completed(futures):
                try:
                    ip, p_id, tbl, ok, is_new = f.result()
                    if ok:
                        self._registar_ip(conta_estado, ip, p_id, "iface", ssh_prim, tbl, conta_lock)
                        ips_sucesso += 1
                        dizer(" Aracloud: IP " + ip + " activo em " + nome_conta)
                    else:
                        if is_new:
                            debug_log("Egresso falhou para " + ip + " em " + nome_conta)
                except Exception as e:
                    debug_log("configurar_ip_secundario future: " + str(e)[:120])

        GLOBAL["aracloud_contas"][nome_conta] = conta_estado
        return ips_configurados + ips_sucesso, True

    def _configurar_ip_secundario(self, nome_conta, estado, rede, ssh_prim, pem_path, get_next_tbl, conta_lock):
        server_id = estado.get("server_id")
        tbl_novo = get_next_tbl()
        port_novo = None
        ip_novo = None
        is_new = False
        try:
            token = self.tokens.get(nome_conta)
            network_url = self.network_urls.get(nome_conta)
            if not token or not network_url:
                return None, None, None, False, False
            # Criar porta na rede pública
            r = requests.post(
                network_url + "/v2.0/ports",
                headers={"X-Auth-Token": token},
                json={"port": {"network_id": rede["id"], "admin_state_up": True}},
                timeout=30, verify=False,
            )
            if r.status_code not in (200, 201):
                debug_log("criar_port " + nome_conta + ": HTTP " + str(r.status_code))
                return None, None, None, False, False
            port_novo = r.json().get("port", {}).get("id")
            # Anexar ao servidor
            compute_url = self.compute_urls.get(nome_conta)
            r = requests.post(
                compute_url + "/servers/" + str(server_id) + "/os-interface",
                headers={"X-Auth-Token": token},
                json={"interfaceAttachment": {"port_id": port_novo}},
                timeout=45, verify=False,
            )
            if r.status_code not in (200,):
                self._desanexar_interface(nome_conta, server_id, port_novo)
                return None, None, None, False, False
            # Esperar IP
            ip_novo = self._esperar_port_com_ip(nome_conta, port_novo, timeout_seg=60)
            if not ip_novo or not ip_publico_valido(ip_novo):
                self._desanexar_interface(nome_conta, server_id, port_novo)
                return ip_novo, port_novo, tbl_novo, False, True
            # Obter subnet info
            mac = ""
            try:
                r = requests.get(
                    network_url + "/v2.0/ports/" + str(port_novo),
                    headers={"X-Auth-Token": token}, timeout=30, verify=False,
                )
                if r.status_code == 200:
                    mac = r.json().get("port", {}).get("mac_address", "")
            except Exception:
                pass
            cidr, gw = self._obter_subnet(nome_conta, rede["id"])
            if not cidr or not gw:
                self._desanexar_interface(nome_conta, server_id, port_novo)
                return ip_novo, port_novo, tbl_novo, False, True
            # CORREÇÃO V23.12: Configurar interface + rota
            if not self._configurar_iface_vm(ssh_prim, ip_novo, mac, cidr, gw, tbl_novo):
                self._desanexar_interface(nome_conta, server_id, port_novo)
                return ip_novo, port_novo, tbl_novo, False, True
            # CORREÇÃO V23.12: Verificar egresso REAL
            if not self._verificar_egresso(ssh_prim, ip_novo):
                dizer(" ⚠️ Egresso falhou para " + ip_novo + " - IP não será usado")
                self._limpar_regras_vm(ssh_prim, ip_novo, tbl_novo)
                self._desanexar_interface(nome_conta, server_id, port_novo)
                return ip_novo, port_novo, tbl_novo, False, True
            return ip_novo, port_novo, tbl_novo, True, True
        except Exception as e:
            debug_log("configurar_ip_secundario " + nome_conta + ": " + str(e)[:160])
            if port_novo:
                try:
                    self._desanexar_interface(nome_conta, server_id, port_novo)
                except Exception:
                    pass
            return ip_novo, port_novo, tbl_novo, False, is_new

    def _esperar_port_com_ip(self, nome_conta, port_id, timeout_seg=60):
        fim = time.time() + timeout_seg
        token = self.tokens.get(nome_conta)
        network_url = self.network_urls.get(nome_conta)
        if not token or not network_url:
            return None
        while time.time() < fim:
            try:
                r = requests.get(
                    network_url + "/v2.0/ports/" + str(port_id),
                    headers={"X-Auth-Token": token}, timeout=30, verify=False,
                )
                if r.status_code == 200:
                    port = r.json().get("port", {})
                    fixed = [fx.get("ip_address") for fx in port.get("fixed_ips", []) if fx.get("ip_address")]
                    if fixed:
                        return fixed[0]
            except Exception as e:
                debug_log("aracloud esperar_port " + nome_conta + ": " + str(e)[:120])
            time.sleep(5)
        return None

    def _desanexar_interface(self, nome_conta, server_id, port_id):
        token = self.tokens.get(nome_conta)
        compute_url = self.compute_urls.get(nome_conta)
        if not token or not compute_url or not port_id:
            return False
        try:
            r = requests.delete(
                compute_url + "/servers/" + str(server_id) + "/os-interface/" + str(port_id),
                headers={"X-Auth-Token": token}, timeout=45, verify=False,
            )
            return r.status_code in (200, 202, 204)
        except Exception as e:
            debug_log("aracloud desanexar_iface " + nome_conta + ": " + str(e)[:160])
            return False

    def _localizar_ip(self, ip):
        for nome, estado in GLOBAL.get("aracloud_contas", {}).items():
            for item in estado.get("ips_ativos", []):
                if isinstance(item, dict) and item.get("ip") == ip:
                    return nome, estado, item
        return None, None, None

    # CORREÇÃO V23.12: Rotação com cooldown
    def rodar_ip(self, ip):
        conta_nome, estado, item = self._localizar_ip(ip)
        if not conta_nome or not item:
            return None
        tipo = item.get("tipo", "iface")
        if tipo == "primario":
            debug_log("rodar_ip: " + ip + " e IP primario (fixo) - nao rotativo")
            return None
        server_id = estado.get("server_id")
        item_id = item.get("id")
        tbl = item.get("tbl")
        prim = next((x["ip"] for x in estado.get("ips_ativos", []) if x.get("tipo") == "primario"), None)
        ssh_prim = GLOBAL.get("aracloud_clients_ssh", {}).get(prim) if prim else None
        # Limpar IP antigo
        if ip in GLOBAL["aracloud_ips_ativos"]:
            GLOBAL["aracloud_ips_ativos"].remove(ip)
        GLOBAL["aracloud_clients_ssh"].pop(ip, None)
        estado["ips_ativos"] = [x for x in estado.get("ips_ativos", []) if x.get("ip") != ip]
        self._limpar_regras_vm(ssh_prim, ip, tbl)
        if item_id:
            self._desanexar_interface(conta_nome, server_id, item_id)
        if estado.get("total_ips_unicos", 0) >= MAX_IPS_UNICOS_POR_DIA:
            dizer(" " + conta_nome + ": nao e possivel rodar IP (limite diario " + str(MAX_IPS_UNICOS_POR_DIA) + ")")
            return None
        # CORREÇÃO V23.12: Cooldown entre rotações
        agora = time.time()
        if agora - GLOBAL.get("monitor_ultima_rotacao", 0) < MONITOR_ROTATION_COOLDOWN:
            dizer(" [MONITOR] Cooldown ativo - adiar rotação")
            return None
        GLOBAL["monitor_ultima_rotacao"] = agora
        for cand in self._descobrir_redes_publicas(conta_nome, server_id):
            if cand.get("anexada"):
                continue
            tbl_novo = 100 + int(estado.get("tbl_counter", 0))
            estado["tbl_counter"] = int(estado.get("tbl_counter", 0)) + 1
            # Criar nova porta
            token = self.tokens.get(conta_nome)
            network_url = self.network_urls.get(conta_nome)
            if not token or not network_url:
                continue
            try:
                r = requests.post(
                    network_url + "/v2.0/ports",
                    headers={"X-Auth-Token": token},
                    json={"port": {"network_id": cand["id"], "admin_state_up": True}},
                    timeout=30, verify=False,
                )
                if r.status_code not in (200, 201):
                    continue
                port_novo = r.json().get("port", {}).get("id")
                compute_url = self.compute_urls.get(conta_nome)
                r = requests.post(
                    compute_url + "/servers/" + str(server_id) + "/os-interface",
                    headers={"X-Auth-Token": token},
                    json={"interfaceAttachment": {"port_id": port_novo}},
                    timeout=45, verify=False,
                )
                if r.status_code != 200:
                    self._desanexar_interface(conta_nome, server_id, port_novo)
                    continue
                ip_novo = self._esperar_port_com_ip(conta_nome, port_novo, timeout_seg=60)
                if not ip_novo or not ip_publico_valido(ip_novo):
                    self._desanexar_interface(conta_nome, server_id, port_novo)
                    continue
                mac = ""
                try:
                    r = requests.get(
                        network_url + "/v2.0/ports/" + str(port_novo),
                        headers={"X-Auth-Token": token}, timeout=30, verify=False,
                    )
                    if r.status_code == 200:
                        mac = r.json().get("port", {}).get("mac_address", "")
                except Exception:
                    pass
                cidr, gw = self._obter_subnet(conta_nome, cand["id"])
                if not cidr or not gw:
                    self._desanexar_interface(conta_nome, server_id, port_novo)
                    continue
                if not self._configurar_iface_vm(ssh_prim, ip_novo, mac, cidr, gw, tbl_novo):
                    self._desanexar_interface(conta_nome, server_id, port_novo)
                    continue
                if not self._verificar_egresso(ssh_prim, ip_novo):
                    self._limpar_regras_vm(ssh_prim, ip_novo, tbl_novo)
                    self._desanexar_interface(conta_nome, server_id, port_novo)
                    continue
                self._registar_ip(estado, ip_novo, port_novo, "iface", ssh_prim, tbl_novo)
                CHECKPOINT.salvar_aracloud(GLOBAL["aracloud_contas"], list(GLOBAL["aracloud_ips_usados_hoje"]), GLOBAL.get("aracloud_data_reset"))
                dizer(" Aracloud: IP " + ip + " substituido por " + ip_novo + " em " + conta_nome)
                GLOBAL["spf_sujo"] = True
                return ip_novo
            except Exception as e:
                debug_log("rodar_ip loop: " + str(e)[:160])
                continue
        return None

    def obter_lista_workers(self):
        workers = []
        vistos = set()
        contas_dkim = GLOBAL.get("contas", [])
        dominios_dkim = list({c["domain"] for c in contas_dkim}) if contas_dkim else []
        i = 0
        for nome, estado in GLOBAL.get("aracloud_contas", {}).items():
            prim = next((x["ip"] for x in estado.get("ips_ativos", []) if x.get("tipo") == "primario"), None)
            ssh_prim = GLOBAL.get("aracloud_clients_ssh", {}).get(prim) if prim else None
            if not ssh_prim:
                continue
            for item in estado.get("ips_ativos", []):
                ip = item.get("ip")
                if not ip or ip in vistos:
                    continue
                vistos.add(ip)
                dominio = dominios_dkim[i % len(dominios_dkim)] if dominios_dkim else "fallback.local"
                conta_dkim = next((c for c in contas_dkim if c["domain"] == dominio), None)
                workers.append({
                    "worker_id": "W" + str(i + 1).zfill(2),
                    "ip": ip,
                    "domain": dominio,
                    "conta_dkim": conta_dkim,
                    "ssh_client": ssh_prim,
                    "ip_primario": prim,
                    "conta_nome": nome,
                    "idx": i,
                })
                i += 1
        return workers

# ============================================================================
# PROXY SCRIPT vp3 (CORREÇÃO V23.12)
# ============================================================================
VP_SCRIPT = r'''import socket, sys, os, threading, time, ssl
FD_IN, FD_OUT, FD_ERR = 0, 1, 2
def log(m):
    try: os.write(FD_ERR, ("[vp3] " + str(m) + "\n").encode())
    except Exception: pass
def bye(code):
    try: os._exit(code)
    except Exception: os._exit(code)

try:
    mx, porta, src = sys.argv[1], int(sys.argv[2]), sys.argv[3]
except Exception as e:
    log("args invalidos: " + str(e)); bye(2)

# CORREÇÃO V23.12: Verificar que o IP está mesmo atribuído
try:
    out = os.popen("ip addr show | grep -w inet | awk '{print $2}' | cut -d/ -f1").read()
    if src not in out:
        log("IP " + src + " NAO esta atribuido a nenhuma interface - abortando")
        bye(3)
    log("IP " + src + " confirmado nas interfaces")
except Exception as e:
    log("erro a verificar IP: " + str(e))

log("bind " + src)
try:
    sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    sock.settimeout(20)
    sock.bind((src, 0))
    log("ligado a " + mx + ":" + str(porta))
    sock.connect((mx, porta))
except Exception as e:
    log("connect falhou: " + str(e)); bye(1)

def relay(src, dst, label):
    try:
        while True:
            d = os.read(src, 4096)
            if not d: break
            dst.sendall(d)
    except Exception as e:
        log(label + " relay: " + str(e))
    finally:
        try: dst.close()
        except Exception: pass

threading.Thread(target=relay, args=(FD_IN, sock, "in"), daemon=True).start()
try:
    while True:
        d = sock.recv(4096)
        if not d: break
        os.write(FD_OUT, d)
except Exception as e:
    log("out relay: " + str(e))
bye(0)
'''

# ============================================================================
# CONEXÃO SMTP VIA ARACLOUD (CORREÇÕES V23.12)
# ============================================================================
def obter_semaforo_transport(key, limite=4):
    semaforos = GLOBAL.setdefault("transport_sems", {})
    if key not in semaforos:
        semaforos[key] = threading.Semaphore(limite)
    return semaforos[key]

# CORREÇÃO V23.12: SSLChannelWrapper reescrito com MemoryBIO
class SSLChannelWrapper:
    """Wrapper TLS para canais Paramiko usando ssl.MemoryBIO"""
    def __init__(self, canal, server_hostname=None):
        self._canal = canal
        self._server_hostname = server_hostname
        self._ctx = ssl.create_default_context()
        self._ctx.check_hostname = False
        self._ctx.verify_mode = ssl.CERT_NONE
        self._in_bio = ssl.MemoryBIO()
        self._out_bio = ssl.MemoryBIO()
        self._sslobj = self._ctx.wrap_bio(
            self._in_bio, self._out_bio,
            server_side=False,
            server_hostname=server_hostname,
        )
        self._closed = False
        self._do_handshake()

    def _do_handshake(self):
        timeout = time.time() + 20
        while time.time() < timeout:
            try:
                self._sslobj.do_handshake()
                return
            except ssl.SSLWantReadError:
                data = self._out_bio.read()
                if data:
                    self._canal.sendall(data)
                try:
                    self._canal.settimeout(max(1.0, timeout - time.time()))
                    d = self._canal.recv(4096)
                    if not d:
                        raise ssl.SSLError("EOF during handshake")
                    self._in_bio.write(d)
                except socket.timeout:
                    continue
            except ssl.SSLError as e:
                raise
        raise ssl.SSLError("Handshake timeout")

    def sendall(self, data):
        if self._closed:
            raise ssl.SSLError("closed")
        self._sslobj.write(data)
        out = self._out_bio.read()
        if out:
            self._canal.sendall(out)

    def recv(self, bufsize):
        if self._closed:
            return b""
        while True:
            try:
                data = self._sslobj.read(bufsize)
                if data:
                    return data
            except ssl.SSLWantReadError:
                pass
            out = self._out_bio.read()
            if out:
                self._canal.sendall(out)
            try:
                self._canal.settimeout(20)
                d = self._canal.recv(4096)
                if not d:
                    return b""
                self._in_bio.write(d)
            except socket.timeout:
                return b""
            except Exception:
                return b""

    def close(self):
        if self._closed:
            return
        self._closed = True
        try:
            self._sslobj.unwrap()
        except Exception:
            pass
        try:
            out = self._out_bio.read()
            if out:
                self._canal.sendall(out)
        except Exception:
            pass
        try:
            self._canal.close()
        except Exception:
            pass

    def settimeout(self, t):
        try:
            self._canal.settimeout(t)
        except Exception:
            pass

    def fileno(self):
        return -1

def abrir_canal_smtp_aracloud(ssh_client, mx_host, porta=25, timeout=None, src_ip=None):
    if ssh_client is None:
        return None
    if timeout is None:
        timeout = SSH_TUNNEL_TIMEOUT
    sem = obter_semaforo_transport(str(id(ssh_client)), limite=4)
    if not sem.acquire(timeout=20):
        return None
    try:
        transport = ssh_client.get_transport()
        if transport is None or not transport.is_active():
            sem.release()
            return None
        # CORREÇÃO V23.12: src_ip como origem do túnel
        src_addr = (src_ip, 0) if src_ip else ("127.0.0.1", 0)
        canal = transport.open_channel("direct-tcpip", (mx_host, porta), src_addr)
        canal.settimeout(timeout)
        try:
            canal._vp_sem = sem
        except Exception:
            sem.release()
        return canal
    except Exception as e:
        debug_log("abrir_canal_smtp_aracloud " + mx_host + ": " + str(e)[:160])
        sem.release()
        return None

def fechar_canal(canal):
    if canal is None:
        return
    try:
        sem = getattr(canal, "_vp_sem", None)
        canal.close()
        if sem:
            sem.release()
    except Exception:
        pass

def recv_smtp(sock, timeout=None):
    if timeout is None:
        timeout = SMTP_RECV_TIMEOUT
    buf = b""
    fim = time.time() + timeout
    while time.time() < fim:
        try:
            sock.settimeout(max(1.0, fim - time.time()))
            d = sock.recv(4096)
        except socket.timeout:
            if buf:
                break
            continue
        except Exception:
            break
        if not d:
            break
        buf += d
        if b"\r" in buf:
            break
    txt = buf.decode(errors="ignore").strip()
    return txt if txt else None

def tentar_conexao_via_aracloud(worker_ctx, mx_host, timeout, provedor):
    ip = worker_ctx.get("ip") if worker_ctx else None
    ssh_client = worker_ctx.get("ssh_client") if worker_ctx else None
    ip_prim = worker_ctx.get("ip_primario") or ip
    worker_id = worker_ctx.get("worker_id", "-") if worker_ctx else "-"

    # CORREÇÃO V23.12: Circuit breaker por MX
    with GLOBAL["mx_circuit_lock"]:
        cb = GLOBAL["mx_circuit"].get(mx_host, {})
        if cb.get("falhas", 0) >= MX_CIRCUIT_BREAKER_MAX:
            if time.time() - cb.get("desde", 0) < MX_CIRCUIT_BREAKER_COOLDOWN:
                smtp_log_raw(worker_id, ip, provedor, " ⚡ CIRCUIT BREAKER " + mx_host + " - skip")
                return None, None, None

    canal = None
    connection_method = None

    # TENTATIVA 1: Proxy vp3 na VM
    try:
        smtp_log_raw(worker_id, ip, provedor, "ARACLOUD " + str(ip) + " -> " + mx_host + ":25 (proxy vp3 bind)")
        canal = proxy_canal_smtp(ssh_client, mx_host, 25, ip, timeout, worker_id, provedor)
        if canal is None:
            with GLOBAL["stats_lock"]:
                GLOBAL["hs_fail_conn"] = GLOBAL.get("hs_fail_conn", 0) + 1
        else:
            banner = recv_smtp(canal, timeout=SMTP_BANNER_TIMEOUT)
            smtp_log_raw(worker_id, ip, provedor, " Banner(vp3): " + str(banner)[:90])
            if banner and banner.startswith("220"):
                connection_method = "vp3"
                return canal, banner, "aracloud_vp3"
            fechar_canal(canal)
            canal = None
    except Exception as e:
        smtp_log_raw(worker_id, ip, provedor, " ERRO proxy vp3 " + str(ip) + ": " + str(e)[:110])
        if canal is not None:
            fechar_canal(canal)
            canal = None

    # TENTATIVA 2: Fallback direct-tcpip COM src_ip correto
    try:
        smtp_log_raw(worker_id, ip, provedor, " ↪ FALLBACK direct-tcpip (src=" + str(ip) + ")")
        canal = abrir_canal_smtp_aracloud(ssh_client, mx_host, 25, timeout, src_ip=ip)
        if canal is None:
            with GLOBAL["stats_lock"]:
                GLOBAL["hs_fail_channel"] = GLOBAL.get("hs_fail_channel", 0) + 1
            return None, None, None
        banner = recv_smtp(canal, timeout=SMTP_BANNER_TIMEOUT)
        smtp_log_raw(worker_id, ip, provedor, " Banner(fallback): " + str(banner)[:90])
        if banner and banner.startswith("220"):
            connection_method = "fallback"
            return canal, banner, "aracloud_fallback"
        fechar_canal(canal)
        canal = None
    except Exception as e:
        smtp_log_raw(worker_id, ip, provedor, " ERRO fallback: " + str(e)[:110])
        if canal is not None:
            fechar_canal(canal)
            canal = None
        with GLOBAL["stats_lock"]:
            GLOBAL["hs_fail_conn"] = GLOBAL.get("hs_fail_conn", 0) + 1

    # CORREÇÃO V23.12: Registar falha no circuit breaker
    with GLOBAL["mx_circuit_lock"]:
        cb = GLOBAL["mx_circuit"].get(mx_host, {"falhas": 0, "desde": time.time()})
        cb["falhas"] = cb.get("falhas", 0) + 1
        if cb["falhas"] == 1:
            cb["desde"] = time.time()
        GLOBAL["mx_circuit"][mx_host] = cb

    return None, None, None

def proxy_canal_smtp(ssh_client, mx_host, porta, src_ip, timeout, worker_id="-", provedor="-"):
    if ssh_client is None:
        return None
    sem = threading.Semaphore(1)
    sem.acquire()
    chan = None
    try:
        cmd = "python3 /tmp/vp.py " + str(mx_host) + " " + str(porta) + " " + str(src_ip)
        transport = ssh_client.get_transport()
        if transport is None or not transport.is_active():
            sem.release()
            return None
        chan = transport.open_session()
        chan.settimeout(timeout)
        chan.exec_command(cmd)
        time.sleep(0.5)
        if chan.exit_status_ready():
            code = chan.recv_exit_status()
            smtp_log_raw(worker_id, src_ip, provedor, " ❌ PROXY vp3 morreu (exit " + str(code) + ")")
            sem.release()
            return None
        try:
            chan._vp_sem = sem
        except Exception:
            sem.release()
        return chan
    except Exception as e:
        debug_log("proxy_canal_smtp " + str(mx_host) + ": " + str(e)[:160])
        if chan is not None:
            try:
                chan.close()
            except Exception:
                pass
        sem.release()
        return None

def fazer_starttls(sock, mx_host, worker_id="-", ip="-", provedor="-"):
    """Faz STARTTLS no socket/canal existente"""
    try:
        sock.sendall(b"STARTTLS\r\n")
        resp = recv_smtp(sock, timeout=15)
        smtp_log_raw(worker_id, ip, provedor, " <- STARTTLS: " + str(resp)[:80])
        if not resp or not resp.startswith("220"):
            return None
        # CORREÇÃO V23.12: Detectar tipo de socket
        if hasattr(sock, "_canal") or type(sock).__name__ == "Channel":
            wrapped = SSLChannelWrapper(sock, server_hostname=mx_host)
        else:
            ctx = ssl.create_default_context()
            ctx.check_hostname = False
            ctx.verify_mode = ssl.CERT_NONE
            wrapped = ctx.wrap_socket(sock, server_hostname=mx_host)
        with GLOBAL["stats_lock"]:
            GLOBAL["hs_ok"] = GLOBAL.get("hs_ok", 0) + 1
        return wrapped
    except Exception as e:
        smtp_log_raw(worker_id, ip, provedor, " ❌ TLS handshake falhou: " + str(e)[:120])
        with GLOBAL["stats_lock"]:
            GLOBAL["hs_fail_tls_required"] = GLOBAL.get("hs_fail_tls_required", 0) + 1
        return None

def ehlo_host_valido(conta, mx_host):
    base = conta.get("base", "")
    domain = conta.get("domain", "")
    if base and domain:
        return base + "." + domain
    return "mail.local"

# ============================================================================
# FASE 3: DNS COMPLETO
# ============================================================================
def montar_spf_records(ips):
    if not ips:
        return ['"v=spf1 ~all"']
    spf_parts = ["v=spf1"]
    for ip in ips:
        spf_parts.append("ip4:" + str(ip))
    spf_parts.append("~all")
    full_spf = " ".join(spf_parts)
    # CORREÇÃO V23.11 mantida: deSEC faz chunking automático
    return [full_spf]

def obter_ips_para_spf():
    ips = set()
    with GLOBAL.get("ips_lock", threading.Lock()):
        for ip in GLOBAL.get("aracloud_ips_ativos", []):
            if ip and ip_publico_valido(ip):
                ips.add(ip)
    return [i for i in ips if i][:MAX_SPF_IPS]

def gerar_chave_dkim_em_memoria():
    """Gera chave DKIM RSA 1024 em memória"""
    try:
        from cryptography.hazmat.primitives.asymmetric import rsa
        from cryptography.hazmat.primitives import serialization
        from cryptography.hazmat.backends import default_backend
        private_key = rsa.generate_private_key(
            public_exponent=65537, key_size=1024, backend=default_backend(),
        )
        priv_pem = private_key.private_bytes(
            encoding=serialization.Encoding.PEM,
            format=serialization.PrivateFormat.TraditionalOpenSSL,
            encryption_algorithm=serialization.NoEncryption(),
        ).decode()
        pub_der = private_key.public_key().public_bytes(
            encoding=serialization.Encoding.DER,
            format=serialization.PublicFormat.SubjectPublicKeyInfo,
        )
        import base64
        pub_b64 = base64.b64encode(pub_der).decode()
        pub_txt = "v=DKIM1; k=rsa; p=" + pub_b64
        return priv_pem, pub_txt
    except Exception as e:
        debug_log("gerar_chave_dkim: " + str(e))
        return None, None

def construir_rrsets_completos(contas_do_dominio, spf_records, ip_aracloud=None):
    rrsets = []
    dmarc_record = "v=DMARC1; p=none; sp=none;"
    ip_alvo = ip_aracloud or (obter_ips_para_spf() or ["127.0.0.1"])[0]
    for c in contas_do_dominio:
        base = c["base"]
        domain = c["domain"]
        selector = c["selector"]
        subname = base if base else ""
        dmarc_subname = "_dmarc." + subname if subname else "_dmarc"
        mx_target = (base + "." + domain + ".") if base else (domain + ".")
        # CORREÇÃO V23.11: DKIM dinâmico
        priv, pub_txt = gerar_chave_dkim_em_memoria()
        if not priv:
            pub_txt = c.get("public_key_txt", "") or "v=DKIM1; k=rsa; p="
        dkim_subname = selector + "._domainkey"
        if subname:
            dkim_subname = dkim_subname + "." + subname
        rrsets.append({"subname": dkim_subname, "type": "TXT", "ttl": DESEC_TTL, "records": [pub_txt]})
        rrsets.append({"subname": "._domainkey." + subname if subname else "._domainkey", "type": "TXT", "ttl": DESEC_TTL, "records": [pub_txt]})
        rrsets.append({"subname": subname, "type": "TXT", "ttl": DESEC_TTL, "records": spf_records})
        rrsets.append({"subname": dmarc_subname, "type": "TXT", "ttl": DESEC_TTL, "records": [dmarc_record]})
        rrsets.append({"subname": subname, "type": "A", "ttl": DESEC_TTL, "records": [ip_alvo]})
        if subname:
            rrsets.append({"subname": "*." + subname, "type": "A", "ttl": DESEC_TTL, "records": [ip_alvo]})
        else:
            rrsets.append({"subname": "*", "type": "A", "ttl": DESEC_TTL, "records": [ip_alvo]})
        rrsets.append({"subname": subname, "type": "MX", "ttl": DESEC_TTL, "records": ["10 " + mx_target]})
    return rrsets

def atualizar_dominio_completo(domain, contas_dom, spf_records, ip_aracloud=None):
    tok = token_para_dominio(domain)
    if not tok:
        dizer(" AVISO: Token nao encontrado para " + domain)
        return domain, 0, 0
    rrsets = construir_rrsets_completos(contas_dom, spf_records, ip_aracloud)
    total_rrsets = len(rrsets)
    if total_rrsets == 0:
        return domain, 0, 0
    ok_count = 0
    url = "https://desec.io/api/v1/domains/" + domain + "/rrsets/"
    headers = {"Authorization": "Token " + tok, "Content-Type": "application/json"}
    dizer(" BULK PUT " + str(total_rrsets) + " rrsets para " + domain + "...")
    for i in range(0, total_rrsets, DESEC_CHUNK):
        if GLOBAL.get("emergency_stop"):
            break
        chunk = rrsets[i:i + DESEC_CHUNK]
        ok, status = desec_put_com_retry(url, headers, chunk, domain)
        if ok:
            ok_count += len(chunk)
            dizer(" Chunk " + str(i // DESEC_CHUNK + 1) + " OK (" + str(status) + ")")
        else:
            dizer(" Chunk " + str(i // DESEC_CHUNK + 1) + " FALHOU: " + str(status)[:100])
        time.sleep(1.0)
    return domain, ok_count, total_rrsets

def fase3_dns_completo(contas):
    definir_fase("FASE 3 - DNS completo BULK (SPF+DKIM+DMARC+A+WX+MX)")
    domain_ip_map = {}
    for w in GLOBAL.get("workers", []):
        if w.get("domain") and w.get("ip"):
            domain_ip_map[w["domain"]] = w["ip"]
    ips_spf = obter_ips_para_spf()
    spf_records = montar_spf_records(ips_spf)
    dizer(" SPF com " + str(len(ips_spf)) + " IPs Aracloud (string única, chunking pelo deSEC)")
    por_dom = defaultdict(list)
    for c in contas:
        por_dom[c["domain"]].append(c)
    total_bases = sum(len(v) for v in por_dom.values())
    GLOBAL["dns_total"] = total_bases
    dizer(" Dominios: " + str(len(por_dom)) + " | bases: " + str(total_bases))
    ok_bases = 0
    falhados = 0
    for idx, domain in enumerate(sorted(por_dom.keys()), 1):
        if GLOBAL.get("emergency_stop"):
            break
        contas_dom = por_dom[domain]
        dizer(" [" + str(idx) + "/" + str(len(por_dom)) + "] " + domain + " (" + str(len(contas_dom)) + " contas)...")
        dom, ok, total = atualizar_dominio_completo(domain, contas_dom, spf_records, domain_ip_map.get(domain))
        bases_sucesso = (ok // 6) if ok > 0 else 0
        ok_bases += bases_sucesso
        if ok == 0:
            falhados += 1
            dizer(" FALHOU (" + str(ok) + "/" + str(total) + " rrsets)")
        else:
            dizer(" OK (" + str(ok) + "/" + str(total) + " rrsets, " + str(bases_sucesso) + " bases)")
    GLOBAL["dns_updated"] = ok_bases
    time.sleep(2.0)
    GLOBAL["ultimo_refresh_spf"] = time.time()
    GLOBAL["spf_sujo"] = False
    CHECKPOINT.salvar_desec(sorted(por_dom.keys()), hashlib.md5("".join(spf_records).encode()).hexdigest())
    marcar_fase("FASE3_DNS", ok_bases > 0, str(ok_bases) + "/" + str(total_bases) + " bases OK")
    return ok_bases > 0

def fase4_esperar_propagacao():
    definir_fase("FASE 4 - Esperar propagacao DNS (60s)")
    time.sleep(60)
    marcar_fase("FASE4_PROPAGACAO", True, "propagacao aguardada")

def verificar_propagacao_amostra(contas, ip_ref=None):
    dizer(" Verificacao de propagacao (amostra de 5)")
    ips_spf = obter_ips_para_spf()
    if not contas:
        marcar_fase("FASE4_PROPAGACAO", True, "sem contas para amostrar")
        return True
    amostra = random.sample(contas, min(5, len(contas)))
    ok = 0
    res = dns.resolver.Resolver()
    res.nameservers = ["8.8.8.8", "1.1.1.1"]
    res.timeout = 8
    res.lifetime = 10
    for c in amostra:
        fqdn = c['base'] + "." + c['domain']
        try:
            answers = res.resolve(fqdn, "TXT")
            for rdata in answers:
                txt = b"".join(rdata.strings).decode(errors="ignore")
                if "v=spf1" in txt:
                    for ip in ips_spf[:8]:
                        if ip in txt:
                            ok += 1
                            break
                    break
        except Exception:
            pass
    dizer(" Propagacao: " + str(ok) + "/" + str(len(amostra)) + " OK")
    return ok > 0

def refresh_spf_bulk(motivo="manual"):
    dizer(" Refresh SPF (" + motivo + ")")
    contas = GLOBAL.get("contas", [])
    if not contas:
        return
    ips_spf = obter_ips_para_spf()
    spf_records = montar_spf_records(ips_spf)
    por_dom = defaultdict(list)
    for c in contas:
        por_dom[c["domain"]].append(c)
    for domain in por_dom.keys():
        tok = token_para_dominio(domain)
        if not tok:
            continue
        url = "https://desec.io/api/v1/domains/" + domain + "/rrsets/..TXT/"
        headers = {"Authorization": "Token " + tok, "Content-Type": "application/json"}
        for base_conta in por_dom[domain]:
            subname = base_conta["base"]
            rrset_url = "https://desec.io/api/v1/domains/" + domain + "/rrsets/" + (subname + "/" if subname else "./") + "..TXT/"
            payload = {"ttl": DESEC_TTL, "records": spf_records}
            try:
                desec_put_com_retry(rrset_url, headers, payload, domain)
            except Exception:
                pass
    GLOBAL["ultimo_refresh_spf"] = time.time()
    GLOBAL["spf_sujo"] = False

# ============================================================================
# FASE 5: AGUARDAR IPs
# ============================================================================
def aguardar_ips_aracloud(minimo, timeout_seg=300):
    definir_fase("FASE 5 - Aguardar IPs Aracloud minimo (" + str(minimo) + ")")
    inicio = time.time()
    while time.time() - inicio < timeout_seg:
        if GLOBAL.get("emergency_stop"):
            return False
        n = len(GLOBAL.get("aracloud_ips_ativos", []))
        if n >= minimo:
            dizer(" IPs Aracloud prontos: " + str(n))
            return True
        dizer(" IPs Aracloud " + str(n) + "/" + str(minimo) + " - a aguardar... (" + "{:.0f}".format(time.time() - inicio) + "s)")
        time.sleep(20)
    n = len(GLOBAL.get("aracloud_ips_ativos", []))
    dizer(" AVISO: timeout a aguardar IPs Aracloud (tem " + str(n) + ").")
    return n > 0

# ============================================================================
# FASE 5.5: SMOKE TEST
# ============================================================================
def fase55_smoke_test(workers):
    definir_fase("FASE 5.5 - Smoke test EHLO por IP")
    if len(GLOBAL.get("aracloud_ips_ativos", [])) == 0 and not fase_ja_completa("FASE25_ARACLOUD"):
        dizer(" FASE 5 SALTADA (fail-fast): FASE25 falhou com 0 IPs")
        marcar_fase("FASE55_SMOKE", False, "sem IPs Aracloud")
        return False
    aguardar_ips_aracloud(4, timeout_seg=ESPERA_POOL_ANTES_ENVIO)
    if GLOBAL.get("emergency_stop"):
        return False
    if not workers:
        workers = AracloudManager().obter_lista_workers() if ARACLOUD_MGR_SINGLETON else []
    n_total = len(workers)
    n_ok = 0
    results = []
    dizer(" Smoke test em " + str(n_total) + " workers")
    for w in workers[:16]:
        if GLOBAL.get("emergency_stop"):
            break
        ip = w.get("ip")
        ssh = w.get("ssh_client")
        conta_dkim = w.get("conta_dkim") or {"base": "test", "domain": "test.local"}
        worker_id = w.get("worker_id", "-")
        mx_host = "mx.google.com"
        try:
            sock, banner, status = tentar_conexao_via_aracloud(w, mx_host, 20, "smoke")
            if sock is None:
                results.append({"worker": worker_id, "ip": ip, "ok": False, "motivo": "sem conexao"})
                continue
            ehlo = ehlo_host_valido(conta_dkim, mx_host)
            sock.sendall(("EHLO " + ehlo + "\r\n").encode())
            resp = recv_smtp(sock, timeout=SMTP_EHLO_TIMEOUT)
            fechar_canal(sock)
            if resp and "250" in resp:
                n_ok += 1
                results.append({
                    "worker": worker_id, "ip": ip, "ok": True,
                    "motivo": "EHLO 250 OK",
                    "transcript": ["via=" + str(status), "EHLO " + ehlo + " -> " + str(resp)[:200]],
                })
            else:
                results.append({"worker": worker_id, "ip": ip, "ok": False, "motivo": "EHLO falhou: " + str(resp)[:100]})
        except Exception as e:
            results.append({"worker": worker_id, "ip": ip, "ok": False, "motivo": str(e)[:120]})
    GLOBAL["smoke_results"] = results
    dizer(" Smoke test: " + str(n_ok) + "/" + str(n_total) + " OK")
    if n_ok == 0:
        dizer(" 🚨 NENHUM IP CONSEGUIU FAZER EHLO. O envio massivo vai produzir 0 emails.")
        dizer(" 🚨 Causas provaveis:")
        dizer(" 1) O proxy /tmp/vp.py na VM ainda e a versao VELHA.")
        dizer(" 2) Porta 25 de saida bloqueada na Aracloud/ServerMania.")
        dizer(" 3) IP em blacklist.")
    marcar_fase("FASE55_SMOKE", n_ok > 0, str(n_ok) + "/" + str(n_total) + " IPs OK")
    # CORREÇÃO V23.12: Se 0 IPs passam, retornar False para bloquear Fase 6
    return n_ok > 0

# ============================================================================
# RATE CONTROLLER
# ============================================================================
class RateController:
    def __init__(self):
        self.lock = threading.Lock()
        self.stats = {}

    def _get_identity_stats(self, identity_id):
        with self.lock:
            if identity_id not in self.stats:
                self.stats[identity_id] = {
                    "aceites": 0, "rejeitados": 0, "erros_consecutivos": 0,
                    "rate_current": float(RATE_BASELINE_EMAILS_MIN),
                    "ultima_acao": time.time(),
                    "throttled_ate": 0, "greylist_ate": 0,
                    "provedor_stats": {},
                }
            return self.stats[identity_id]

    def pode_enviar(self, identity_id, provedor):
        stats = self._get_identity_stats(identity_id)
        agora = time.time()
        if stats["throttled_ate"] > agora:
            return False, stats["throttled_ate"] - agora
        prov_stats = stats["provedor_stats"].get(provedor, {})
        if prov_stats.get("throttled_ate", 0) > agora:
            return False, prov_stats["throttled_ate"] - agora
        rate = max(stats["rate_current"], RATE_MINIMO)
        intervalo_minimo = 60.0 / rate
        tempo_desde_ultima = agora - stats["ultima_acao"]
        if tempo_desde_ultima < intervalo_minimo:
            return False, intervalo_minimo - tempo_desde_ultima
        return True, 0

    def registar_sucesso(self, identity_id, provedor):
        stats = self._get_identity_stats(identity_id)
        with self.lock:
            stats["aceites"] += 1
            stats["erros_consecutivos"] = 0
            stats["ultima_acao"] = time.time()
            stats["rate_current"] = min(
                RATE_BASELINE_EMAILS_MIN * 2,
                stats["rate_current"] * (1.0 + RATE_RECUPERACAO_POR_SUCESSO),
            )
            if provedor in stats["provedor_stats"]:
                stats["provedor_stats"][provedor]["erros_consecutivos"] = 0

    def registar_erro_temporario(self, identity_id, provedor, smtp_code):
        stats = self._get_identity_stats(identity_id)
        with self.lock:
            stats["erros_consecutivos"] += 1
            stats["ultima_acao"] = time.time()
            stats["rate_current"] = max(
                RATE_MINIMO,
                stats["rate_current"] * (1.0 - RATE_REDUCAO_POR_ERRO),
            )
            if provedor not in stats["provedor_stats"]:
                stats["provedor_stats"][provedor] = {"erros_consecutivos": 0, "ultimo_erro": 0}
            stats["provedor_stats"][provedor]["erros_consecutivos"] += 1
            stats["provedor_stats"][provedor]["ultimo_erro"] = time.time()
            prov_errors = stats["provedor_stats"][provedor]["erros_consecutivos"]
            if prov_errors >= 5:
                throttle_dur = min(60 * prov_errors, 600)
                stats["provedor_stats"][provedor]["throttled_ate"] = time.time() + throttle_dur

    def registar_erro_permanente(self, identity_id, provedor, smtp_code):
        stats = self._get_identity_stats(identity_id)
        with self.lock:
            stats["rejeitados"] += 1
            stats["ultima_acao"] = time.time()
            stats["rate_current"] = max(RATE_MINIMO, stats["rate_current"] * 0.7)

    def registar_throttle(self, identity_id, provedor, duracao_segundos):
        stats = self._get_identity_stats(identity_id)
        with self.lock:
            stats["throttled_ate"] = time.time() + duracao_segundos

RATE_CTRL = RateController()

# ============================================================================
# CLASSIFICAÇÃO DE ERROS SMTP
# ============================================================================
def classificar_resposta_smtp(code, message):
    if code is None:
        return "DESCONHECIDA", "Sem resposta"
    msg_low = (message or "").lower()
    if 200 <= code < 300:
        return "SUCESSO", "OK"
    if 400 <= code < 500:
        throttle_keywords = [
            "too many", "rate limit", "try again later", "temporarily",
            "throttl", "limit exceeded", "too fast", "slow down",
            "please wait", "retry later", "greylist",
            "temporarily rejected", "please try again", "quota exceeded",
            "connection limit", "message limit", "recipient limit",
        ]
        if any(kw in msg_low for kw in throttle_keywords):
            return "THROTTLE", "Throttling detected"
        return "TEMPORARIA", "Falha temporaria"
    if 500 <= code < 600:
        if any(kw in msg_low for kw in [
            "user unknown", "no such user", "does not exist",
            "invalid recipient", "mailbox not found",
            "unknown user", "recipient rejected",
        ]):
            return "USER_UNKNOWN", "Destinatario inexistente"
        if any(kw in msg_low for kw in [
            "spam", "blocked", "blacklist", "rbl",
            "rejected for policy", "not allowed", "reputation",
        ]):
            return "REPUTACAO", "Problema de reputacao/politica"
        if any(kw in msg_low for kw in ["invalid message", "malformed", "syntax"]):
            return "INVALIDA", "Mensagem invalida"
        return "PERMANENTE", "Rejeicao permanente generica"
    return "DESCONHECIDA", "Codigo " + str(code)

def obter_batch_size(prov):
    return GLOBAL.get("rate_limits_aprendidos", {}).get(prov, RCPT_LIMITS.get(prov, RCPT_DEFAULT))

# ============================================================================
# MUTAÇÃO ABRACADABRA
# ============================================================================
def aplicar_mutacao_abracadabra(html_base, conta, recipients, subject=""):
    if isinstance(recipients, str):
        recipients = [recipients]
    recipient = recipients[0] if recipients else "x@x.com"
    h = html_base
    rid = "<!-- m-" + str(random.randint(100000, 999999)) + "-" + str(int(time.time() * 1000) % 100000) + " -->"
    if "<body" in h:
        h = h.replace("<body", "<body\n" + rid + "\n", 1)
    def substituir_href(match):
        url_original = match.group(2)
        try:
            url_mutada = mutar_url(url_original, recipient, conta.get("identity_id", ""))
        except Exception:
            url_mutada = url_original
        return match.group(1) + url_mutada + match.group(3)
    h = re.sub(r'(href=["\'])([^"\']+)(["\'])', substituir_href, h)
    comentario_extra = "<!-- " + hashlib.md5((recipient + str(time.time())).encode()).hexdigest()[:12] + " -->"
    if "</body>" in h:
        h = h.replace("</body>", comentario_extra + "\n</body>", 1)
    return h.encode("utf-8")

def mutar_url(url, email_recipient, identity_id):
    try:
        if not url or not url.startswith("http"):
            return url
        parsed = urlparse(url)
        seed = email_recipient + "|" + identity_id + "|" + str(int(time.time() * 1000) % 999999)
        hash_val = hashlib.sha256(seed.encode()).hexdigest()[:16]
        fragment_novo = "u=" + hash_val
        parsed_novo = parsed._replace(fragment=fragment_novo)
        return urlunparse(parsed_novo)
    except Exception:
        return url

# ============================================================================
# REGISTO DE ACEITES / REJEIÇÕES
# ============================================================================
def registrar_aceite(email, provedor, conta_id, mx_host):
    try:
        email_lower = email.lower()
        with GLOBAL["aceites_lock"]:
            if email_lower in GLOBAL["aceites_emails"]:
                return True
            GLOBAL["aceites_emails"].add(email_lower)
        with ACEITES_FILE_LOCK:
            file_exists = os.path.exists(SAIDA_ACEITES)
            with open(SAIDA_ACEITES, "a", encoding="utf-8", newline="") as f:
                writer = csv.writer(f)
                if not file_exists:
                    writer.writerow(["email", "provedor", "conta_id", "mx_host", "timestamp"])
                writer.writerow([email_lower, provedor, conta_id, mx_host, datetime.now().isoformat()])
        return True
    except Exception as e:
        debug_log("registrar_aceite: " + str(e))
        return False

def registrar_rejeicao(email, provedor, smtp_code, smtp_message):
    try:
        with REJEICOES_FILE_LOCK:
            file_exists = os.path.exists(SAIDA_REJEICOES)
            with open(SAIDA_REJEICOES, "a", encoding="utf-8", newline="") as f:
                writer = csv.writer(f)
                if not file_exists:
                    writer.writerow(["email", "provedor", "smtp_code", "smtp_message", "timestamp"])
                writer.writerow([email, provedor, smtp_code, smtp_message, datetime.now().isoformat()])
    except Exception as e:
        debug_log("registrar_rejeicao: " + str(e))

def registrar_user_unknown(email, provedor):
    try:
        email_lower = email.lower()
        with GLOBAL["user_unknowns_lock"]:
            if email_lower in GLOBAL["user_unknowns"]:
                return
            GLOBAL["user_unknowns"].add(email_lower)
        with UNKNOWN_FILE_LOCK:
            file_exists = os.path.exists(UNKNOWN_FILE_LOCAL)
            with open(UNKNOWN_FILE_LOCAL, "a", encoding="utf-8", newline="") as f:
                writer = csv.writer(f)
                if not file_exists:
                    writer.writerow(["email", "provedor", "timestamp"])
                writer.writerow([email_lower, provedor, datetime.now().isoformat()])
    except Exception as e:
        debug_log("registrar_user_unknown: " + str(e))

# ============================================================================
# GREYLIST
# ============================================================================
def adicionar_greylist(email, provedor, delay):
    with GLOBAL["greylist_lock"]:
        key = provedor
        if key not in GLOBAL["greylist_queue"]:
            GLOBAL["greylist_queue"][key] = []
        GLOBAL["greylist_queue"][key].append({
            "email": email, "provedor": provedor,
            "ready_at": time.time() + delay,
            "tentativas": 0,
        })

def obter_greylist_prontos(provedor, max_items=200):
    with GLOBAL["greylist_lock"]:
        fila = GLOBAL["greylist_queue"].get(provedor, [])
        agora = time.time()
        prontos = [x for x in fila if x["ready_at"] <= agora]
        restantes = [x for x in fila if x["ready_at"] > agora]
        GLOBAL["greylist_queue"][provedor] = restantes
        return prontos[:max_items]

# ============================================================================
# ENVIO PARA PROVEDOR
# ============================================================================
def agregar_por_provedor(prov, res):
    campos = ("aceites", "tentados", "rejeitados", "erros", "user_unknown", "via_aracloud", "smtp_4xx", "smtp_5xx", "smtp_retries")
    with GLOBAL["por_provedor_lock"]:
        atual = GLOBAL["por_provedor"].get(prov)
        if not isinstance(atual, dict):
            atual = {"provedor": prov}
        for c in campos:
            atual[c] = 0
        for c in campos:
            atual[c] = int(atual.get(c, 0)) + int(res.get(c, 0))
        if res.get("concluido"):
            atual["concluido"] = True
        GLOBAL["por_provedor"][prov] = atual
    return dict(atual)

def obter_socket_para_mx(mx_list, prov, worker_ctx):
    # CORREÇÃO V23.12: Circuit breaker aplicado
    for mx_host in mx_list:
        with GLOBAL["mx_circuit_lock"]:
            cb = GLOBAL["mx_circuit"].get(mx_host, {})
            if cb.get("falhas", 0) >= MX_CIRCUIT_BREAKER_MAX:
                if time.time() - cb.get("desde", 0) < MX_CIRCUIT_BREAKER_COOLDOWN:
                    continue
        if GLOBAL.get("emergency_stop"):
            break
        sock, banner, status = tentar_conexao_via_aracloud(worker_ctx, mx_host, 20, prov)
        if sock is not None:
            return sock, mx_host, status
    return None, None, None

def enviar_para_provedor(task):
    if len(task) == 5:
        prov, mx_list, contas_pool, html_base, worker_ctx = task
    else:
        prov, mx_list, contas_pool, html_base = task
        worker_ctx = None
    worker_id = worker_ctx.get("worker_id", "-") if worker_ctx else "-"
    worker_ip = worker_ctx.get("ip", "-") if worker_ctx else "-"
    path = os.path.join(DIR_EMAILS, prov + ".txt")
    res = {
        "provedor": prov, "aceites": 0, "tentados": 0, "rejeitados": 0,
        "erros": 0, "user_unknown": 0, "via_aracloud": 0,
        "smtp_4xx": 0, "smtp_5xx": 0, "smtp_retries": 0,
    }
    if not os.path.exists(path) or os.path.getsize(path) == 0 or not contas_pool:
        if not os.path.exists(path) or os.path.getsize(path) == 0:
            GLOBAL["por_provedor"][prov] = res
        return res
    if not contas_pool:
        GLOBAL["por_provedor"][prov] = res
        return res

    cp_info = CHECKPOINT.obter_provedor_index(prov)
    offset_inicial = 0
    aceites_iniciais = 0
    if cp_info:
        offset_inicial = cp_info.get("offset", 0)
        aceites_iniciais = cp_info.get("aceites", 0)
    res["aceites"] = aceites_iniciais
    dizer(" CHECKPOINT " + prov + ": offset=" + str(offset_inicial) + " aceites=" + str(aceites_iniciais))

    rcpt_limit = obter_batch_size(prov)
    smtp_log_raw(worker_id, worker_ip, prov, "=== INICIO ENVIO: " + prov + " | offset=" + str(offset_inicial) + " | batch=" + str(rcpt_limit) + " ===")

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

    conta_idx = random.randint(0, max(0, len(contas_pool) - 1))
    meta_janela = max(50, META_ACEITES_POR_PROVEDOR // max(1, len(GLOBAL.get("workers", [1]))))

    try:
        while res["aceites"] < meta_janela and not GLOBAL.get("emergency_stop"):
            if check_stop_file():
                break
            if worker_ctx:
                with GLOBAL["orcamento_lock"]:
                    orc_ip = GLOBAL["orcamento_por_ip"].get(worker_ip, {})
                    if orc_ip.get(prov, 0) >= IP_BUDGET_POR_PROVEDOR:
                        smtp_log_raw(worker_id, worker_ip, prov, "ORCAMENTO ESGOTADO (" + str(IP_BUDGET_POR_PROVEDOR) + ")")
                        return res

            # CORREÇÃO V23.12: Greylist + fila
            janela = []
            for _ in range(rcpt_limit * 2):
                linha = fh.readline()
                if not linha:
                    break
                linhas_consumidas += 1
                em = linha.strip()
                if not em or "@" not in em:
                    continue
                if em.lower() in GLOBAL.get("user_unknowns", set()):
                    continue
                janela.append(em)
                if len(janela) >= rcpt_limit:
                    break

            for g_item in obter_greylist_prontos(prov, max_items=200):
                if g_item["email"] not in janela:
                    janela.append(g_item["email"])
            if not janela:
                break

            random.shuffle(janela)
            fila = deque(janela)

            while fila and res["aceites"] < meta_janela and not GLOBAL.get("emergency_stop"):
                if check_stop_file():
                    break
                if len(GLOBAL.get("aracloud_ips_ativos", [])) == 0:
                    aguardar_ips_aracloud(1, timeout_seg=120)

                sock, mx_host, via = obter_socket_para_mx(mx_list, prov, worker_ctx)
                if sock is None:
                    res["erros"] += 1
                    with GLOBAL["stats_lock"]:
                        GLOBAL["smtp_erros"] += 1
                    time.sleep(1.0)
                    continue

                try:
                    conta = contas_pool[conta_idx % len(contas_pool)]
                    conta_idx += 1

                    # EHLO
                    ehlo = ehlo_host_valido(conta, mx_host)
                    sock.sendall(("EHLO " + ehlo + "\r\n").encode())
                    ehlo_resp = recv_smtp(sock, timeout=SMTP_EHLO_TIMEOUT)
                    smtp_log_raw(worker_id, worker_ip, prov, " <- EHLO (" + str(SMTP_EHLO_TIMEOUT) + "s): " + str(ehlo_resp)[:120])

                    if not ehlo_resp or not ehlo_resp.startswith("250"):
                        fechar_canal(sock)
                        res["erros"] += 1
                        with GLOBAL["stats_lock"]:
                            GLOBAL["smtp_erros"] += 1
                        continue

                    # STARTTLS se suportado
                    if "STARTTLS" in (ehlo_resp or "").upper():
                        wrapped = fazer_starttls(sock, mx_host, worker_id, worker_ip, prov)
                        if wrapped is None:
                            fechar_canal(sock)
                            res["erros"] += 1
                            continue
                        sock = wrapped
                        # Re-EHLO após STARTTLS
                        sock.sendall(("EHLO " + ehlo + "\r\n").encode())
                        recv_smtp(sock, timeout=SMTP_EHLO_TIMEOUT)

                    # MAIL FROM
                    mail_from = conta.get("sender_email", "")
                    sock.sendall(("MAIL FROM:<" + mail_from + ">\r\n").encode())
                    mf_resp = recv_smtp(sock, timeout=SMTP_RCPT_TIMEOUT)
                    smtp_log_raw(worker_id, worker_ip, prov, " <- MAIL FROM: " + str(mf_resp)[:80])
                    if not mf_resp or not mf_resp.startswith("250"):
                        fechar_canal(sock)
                        res["erros"] += 1
                        continue

                    # RCPT TO em batch
                    aceitos = []
                    rcpt_erro_fatal = False
                    while fila and len(aceitos) < rcpt_limit:
                        em = fila.popleft()
                        res["tentados"] += 1
                        with GLOBAL["stats_lock"]:
                            GLOBAL["smtp_tentativas"] += 1
                        sock.sendall(("RCPT TO:<" + em + ">\r\n").encode())
                        rcpt_resp = recv_smtp(sock, timeout=SMTP_RCPT_TIMEOUT)
                        smtp_log_raw(worker_id, worker_ip, prov, " <- RCPT " + em + ": " + str(rcpt_resp)[:80])
                        code = None
                        msg = ""
                        if rcpt_resp:
                            try:
                                code = int(rcpt_resp.split()[0])
                                msg = rcpt_resp
                            except Exception:
                                pass
                        classe, detalhe = classificar_resposta_smtp(code, msg)
                        if classe == "SUCESSO":
                            aceitos.append(em)
                            RATE_CTRL.registar_sucesso(conta.get("identity_id", ""), prov)
                        elif classe == "USER_UNKNOWN":
                            registrar_user_unknown(em, prov)
                            res["user_unknown"] += 1
                            with GLOBAL["stats_lock"]:
                                GLOBAL["smtp_user_unknown"] += 1
                            RATE_CTRL.registar_erro_permanente(conta.get("identity_id", ""), prov, code)
                        elif classe == "THROTTLE":
                            smtp_log(" THROTTLE DETECTADO - a pausar " + prov)
                            RATE_CTRL.registar_throttle(conta.get("identity_id", ""), prov, 60)
                            rcpt_erro_fatal = True
                            break
                        elif classe == "TEMPORARIA":
                            if code == 452 or code == 451:
                                adicionar_greylist(em, prov, GREYLIST_DELAY_1)
                                res["smtp_retries"] += 1
                                with GLOBAL["stats_lock"]:
                                    GLOBAL["smtp_retries"] += 1
                            RATE_CTRL.registar_erro_temporario(conta.get("identity_id", ""), prov, code)
                        elif classe in ("PERMANENTE", "REPUTACAO"):
                            res["rejeitados"] += 1
                            with GLOBAL["stats_lock"]:
                                GLOBAL["smtp_rejeitados"] += 1
                                GLOBAL["smtp_5xx"] += 1
                            RATE_CTRL.registar_erro_permanente(conta.get("identity_id", ""), prov, code)
                            registrar_rejeicao(em, prov, code, msg)
                        else:
                            res["erros"] += 1
                            with GLOBAL["stats_lock"]:
                                GLOBAL["smtp_erros"] += 1
                        time.sleep(DELAY_ENTRE_RCPT)

                    if not aceitos:
                        try:
                            sock.sendall(b"RSET\r\n")
                            recv_smtp(sock, timeout=5)
                        except Exception:
                            pass
                        try:
                            sock.sendall(b"QUIT\r\n")
                        except Exception:
                            pass
                        fechar_canal(sock)
                        continue

                    # DATA
                    try:
                        sock.sendall(b"DATA\r\n")
                        data_resp = recv_smtp(sock, timeout=SMTP_RCPT_TIMEOUT)
                        if not data_resp or not data_resp.startswith("354"):
                            smtp_log_raw(worker_id, worker_ip, prov, " DATA erro: " + str(data_resp)[:140])
                            fechar_canal(sock)
                            res["erros"] += len(aceitos)
                            with GLOBAL["stats_lock"]:
                                GLOBAL["smtp_erros"] += len(aceitos)
                            fila.extendleft(reversed(aceitos))
                            continue
                        payload = aplicar_mutacao_abracadabra(html_base, conta, aceitos)
                        if not payload.endswith(b"\r\n"):
                            payload += b"\r\n"
                        payload = payload.replace(b"\r.", b"\r..")
                        sock.sendall(payload)
                        sock.sendall(b"\r\n.\r\n")
                        smtp_log_raw(worker_id, worker_ip, prov, " -> PAYLOAD (" + str(len(aceitos)) + " RCPTs, " + str(len(payload)) + " bytes)")
                        fr = recv_smtp(sock, timeout=SMTP_DATA_TIMEOUT)
                        smtp_log_raw(worker_id, worker_ip, prov, " <- FINAL: " + str(fr)[:160])
                        if fr and fr.startswith("250"):
                            res["aceites"] += len(aceitos)
                            res["via_aracloud"] += len(aceitos)
                            with GLOBAL["stats_lock"]:
                                GLOBAL["smtp_aceites"] += len(aceitos)
                                GLOBAL["smtp_via_aracloud"] = GLOBAL.get("smtp_via_aracloud", 0) + len(aceitos)
                            if worker_ctx:
                                with GLOBAL["orcamento_lock"]:
                                    GLOBAL["orcamento_por_ip"].setdefault(worker_ip, {})
                                    GLOBAL["orcamento_por_ip"][worker_ip][prov] = GLOBAL["orcamento_por_ip"][worker_ip].get(prov, 0) + len(aceitos)
                            for em_aceite in aceitos:
                                registrar_aceite(em_aceite, prov, conta.get("identity_id", ""), mx_host)
                            # CORREÇÃO V23.12: Reset circuit breaker em sucesso
                            with GLOBAL["mx_circuit_lock"]:
                                if mx_host in GLOBAL["mx_circuit"]:
                                    GLOBAL["mx_circuit"][mx_host] = {"falhas": 0, "desde": time.time()}
                        else:
                            res["erros"] += len(aceitos)
                            with GLOBAL["stats_lock"]:
                                GLOBAL["smtp_erros"] += len(aceitos)
                            fila.extendleft(reversed(aceitos))
                    except Exception as e:
                        smtp_log(" DATA erro: " + str(e)[:140])
                        fechar_canal(sock)
                        res["erros"] += len(aceitos)
                        with GLOBAL["stats_lock"]:
                            GLOBAL["smtp_erros"] += len(aceitos)
                        fila.extendleft(reversed(aceitos))
                        continue

                    try:
                        sock.sendall(b"RSET\r\n")
                        recv_smtp(sock, timeout=3)
                    except Exception:
                        pass
                    try:
                        sock.sendall(b"QUIT\r\n")
                        recv_smtp(sock, timeout=3)
                    except Exception:
                        pass
                    fechar_canal(sock)

                except Exception as e:
                    smtp_log(" Task de envio com erro: " + str(e)[:140])
                    debug_log("fase6 task: " + traceback.format_exc())
                    try:
                        fechar_canal(sock)
                    except Exception:
                        pass

            # Salvar checkpoint após cada janela
            try:
                pos_atual = fh.tell()
                CHECKPOINT.atualizar_provedor_index(prov, pos_atual, res["aceites"], concluido=(res["aceites"] >= META_ACEITES_POR_PROVEDOR))
            except Exception as e:
                debug_log("atualizar_provedor_index " + prov + ": " + str(e))

            if res["aceites"] >= META_ACEITES_POR_PROVEDOR:
                with GLOBAL["stats_lock"]:
                    GLOBAL["provedores_concluidos_set"].add(prov)
                    GLOBAL["provs_concluidos"] = len(GLOBAL["provedores_concluidos_set"])
                smtp_log_raw(worker_id, worker_ip, prov, "=== FIM " + prov + ": +" + str(res['aceites']) + " aceites ===")
                break

    except Exception as e:
        debug_log("enviar_para_provedor " + prov + ": " + traceback.format_exc())
    finally:
        try:
            fh.close()
        except Exception:
            pass

    concluido = bool(res["aceites"] >= META_ACEITES_POR_PROVEDOR)
    try:
        CHECKPOINT.atualizar_provedor_index(prov, linhas_consumidas, res["aceites"], concluido=concluido)
    except Exception as e:
        debug_log("atualizar_provedor_index final " + prov + ": " + str(e))

    agregar_por_provedor(prov, res)
    smtp_log("FIM " + prov + ": " + str(res['aceites']) + " aceites / " + str(res['tentados']) + " tentados")
    GLOBAL["por_provedor"][prov] = res
    CHECKPOINT.salvar_por_provedor(GLOBAL["por_provedor"])
    return res

# ============================================================================
# WORKER LOOP
# ============================================================================
def worker_loop(worker_ctx, mxs, contas, html_base):
    worker_id = worker_ctx.get("worker_id", "-")
    worker_ip = worker_ctx.get("ip", "-")
    idx = worker_ctx.get("idx", 0)
    todos = list(PROVEDORES_USAVEIS)
    if not todos:
        return
    rot = idx % len(todos)
    providers_queue = deque(todos[rot:] + todos[:rot])
    ciclos_sem_envio = 0
    smtp_log_raw(worker_id, worker_ip, "-", "WORKER INICIADO (comeca em " + providers_queue[0] + ")")

    while providers_queue and not GLOBAL.get("emergency_stop"):
        if check_stop_file():
            break
        prov = providers_queue.popleft()
        if prov not in mxs or not mxs[prov]:
            continue
        with GLOBAL["orcamento_lock"]:
            orc_ip = GLOBAL["orcamento_por_ip"].get(worker_ip, {})
            if orc_ip.get(prov, 0) >= IP_BUDGET_POR_PROVEDOR:
                continue
        cp_info = CHECKPOINT.obter_provedor_index(prov)
        if cp_info and cp_info.get("concluido", False):
            continue
        try:
            task = (prov, mxs[prov], contas, html_base, worker_ctx)
            resultado = enviar_para_provedor(task)
            if resultado.get("tentados", 0) > 0:
                ciclos_sem_envio = 0
            else:
                ciclos_sem_envio += 1
            with GLOBAL["orcamento_lock"]:
                orc_ip = GLOBAL["orcamento_por_ip"].get(worker_ip, {})
                if orc_ip.get(prov, 0) < IP_BUDGET_POR_PROVEDOR and not resultado.get("concluido"):
                    providers_queue.append(prov)
                    time.sleep(random.uniform(2.0, 6.0))
                    continue
        except Exception as e:
            debug_log("worker_loop " + prov + ": " + str(e)[:160])
            ciclos_sem_envio += 1

        if ciclos_sem_envio > len(todos) * 3:
            time.sleep(30)
            ciclos_sem_envio = 0
            continue
        time.sleep(random.uniform(0.5, 2.0))

def check_stop_file():
    return GLOBAL.get("emergency_stop", False)

# ============================================================================
# FASE 6: ENVIO MASSIVO
# ============================================================================
def fase_envio_massivo(mxs, contas, html_base):
    definir_fase("FASE 6 - Envio massivo PARALELO HIERÁRQUICO (workers Aracloud)")
    faltam = fases_faltantes_para_envio()
    if faltam:
        dizer(" FASE 6 BLOQUEADA - fases obrigatorias incompletas: " + ", ".join(faltam))
        marcar_fase("FASE6_ENVIO", False, "bloqueada por: " + ", ".join(faltam))
        return
    # CORREÇÃO V23.12: Verificar smoke test
    if not GLOBAL.get("smoke_results"):
        dizer(" FASE 6 BLOQUEADA - smoke test não executado")
        marcar_fase("FASE6_ENVIO", False, "smoke test pendente")
        return
    n_ok_smoke = sum(1 for r in GLOBAL["smoke_results"] if r.get("ok"))
    if n_ok_smoke == 0:
        dizer(" FASE 6 BLOQUEADA - 0 IPs passaram no smoke test")
        marcar_fase("FASE6_ENVIO", False, "0 IPs OK no smoke")
        return

    if not contas:
        marcar_fase("FASE6_ENVIO", False, "sem contas")
        return

    aracloud_mgr = ARACLOUD_MGR_SINGLETON or AracloudManager()
    workers_config = aracloud_mgr.obter_lista_workers()
    if not workers_config:
        marcar_fase("FASE6_ENVIO", False, "0 IPs Aracloud")
        return

    provedores_prontos = [p for p in PROVEDORES_USAVEIS if p in mxs and mxs[p]]
    GLOBAL["prov_total_envio"] = len(provedores_prontos)
    GLOBAL["workers"] = workers_config
    dizer(" Workers activos: " + str(len(workers_config)))
    dizer(" Provedores prontos: " + str(len(provedores_prontos)))

    threads = []
    for w in workers_config:
        t = threading.Thread(target=worker_loop, args=(w, mxs, contas, html_base), daemon=True)
        threads.append(t)
        t.start()
        with GLOBAL["stats_lock"]:
            GLOBAL["workers_ativos"] += 1

    # Aguardar conclusão
    try:
        while any(t.is_alive() for t in threads) and not GLOBAL.get("emergency_stop"):
            time.sleep(10)
            salvar_checkpoint_smtp()
    except Exception as e:
        debug_log("fase_envio_massivo espera: " + str(e))
        salvar_checkpoint_smtp()

    all_done = all((CHECKPOINT.obter_provedor_index(p) or {}).get("concluido", False) for p in provedores_prontos)
    if all_done and provedores_prontos:
        dizer("[STATUS] TODOS OS PROVEDORES PROCESSADOS. CAMPANHA CONCLUÍDA.")
        GLOBAL["status"] = "COMPLETED"
        CHECKPOINT.salvar_config(GLOBAL["exec_id"], GLOBAL.get("ip_colab"), status="COMPLETED")
        upload_all_checkpoints_to_hf()
        marcar_fase("FASE6_ENVIO", True, str(GLOBAL['smtp_aceites']) + " aceites")

# ============================================================================
# MONITOR DE IPs
# ============================================================================
def monitor_ips_continuo():
    global ARACLOUD_MGR_SINGLETON
    dizer("[MONITOR-IP] Thread de monitoramento de IPs Aracloud iniciada")
    aracloud_mgr = ARACLOUD_MGR_SINGLETON or AracloudManager()
    while GLOBAL.get("monitor_running") and not GLOBAL.get("emergency_stop"):
        time.sleep(60)
        for ip in list(GLOBAL.get("aracloud_ips_ativos", [])):
            if GLOBAL.get("emergency_stop"):
                break
            cn, _es, item = aracloud_mgr._localizar_ip(ip)
            if item is None or item.get("tipo") == "primario":
                continue
            with GLOBAL["orcamento_lock"]:
                orc_ip = GLOBAL["orcamento_por_ip"].get(ip, {})
                restantes = [p for p in PROVEDORES_USAVEIS if orc_ip.get(p, 0) < IP_BUDGET_POR_PROVEDOR]
            if not restantes:
                dizer("[MONITOR-IP] IP " + ip + " esgotou budget em TODOS os provedores - a rodar")
                # CORREÇÃO V23.12: Cooldown respeitado dentro de rodar_ip
                novo_ip = aracloud_mgr.rodar_ip(ip)
                if novo_ip:
                    GLOBAL["spf_sujo"] = True
                    dizer("[MONITOR-IP] IP " + ip + " substituido por " + novo_ip)
                if GLOBAL.get("spf_sujo") or (time.time() - GLOBAL.get("ultimo_refresh_spf", 0) > 900):
                    try:
                        refresh_spf_bulk("monitor-ips")
                        GLOBAL["workers"] = aracloud_mgr.obter_lista_workers()
                    except Exception as e:
                        debug_log("monitor_ips refresh SPF: " + str(e))

# ============================================================================
# CHECKPOINT PERIÓDICO
# ============================================================================
def salvar_checkpoint_smtp():
    try:
        CHECKPOINT.salvar_smtp({
            "smtp_tentativas": GLOBAL.get("smtp_tentativas", 0),
            "smtp_aceites": GLOBAL.get("smtp_aceites", 0),
            "smtp_rejeitados": GLOBAL.get("smtp_rejeitados", 0),
            "smtp_user_unknown": GLOBAL.get("smtp_user_unknown", 0),
            "smtp_erros": GLOBAL.get("smtp_erros", 0),
            "smtp_conexoes": GLOBAL.get("smtp_conexoes", 0),
            "smtp_via_proxy": GLOBAL.get("smtp_via_proxy", 0),
            "smtp_via_colab": GLOBAL.get("smtp_via_colab", 0),
            "smtp_4xx": GLOBAL.get("smtp_4xx", 0),
            "smtp_5xx": GLOBAL.get("smtp_5xx", 0),
            "smtp_retries": GLOBAL.get("smtp_retries", 0),
            "smtp_abandonados": GLOBAL.get("smtp_abandonados", 0),
            "provedor_index": CHECKPOINT.states["smtp"].get("provedor_index", {}),
            "por_provedor": GLOBAL.get("por_provedor", {}),
        })
        CHECKPOINT.salvar_aracloud(
            GLOBAL.get("aracloud_contas", {}),
            list(GLOBAL.get("aracloud_ips_usados_hoje", set())),
            GLOBAL.get("aracloud_data_reset"),
        )
        CHECKPOINT.salvar_rate_limits(GLOBAL.get("rate_limits_aprendidos", {}))
    except Exception as e:
        debug_log("salvar_checkpoint_smtp: " + str(e))

def periodic_checkpoint_thread():
    while GLOBAL.get("monitor_running"):
        time.sleep(CHECKPOINT_TIME_INTERVAL)
        try:
            salvar_checkpoint_smtp()
        except Exception:
            pass

def watchdog_handshake():
    while GLOBAL.get("monitor_running"):
        time.sleep(60)
        elapsed = time.time() - GLOBAL.get("start_time", time.time())
        if elapsed > MAX_EXECUTION_SECONDS:
            dizer(" ⏰ Tempo máximo de execução atingido - paragem")
            GLOBAL["emergency_stop"] = True
            GLOBAL["status"] = "TIME_LIMIT_SHUTDOWN"
            break

def time_limit_watcher():
    watchdog_handshake()

def keep_alive_thread():
    while GLOBAL.get("monitor_running"):
        try:
            time.sleep(300)
        except Exception:
            pass

def upload_smtp_raw_periodico():
    while GLOBAL.get("monitor_running"):
        time.sleep(300)
        try:
            if os.path.exists(SMTP_RAW_LOG):
                api = HfApi(token=HF_TOKEN)
                ts = datetime.now().strftime("%Y%m%d_%H%M%S")
                api.upload_file(
                    path_or_fileobj=SMTP_RAW_LOG,
                    path_in_repo="logs/smtp_raw_" + ts + ".txt",
                    repo_id=HF_LOGS_REPO, repo_type="dataset",
                )
                GLOBAL["smtp_raw_uploads"] = GLOBAL.get("smtp_raw_uploads", 0) + 1
        except Exception as e:
            debug_log("upload_smtp_raw: " + str(e))

def upload_all_checkpoints_to_hf():
    try:
        api = HfApi(token=HF_TOKEN)
        for path in CHECKPOINT.paths.values():
            if os.path.exists(path):
                try:
                    api.upload_file(
                        path_or_fileobj=path,
                        path_in_repo="checkpoints/" + os.path.basename(path),
                        repo_id=HF_LOGS_REPO, repo_type="dataset",
                    )
                except Exception:
                    pass
    except Exception as e:
        debug_log("upload_all_checkpoints: " + str(e))

def upload_unknowns_hf():
    try:
        if os.path.exists(UNKNOWN_FILE_LOCAL):
            api = HfApi(token=HF_TOKEN)
            api.upload_file(
                path_or_fileobj=UNKNOWN_FILE_LOCAL,
                path_in_repo="blacklists/user_unknowns_acumulado.csv",
                repo_id=HF_LOGS_REPO, repo_type="dataset",
            )
    except Exception as e:
        debug_log("upload_unknowns_hf: " + str(e)[:100])

def salvar_logs_hf():
    try:
        api = HfApi(token=HF_TOKEN)
        if os.path.exists(LOG_FILE):
            api.upload_file(
                path_or_fileobj=LOG_FILE,
                path_in_repo="logs/debug_" + datetime.now().strftime("%Y%m%d_%H%M%S") + ".log",
                repo_id=HF_LOGS_REPO, repo_type="dataset",
            )
        if os.path.exists(SMTP_RAW_LOG):
            api.upload_file(
                path_or_fileobj=SMTP_RAW_LOG,
                path_in_repo="logs/smtp_raw_" + datetime.now().strftime("%Y%m%d_%H%M%S") + ".txt",
                repo_id=HF_LOGS_REPO, repo_type="dataset",
            )
    except Exception as e:
        debug_log("salvar_logs_hf: " + str(e))

# ============================================================================
# ENVIO EMAIL ÚNICO (relatório final)
# ============================================================================
def enviar_email_unico(dest, assunto, html, conta):
    worker_ctx = GLOBAL["workers"][0] if GLOBAL.get("workers") else None
    sock = None
    try:
        payload = aplicar_mutacao_abracadabra(html, conta, dest, subject=assunto)
        dominio = dest.split("@")[-1]
        try:
            answers = dns.resolver.resolve(dominio, 'MX')
            mxs_sorted = sorted([(r.preference, str(r.exchange).rstrip('.')) for r in answers])
        except Exception as e:
            smtp_log("FINAL: sem MX para " + dominio + ": " + str(e)[:100])
            return False
        for _pref, mxh in mxs_sorted:
            try:
                if not worker_ctx:
                    return False
                sock, banner, status = tentar_conexao_via_aracloud(worker_ctx, mxh, 30, dominio)
                if sock is None:
                    continue
                ehlo = ehlo_host_valido(conta, mxh)
                sock.sendall(("EHLO " + ehlo + "\r\n").encode())
                recv_smtp(sock)
                sock.sendall(("MAIL FROM:<" + conta.get("sender_email", "") + ">\r\n").encode())
                recv_smtp(sock)
                sock.sendall(("RCPT TO:<" + dest + ">\r\n").encode())
                recv_smtp(sock)
                sock.sendall(b"DATA\r\n")
                recv_smtp(sock)
                if not payload.endswith(b"\r\n"):
                    payload += b"\r\n"
                payload = payload.replace(b"\r.", b"\r..")
                sock.sendall(b"Subject: " + assunto.encode() + b"\r\n")
                sock.sendall(b"MIME-Version: 1.0\r\n")
                sock.sendall(b"Content-Type: text/html; charset=utf-8\r\n\r\n")
                sock.sendall(payload)
                sock.sendall(b"\r\n.\r\n")
                fr = recv_smtp(sock)
                sock.sendall(b"QUIT\r\n")
                fechar_canal(sock)
                if fr and fr.startswith("250"):
                    return True
            except Exception:
                try:
                    fechar_canal(sock)
                except Exception:
                    pass
                sock = None
        return False
    except Exception as e:
        debug_log("enviar_email_unico: " + str(e)[:160])
        return False

# ============================================================================
# DASHBOARD
# ============================================================================
def render_dashboard_text():
    try:
        elapsed = time.time() - GLOBAL.get("start_time", time.time())
        h = int(elapsed // 3600)
        m = int((elapsed % 3600) // 60)
        s = int(elapsed % 60)
        ip_str = str(GLOBAL.get("ip_colab", "?"))[:15]
        rate = GLOBAL['smtp_tentativas'] / max(1, elapsed)
        greylist_pend = sum(len(v) for v in GLOBAL.get("greylist_queue", {}).values())
        taxa_total = (GLOBAL['smtp_aceites'] / max(1, GLOBAL['smtp_tentativas'])) * 100
        print("╔" + "═" * 76 + "╗", flush=True)
        print("║ 🔐 DNS: {:<16} 💡 Taxa: {:<7.2f}% ║".format(
            str(GLOBAL['dns_updated']) + "/" + str(GLOBAL['dns_total']), taxa_total), flush=True)
        print("╠" + "═" * 76 + "╣", flush=True)
        print("║ ☁️ IPs Aracloud: {:<8} 👷 Workers: {:<8} ║".format(
            len(GLOBAL.get("aracloud_ips_ativos", [])),
            GLOBAL.get("workers_ativos", 0)), flush=True)
        print("║ 📤 Tentativas: {:<12,} ⚡ {:.1f}/s ║".format(
            GLOBAL['smtp_tentativas'], rate), flush=True)
        print("║ SMTP: ✅{:<8,} ❌{:<8,} ⚠️{:<8,} 👻{:<8,} ║".format(
            GLOBAL['smtp_aceites'], GLOBAL['smtp_rejeitados'],
            GLOBAL['smtp_erros'], GLOBAL['smtp_user_unknown']), flush=True)
        print("╚" + "═" * 76 + "╝", flush=True)
    except Exception:
        pass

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

# ============================================================================
# RELATÓRIO FINAL
# ============================================================================
def gerar_ficheiros_finais():
    definir_fase("GERACAO DE FICHEIROS FINAIS")
    dizer("A gerar ficheiro de aceites 250 OK...")
    try:
        aceites_set = set()
        with GLOBAL["aceites_lock"]:
            aceites_set = set(GLOBAL.get("aceites_emails", set()))
        if os.path.exists(SAIDA_ACEITES):
            dizer(" Ficheiro " + SAIDA_ACEITES + " ja existe com " + "{:,}".format(len(aceites_set)) + " aceites")
        else:
            with open(SAIDA_ACEITES, "w", encoding="utf-8", newline="") as f:
                writer = csv.writer(f)
                writer.writerow(["email", "provedor", "conta_id", "mx_host", "timestamp"])
                for em in aceites_set:
                    writer.writerow([em, "", "", "", datetime.now().isoformat()])
    except Exception as e:
        debug_log("gerar_ficheiros_finais: " + str(e))

def gerar_relatorio(rt):
    try:
        rel_html = "<html><body><h1>Relatório VERISCOPE V23.12</h1>"
        rel_html += "<p>Aceites: " + "{:,}".format(rt['aceites']) + "</p>"
        rel_html += "<p>Tentados: " + "{:,}".format(rt['tentados']) + "</p>"
        taxa = rt['aceites'] / max(1, rt['tentados']) * 100
        rel_html += "<p>Taxa: " + "{:.2f}".format(taxa) + "%</p>"
        rel_html += "</body></html>"
        rel_text = "Aceites: " + "{:,}".format(rt['aceites']) + "\n"
        rel_text += "Tentados: " + "{:,}".format(rt['tentados']) + "\n"
        rel_text += "Taxa: " + "{:.2f}".format(taxa) + "%\n"
        return rel_text, rel_html
    except Exception as e:
        return "Erro: " + str(e), "<html><body>Erro</body></html>"

# ============================================================================
# MAIN
# ============================================================================
def main():
    global DESEC_TOKENS_VALIDOS, ARACLOUD_MGR_SINGLETON
    execution_id = reset_global_state()
    tem_checkpoint = CHECKPOINT.existe_checkpoint()
    if tem_checkpoint:
        print("")
        print("=" * 70)
        print("[RECUPERACAO] Checkpoint detectado - a retomar execucao anterior")
        print("=" * 70)
        GLOBAL["modo_recuperacao"] = True
        GLOBAL["checkpoint_loaded"] = True
        config = CHECKPOINT.obter_config()
        if config.get("exec_id"):
            execution_id = config["exec_id"]
            GLOBAL["exec_id"] = execution_id
        if config.get("ip_colab"):
            GLOBAL["ip_colab"] = config["ip_colab"]
        if config.get("start_time"):
            try:
                GLOBAL["start_time"] = datetime.fromisoformat(config["start_time"]).timestamp()
            except Exception:
                pass

    for chave, info in CHECKPOINT.states["fases"].items():
        GLOBAL["fases"][chave] = info

    aracloud_state = CHECKPOINT.obter_aracloud()
    if aracloud_state.get("contas"):
        GLOBAL["aracloud_contas"] = aracloud_state.get("contas", {})
        GLOBAL["aracloud_ips_usados_hoje"] = set(aracloud_state.get("ips_usados_hoje", []))
        GLOBAL["aracloud_data_reset"] = aracloud_state.get("data_ultimo_reset")
        dizer("[RECUPERACAO] Estado Aracloud carregado: " + str(len(GLOBAL["aracloud_ips_usados_hoje"])) + " IPs usados hoje")

    rate_limits_cp = CHECKPOINT.obter_rate_limits()
    if rate_limits_cp:
        GLOBAL["rate_limits_aprendidos"] = rate_limits_cp

    smtp_state = CHECKPOINT.obter_smtp()
    for k, v in smtp_state.items():
        if k in GLOBAL and isinstance(GLOBAL[k], int):
            GLOBAL[k] = int(v)
        elif k in ("provedor_index", "por_provedor"):
            GLOBAL[k if k != "provedor_index" else "provedor_index"] = v

    os.makedirs(DIR_ARACLOUD, exist_ok=True)
    os.makedirs(BASE_LOCAL, exist_ok=True)
    os.makedirs(LOG_DIR, exist_ok=True)

    dizer("VERISCOPE V23.12 HEADLESS [" + execution_id + "]")
    dizer("ARQUITETURA: Todos os IPs Aracloud ativos em paralelo | budget " + str(IP_BUDGET_POR_PROVEDOR) + "/IP")
    dizer("PROXY VM: " + VP_VERSION + " (bind+route verificado)")
    dizer("[V23.12] DNS string única | Egresso verificado | Circuit breaker | Timeouts reduzidos")
    dizer("CHECKPOINT: " + ("RECUPERAR" if tem_checkpoint else "NOVO"))

    if tem_checkpoint:
        dizer(" Aceites recuperados: " + "{:,}".format(GLOBAL["smtp_aceites"]))
        dizer(" Tentativas recuperadas: " + "{:,}".format(GLOBAL["smtp_tentativas"]))

    # Threads de suporte
    threading.Thread(target=keep_alive_thread, daemon=True).start()
    threading.Thread(target=time_limit_watcher, daemon=True).start()
    threading.Thread(target=periodic_checkpoint_thread, daemon=True).start()
    threading.Thread(target=watchdog_handshake, daemon=True).start()
    threading.Thread(target=upload_smtp_raw_periodico, daemon=True).start()
    threading.Thread(target=monitor_live, daemon=True).start()

    time.sleep(1)

    contas = []
    html_base = ""
    mxs = {}
    rt = None

    try:
        ip_colab = obter_ip_colab()
        CHECKPOINT.salvar_config(execution_id, ip_colab, status="RUNNING")
        GLOBAL["status"] = "RUNNING"
        verificar_blacklists(ip_colab)
        if GLOBAL.get("emergency_stop"):
            raise KeyboardInterrupt()

        DESEC_TOKENS_VALIDOS = testar_tokens_desec()
        descobrir_dominios_desec()
        if GLOBAL.get("emergency_stop"):
            raise KeyboardInterrupt()

        contas = carregar_contas()
        html_base = carregar_template()
        carregar_mail_from_variations()
        if GLOBAL.get("emergency_stop"):
            raise KeyboardInterrupt()

        provedores = descobrir_provedores_reais()
        mxs = resolver_mxs_paralelo(provedores)
        if GLOBAL.get("emergency_stop"):
            raise KeyboardInterrupt()

        baixar_ficheiros_campanha()
        if GLOBAL.get("emergency_stop"):
            raise KeyboardInterrupt()

        baixar_unknowns_acumulado()
        if GLOBAL.get("emergency_stop"):
            raise KeyboardInterrupt()

        # FASE 2.5: Aracloud
        definir_fase("FASE 2.5 - Aracloud: auth + IP primario + redes Pub_ + proxy vp3")
        aracloud_mgr = AracloudManager()
        ARACLOUD_MGR_SINGLETON = aracloud_mgr
        total_ips = aracloud_mgr.inicializar()
        if total_ips == 0:
            dizer(" AVISO CRÍTICO: nenhum IP Aracloud activo. Envio impossível.")
            marcar_fase("FASE25_ARACLOUD", False, "0 IPs Aracloud")
            if GLOBAL.get("emergency_stop"):
                raise KeyboardInterrupt()

        GLOBAL["workers"] = aracloud_mgr.obter_lista_workers()

        fase3_dns_completo(contas)
        if GLOBAL.get("emergency_stop"):
            raise KeyboardInterrupt()

        fase4_esperar_propagacao()
        verificar_propagacao_amostra(contas)
        if GLOBAL.get("emergency_stop"):
            raise KeyboardInterrupt()

        # Smoke test
        workers_para_smoke = aracloud_mgr.obter_lista_workers()
        smoke_ok = fase55_smoke_test(workers_para_smoke)
        if GLOBAL.get("emergency_stop"):
            raise KeyboardInterrupt()

        # Monitor de IPs
        threading.Thread(target=monitor_ips_continuo, daemon=True).start()
        dizer(" Monitor de IPs Aracloud activado (rotação + SPF refresh)")

        fase_envio_massivo(mxs, contas, html_base)

    except KeyboardInterrupt:
        GLOBAL["emergency_stop"] = True
        dizer("Interrompido pelo utilizador / paragem de emergencia")
    except Exception as e:
        dizer("ERRO GLOBAL: " + str(e))
        debug_log("main:" + traceback.format_exc())
        try:
            traceback.print_exc()
        except Exception:
            pass
    finally:
        GLOBAL["monitor_running"] = False
        try:
            dizer("[CHECKPOINT] Salvamento final do estado...")
            salvar_checkpoint_smtp()
        except Exception as e:
            dizer("ERRO ao salvar checkpoint final: " + str(e))

        try:
            gerar_ficheiros_finais()
        except Exception as e:
            dizer("ERRO ao gerar ficheiros finais: " + str(e))

        rt = {
            "aceites": 0, "tentados": 0, "rejeitados": 0,
            "erros": 0, "via_aracloud": 0, "por_provedor": GLOBAL["por_provedor"],
        }
        for r in GLOBAL["por_provedor"].values():
            for k in ("aceites", "tentados", "rejeitados", "erros", "via_aracloud"):
                if k in r:
                    rt[k] += r[k]

        if GLOBAL.get("emergency_stop"):
            dizer("Paragem de emergencia - estado guardado no checkpoint")
        else:
            dizer("FASE 7 - Relatorio final para " + FINAL_DESTINATARIO)
            cf = random.choice(contas) if contas else None
            if cf and html_base:
                ok1 = enviar_email_unico(FINAL_DESTINATARIO, CAMPAIGN["subject"], html_base, cf)
                dizer(" Email da campanha: " + ("OK" if ok1 else "FALHOU"))
                time.sleep(5)
            ar, cr = gerar_relatorio(rt)
            ok2 = enviar_email_unico(FINAL_DESTINATARIO, ar, cr, cf)
            dizer(" Relatorio HTML: " + ("OK" if ok2 else "FALHOU"))

        try:
            upload_unknowns_hf()
        except Exception as e:
            debug_log("upload_unknowns_hf finally: " + str(e))
        try:
            salvar_logs_hf()
        except Exception as e:
            debug_log("salvar_logs_hf finally: " + str(e))

        taxa = rt['aceites'] / max(1, rt['tentados']) * 100
        print("")
        print("=" * 70)
        print("EXECUCAO TERMINADA - " + str(GLOBAL.get('exec_id')))
        print(" Aceites (250 OK) : " + "{:,}".format(rt['aceites']))
        print(" Tentativas : " + "{:,}".format(rt['tentados']))
        print(" Taxa : " + "{:.2f}".format(taxa) + "%")
        print(" Via Aracloud : " + "{:,}".format(rt['via_aracloud']))
        print(" IPs Aracloud : " + str(len(GLOBAL.get('aracloud_ips_ativos', []))))
        print("=" * 70)

    CHECKPOINT.salvar_config(GLOBAL["exec_id"], GLOBAL.get("ip_colab"), status=GLOBAL.get("status", "RUNNING"))
    CHECKPOINT.salvar_tudo()
    upload_all_checkpoints_to_hf()
    dizer("[CHECKPOINT] Estado salvo e enviado para HF")
    print("EXECUCAO TERMINADA - " + str(GLOBAL.get('exec_id')), flush=True)

if __name__ == "__main__":
    main()
