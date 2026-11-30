"""配置加载：TOML 解析 + 校验 + 环境变量覆盖。

配置只读不写回：运行期状态一律进 SQLite，避免程序改写用户文件（丢注释、丢 0600）。
"""

from __future__ import annotations

import os
import re
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Mapping

try:  # Python 3.11+
    import tomllib as _toml
except ModuleNotFoundError:  # Python 3.10：依赖 tomli
    try:
        import tomli as _toml  # type: ignore[no-redef]
    except ModuleNotFoundError as exc:  # pragma: no cover - 环境缺失
        raise ModuleNotFoundError(
            "需要 Python 3.11+ 的 tomllib，或安装 tomli（deploy/install.sh 会装）"
        ) from exc


class ConfigError(ValueError):
    """配置缺失/非法。"""


DEFAULT_SAVE_PATH = "/opt/offload/downloads"
DEFAULT_DATA_DIR = "/opt/offload/data"


# ---------------------------------------------------------------- dataclasses


@dataclass(frozen=True)
class TelegramConfig:
    token: str = ""
    bind_code: str = ""


@dataclass(frozen=True)
class QBittorrentConfig:
    url: str = "http://127.0.0.1:8080"
    username: str = ""
    password: str = ""
    save_path: str = DEFAULT_SAVE_PATH
    category: str = "offload"
    listen_port: int = 0


@dataclass(frozen=True)
class WebDAVConfig:
    base_url: str = ""
    username: str = ""
    password: str = ""
    remote_dir: str = "/offload"
    upload_concurrency: int = 2
    retries: int = 3
    chunk_size_kb: int = 1024
    idle_timeout_sec: int = 300
    verify_tls: bool = True
    verify_after_upload: bool = True
    verify_concurrency: int = 4


@dataclass(frozen=True)
class PolicyConfig:
    remote_path_template: str = "{date}_{name}"
    delete_after_upload: bool = True
    # 关掉后整条上传链路都不跑（不连 WebDAV、不发上传通知）：
    # 下载完成即收尾 done，本地文件**保留**。用于网盘侧不可写时先跑通下载，
    # 也让"只想当个下载机"的用法成立。
    upload_enabled: bool = True
    magnet_timeout_sec: int = 120
    stall_timeout_sec: int = 86400
    min_free_disk_mb: int = 1000
    max_active_downloads: int = 2
    max_concurrent_uploads: int = 1
    disk_cache_mb: int = 128
    max_files_per_torrent: int = 1500
    # 单个文件大小上限（MB，0 = 不限）。WebDAV 的 PUT 不支持分片续传：
    # 8GB 文件传到 90% 断线也要整个重传，所以宁可上传前拒绝，也不要白跑几小时。
    max_file_size_mb: int = 0
    on_missing_files: str = "redownload"
    # ---- qB 队列 / 端口 / tracker 相关（2026-11-11 新增）
    # qB 自带队列：默认关掉。本项目已经用 downloads/<短号> + policy.max_active_downloads
    # 自己控制并发；qB 队列开着时超出的种子会长期 queuedDL（永远 0 速度），
    # 看起来和"没资源"一模一样，是现场最常见的误判来源。
    qb_queueing: bool = False
    # 把 qB 的监听端口固定下来（否则每次重启随机换端口，安全组放行永远追不上）。
    # 0 = 不动 qB 自己的设置。放行方式见 README「没有速度怎么排查」。
    qb_listen_port: int = 0
    # 每启动给 qB 下发一次偏好（幂等）。只想手工调 qB 时设 false。
    apply_qb_preferences: bool = True
    # 提交后自动给种子补公共 tracker 并重新 announce（一次性；种子自带的不动）
    tracker_autofix: bool = True
    # 体检判定"全网 0 做种者"多久后自动判失败；0 = 不判，交给 stall_timeout_sec
    no_source_timeout_sec: int = 900


@dataclass(frozen=True)
class UIConfig:
    display_tz: str = "Asia/Shanghai"
    progress_interval_sec: int = 60
    keep_terminal_tasks: int = 200


@dataclass(frozen=True)
class DaemonConfig:
    data_dir: str = DEFAULT_DATA_DIR
    poll_interval_sec: int = 3
    log_level: str = "INFO"


@dataclass(frozen=True)
class ClusterConfig:
    """跨机器互斥（两台 VPS 共用一个 bot token 时，只允许一台在跑）。

    - lease_path：网盘上的租约文件（完整路径，不含 webdav.remote_dir）
    - check_interval_sec：运行中复查租约的间隔；被别的机器接管后本机自动退出
    - settle_sec：启动写完租约后等多久复查（让"最后写入者"定胜负）
    - instance_id：本机身份。默认用 /etc/machine-id，克隆整机镜像时才需要手填
    """

    enabled: bool = True
    lease_path: str = "offload-cluster/instance.json"
    check_interval_sec: int = 120
    settle_sec: float = 3.0
    instance_id: str = ""


@dataclass(frozen=True)
class Config:
    telegram: TelegramConfig = field(default_factory=TelegramConfig)
    qbittorrent: QBittorrentConfig = field(default_factory=QBittorrentConfig)
    webdav: WebDAVConfig = field(default_factory=WebDAVConfig)
    policy: PolicyConfig = field(default_factory=PolicyConfig)
    ui: UIConfig = field(default_factory=UIConfig)
    daemon: DaemonConfig = field(default_factory=DaemonConfig)
    cluster: ClusterConfig = field(default_factory=ClusterConfig)
    source_path: str = ""

    @property
    def db_path(self) -> str:
        return os.path.join(self.daemon.data_dir, "offload.db")

    @property
    def cluster_state_path(self) -> str:
        """本机身份 / 被接管标记（不进备份：换机就该是新身份）。"""
        return os.path.join(self.daemon.data_dir, "cluster.json")

    @property
    def webdav_connection_limit(self) -> int:
        """连接池上限：上传/终验并发加起来再留一点余量，否则并发会被连接池悄悄串行化。"""
        per_task = max(1, self.webdav.upload_concurrency) + max(1, self.webdav.verify_concurrency)
        return max(8, self.policy.max_concurrent_uploads * per_task + 4)

    @property
    def lock_path(self) -> str:
        return os.path.join(self.daemon.data_dir, "offload.lock")


# ---------------------------------------------------------------- env overrides

_ENV_PREFIX = "OFFLOAD_"


def _env_overrides() -> dict[str, dict[str, Any]]:
    """OFFLOAD_TELEGRAM_TOKEN / OFFLOAD_WEBDAV_PASSWORD 这类变量覆盖同名字段。

    只覆盖 [] 里出现的顶格键，绝不新增未知键。
    """
    known = {
        "telegram": set(TelegramConfig.__dataclass_fields__),
        "qbittorrent": set(QBittorrentConfig.__dataclass_fields__),
        "webdav": set(WebDAVConfig.__dataclass_fields__),
        "policy": set(PolicyConfig.__dataclass_fields__),
        "ui": set(UIConfig.__dataclass_fields__),
        "daemon": set(DaemonConfig.__dataclass_fields__),
        "cluster": set(ClusterConfig.__dataclass_fields__),
    }
    out: dict[str, dict[str, Any]] = {}
    for section, keys in known.items():
        for key in keys:
            env_name = f"{_ENV_PREFIX}{section.upper()}_{key.upper()}"
            if env_name in os.environ:
                out.setdefault(section, {})[key] = os.environ[env_name]
    return out


def _raw_typed(value: Any, default: Any) -> Any:
    """环境变量是字符串；按默认值类型转换。"""
    if not isinstance(value, str) or not isinstance(default, (bool, int, float)):
        return value
    if isinstance(default, bool):
        return value.strip().lower() in ("1", "true", "yes", "on")
    if isinstance(default, int):
        try:
            return int(value.strip())
        except ValueError as exc:
            raise ConfigError(f"环境变量值不是整数：{value!r}") from exc
    if isinstance(default, float):
        # cluster.settle_sec 是唯一的 float 字段。之前这里裸 float()，
        # 写错（OFFLOAD_CLUSTER_SETTLE_SEC=abc）会抛未包装的 ValueError 栈，
        # 而不是像 int 那样给出一句可读的 ConfigError。
        try:
            return float(value.strip())
        except ValueError as exc:
            raise ConfigError(f"环境变量值不是数字：{value!r}") from exc
    return value


def _merge_env(data: dict[str, Any]) -> dict[str, Any]:
    overrides = _env_overrides()
    if not overrides:
        return data
    defaults: dict[str, dict[str, Any]] = {
        "telegram": vars(TelegramConfig()),
        "qbittorrent": vars(QBittorrentConfig()),
        "webdav": vars(WebDAVConfig()),
        "policy": vars(PolicyConfig()),
        "ui": vars(UIConfig()),
        "daemon": vars(DaemonConfig()),
        "cluster": vars(ClusterConfig()),
    }
    for section, kv in overrides.items():
        sec = data.setdefault(section, {})
        for key, val in kv.items():
            sec[key] = _raw_typed(val, defaults[section][key])
    return data


# ---------------------------------------------------------------- validation

_TOKEN_RE = re.compile(r"^\d{5,10}:[A-Za-z0-9_-]{20,}$")
_SCHEMES = ("http://", "https://")
_KNOWN_SECTIONS = ("telegram", "qbittorrent", "webdav", "policy", "ui", "daemon", "cluster")


def _section(cls: type, data: Mapping[str, Any] | None, name: str) -> Any:
    if data is None:
        return cls()
    if not isinstance(data, Mapping):
        raise ConfigError(f"[{name}] 必须是表（键值对）")
    unknown = set(data) - set(cls.__dataclass_fields__)
    if unknown:
        raise ConfigError(f"[{name}] 存在未知配置项：{', '.join(sorted(unknown))}")
    defaults = vars(cls())
    kwargs: dict[str, Any] = {}
    for k, v in data.items():
        # TOML 写错类型（token = 123）时给出明确报错，而不是在 validate 里抛 TypeError
        want = type(defaults[k])
        if want is float and isinstance(v, int) and not isinstance(v, bool):
            # TOML 里 3 和 3.0 是同一种数，没必要逼用户写小数点
            # （deploy/config.toml.example 的 settle_sec = 3 就是整数）
            kwargs[k] = float(v)
            continue
        if not isinstance(v, want) or (want is int and isinstance(v, bool)):
            raise ConfigError(
                f"[{name}] {k} 应为 {want.__name__}，实际是 {type(v).__name__}"
            )
        kwargs[k] = v
    try:
        return cls(**kwargs)
    except TypeError as exc:
        raise ConfigError(f"[{name}] 字段类型不对：{exc}") from exc


def _need(cond: bool, msg: str) -> None:
    if not cond:
        raise ConfigError(msg)


def _is_abs(path: str) -> bool:
    """配置里的路径描述的是 Linux 部署机上的位置。

    Windows 开发机上 os.path.isabs("/opt/offload/downloads") 会返回 False，
    导致同一份配置在跑测试时被误判为非法；部署目标始终是 Linux，按 POSIX 语义补一条判断。
    """
    return path.startswith("/") or os.path.isabs(path)


def _check_url(prefix: str, url: str) -> str:
    url = url.strip().rstrip("/")
    low = url.lower()
    _need(low.startswith(_SCHEMES), f"{prefix} 必须以 http:// 或 https:// 开头：{url!r}")
    _need(len(url.split("://", 1)[1]) > 0, f"{prefix} 缺少主机名：{url!r}")
    return url


def _norm_remote_dir(path: str) -> str:
    path = path.strip().replace("\\", "/")
    if not path or path == "/":
        return ""
    path = "/" + path.strip("/")
    _need("//" not in path, f"remote_dir 含空路径段：{path!r}")
    _need(".." not in path.split("/"), f"remote_dir 不允许 .. 路径段：{path!r}")
    _need(not any(c in path for c in "\r\n\t"), "remote_dir 含控制字符")
    return path


def validate(c: Config) -> Config:
    """校验并规整；抛 ConfigError 时不启动。"""
    t = c.telegram
    _need(t.token, "telegram.token 未配置")
    _need(bool(_TOKEN_RE.match(t.token)), "telegram.token 格式不对（应为 123456:ABC...）")
    _need(t.bind_code, "telegram.bind_code 未配置（安装脚本会生成）")
    _need(len(t.bind_code) >= 8, "telegram.bind_code 至少 8 位")

    q = c.qbittorrent
    url = _check_url("qbittorrent.url", q.url)
    _need(_is_abs(q.save_path), f"qbittorrent.save_path 必须是绝对路径：{q.save_path!r}")
    _need(not any(ch in q.save_path for ch in "\r\n"), "qbittorrent.save_path 含换行")
    _need(not any(ch in q.category for ch in " \t\r\n"), "qbittorrent.category 含空白")

    w = c.webdav
    if not c.policy.upload_enabled:
        # 上传关闭：不连 WebDAV，base_url 可以不填（网盘不可写时的过渡用法）。
        # 这时 remote_dir 根本不会被使用，留空即可；不要在下方再算一遍把它覆盖掉。
        base = w.base_url.strip().rstrip("/")
        remote_dir = _norm_remote_dir(w.remote_dir) if w.base_url else ""
    else:
        _need(w.base_url, "webdav.base_url 未配置")
        base = _check_url("webdav.base_url", w.base_url)
        _need(not any(ch in base for ch in "\r\n\t"), "webdav.base_url 含控制字符")
        remote_dir = _norm_remote_dir(w.remote_dir)
    _need(1 <= w.upload_concurrency <= 8, "webdav.upload_concurrency 应在 1..8")
    _need(0 <= w.retries <= 10, "webdav.retries 应在 0..10")
    _need(64 <= w.chunk_size_kb <= 8192, "webdav.chunk_size_kb 应在 64..8192")
    _need(w.idle_timeout_sec > 0, "webdav.idle_timeout_sec 必须 > 0")
    _need(1 <= w.verify_concurrency <= 16, "webdav.verify_concurrency 应在 1..16")
    # remote_dir 只由上面的分支决定（上传关闭时可能为空），此处不再重算

    p = c.policy
    # 模板里只认 {date}/{name}/{code}；写错的占位符会原样变成目录名，很难排查
    placeholders = re.findall(r"\{[^}]*\}", p.remote_path_template)
    unknown = set(placeholders) - {"{date}", "{name}", "{code}"}
    _need(
        not unknown,
        f"policy.remote_path_template 含未知占位符：{', '.join(sorted(unknown))}"
        "（可用 {date} / {name} / {code}）",
    )
    _need("{name}" in p.remote_path_template, "policy.remote_path_template 必须含 {name}")
    _need(
        not any(ch in p.remote_path_template for ch in "\r\n\t"),
        "policy.remote_path_template 含控制字符",
    )
    _need(p.magnet_timeout_sec >= 30, "policy.magnet_timeout_sec 太小（>=30）")
    _need(
        p.stall_timeout_sec == 0 or p.stall_timeout_sec >= 600,
        "policy.stall_timeout_sec 应为 0（不限）或 >= 600",
    )
    _need(p.min_free_disk_mb >= 0, "policy.min_free_disk_mb 不能为负")
    _need(1 <= p.max_active_downloads <= 10, "policy.max_active_downloads 应在 1..10")
    _need(
        1 <= p.max_concurrent_uploads <= 4,
        "policy.max_concurrent_uploads 应在 1..4（并发上传的任务数，每个任务内部还有 upload_concurrency）",
    )
    _need(0 <= p.disk_cache_mb <= 2048, "policy.disk_cache_mb 应在 0..2048")
    _need(p.max_files_per_torrent > 0, "policy.max_files_per_torrent 必须 > 0")
    _need(p.max_file_size_mb >= 0, "policy.max_file_size_mb 不能为负（0 = 不限）")
    _need(
        p.on_missing_files in ("redownload", "fail"),
        "policy.on_missing_files 只能是 redownload / fail",
    )
    _need(
        1 <= p.qb_listen_port <= 65535 or p.qb_listen_port == 0,
        "policy.qb_listen_port 应为 0（不动 qB）或 1..65535",
    )
    _need(
        p.no_source_timeout_sec == 0 or p.no_source_timeout_sec >= 120,
        "policy.no_source_timeout_sec 应为 0（不判）或 >= 120",
    )

    u = c.ui
    _need(u.progress_interval_sec >= 10, "ui.progress_interval_sec 至少 10s（防限流）")
    _need(u.keep_terminal_tasks >= 0, "ui.keep_terminal_tasks 不能为负")
    try:
        from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

        try:
            ZoneInfo(u.display_tz)
        except ZoneInfoNotFoundError:
            raise ConfigError(f"ui.display_tz 未知时区：{u.display_tz!r}") from None
    except ImportError:  # pragma: no cover
        pass

    d = c.daemon
    _need(_is_abs(d.data_dir), f"daemon.data_dir 必须是绝对路径：{d.data_dir!r}")
    _need(d.poll_interval_sec >= 1, "daemon.poll_interval_sec 必须 >= 1")
    _need(d.log_level.upper() in ("DEBUG", "INFO", "WARNING", "ERROR"), "daemon.log_level 非法")

    cl = c.cluster
    lease = _norm_remote_dir(cl.lease_path)
    _need(lease, "cluster.lease_path 不能为空（应是一个远端文件路径，如 offload-cluster/instance.json）")
    _need(
        cl.check_interval_sec >= 15,
        "cluster.check_interval_sec 至少 15s（太频繁会把网盘当轮询接口打着玩）",
    )
    _need(0 <= cl.settle_sec <= 30, "cluster.settle_sec 应在 0..30")
    _need(
        not any(ch in cl.instance_id for ch in "\r\n"),
        "cluster.instance_id 含换行",
    )
    # 上传关闭（upload_enabled=false）时没有共享点可写租约：跨机器仲裁只剩
    # Telegram 409 兜底。这里不阻止启动（单机装来下载也能用），运行期会在
    # __main__ 里打一条警告，README「两台 VPS 同时跑」有说明。
    cluster = ClusterConfig(
        enabled=cl.enabled,
        lease_path=lease.lstrip("/"),
        check_interval_sec=cl.check_interval_sec,
        settle_sec=cl.settle_sec,
        instance_id=cl.instance_id.strip(),
    )

    return Config(
        telegram=TelegramConfig(token=t.token.strip(), bind_code=t.bind_code),
        qbittorrent=QBittorrentConfig(
            url=url,
            username=q.username,
            password=q.password,
            save_path=q.save_path,
            category=q.category,
            listen_port=q.listen_port,
        ),
        webdav=WebDAVConfig(
            base_url=base,
            username=w.username,
            password=w.password,
            remote_dir=remote_dir,
            upload_concurrency=w.upload_concurrency,
            retries=w.retries,
            chunk_size_kb=w.chunk_size_kb,
            idle_timeout_sec=w.idle_timeout_sec,
            verify_tls=w.verify_tls,
            verify_after_upload=w.verify_after_upload,
            verify_concurrency=w.verify_concurrency,
        ),
        policy=p,
        ui=u,
        daemon=d,
        cluster=cluster,
        source_path=c.source_path,
    )


# ---------------------------------------------------------------- public API


def load_config(path: str | os.PathLike, *, env: bool = True) -> Config:
    """读取 TOML → 环境变量覆盖 → 校验。不做任何写回。"""
    p = Path(path)
    if not p.is_file():
        raise ConfigError(f"配置文件不存在：{p}")
    try:
        raw = _toml.loads(p.read_text(encoding="utf-8"))
    except Exception as exc:  # tomllib.TOMLDecodeError
        raise ConfigError(f"配置文件解析失败：{exc}") from exc
    if not isinstance(raw, dict):
        raise ConfigError("配置文件顶层必须是表")

    unknown = set(raw) - set(_KNOWN_SECTIONS)
    if unknown:
        raise ConfigError(f"未知配置段：{', '.join(sorted(unknown))}")

    data = _merge_env(raw) if env else raw
    cfg = Config(
        telegram=_section(TelegramConfig, data.get("telegram"), "telegram"),
        qbittorrent=_section(QBittorrentConfig, data.get("qbittorrent"), "qbittorrent"),
        webdav=_section(WebDAVConfig, data.get("webdav"), "webdav"),
        policy=_section(PolicyConfig, data.get("policy"), "policy"),
        ui=_section(UIConfig, data.get("ui"), "ui"),
        daemon=_section(DaemonConfig, data.get("daemon"), "daemon"),
        # 漏掉这一段时 [cluster] 整段被静默忽略（enabled=false 关不掉仲裁、
        # instance_id 不生效、未知键也不报错），而 deploy/config.toml.example 里
        # 恰好带着这段，每个新装机器都会踩到。
        cluster=_section(ClusterConfig, data.get("cluster"), "cluster"),
        source_path=str(p.resolve()),
    )
    return validate(cfg)
