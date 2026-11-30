from __future__ import annotations

import os
import sys

import pytest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from offload.config import ConfigError, load_config  # noqa: E402

VALID = """
[telegram]
token = "123456:ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefg"
bind_code = "0123456789abcdef"

[qbittorrent]
url = "http://127.0.0.1:8080"
save_path = "/opt/offload/downloads"

[webdav]
base_url = "https://dav.example.com/"
remote_dir = "offload/"
"""


def _write(tmp_path, text):
    p = tmp_path / "config.toml"
    p.write_text(text, encoding="utf-8")
    return p


def test_valid_minimal(tmp_path):
    cfg = load_config(_write(tmp_path, VALID), env=False)
    assert cfg.telegram.token == "123456:ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefg"
    assert cfg.qbittorrent.url == "http://127.0.0.1:8080"
    assert cfg.webdav.base_url == "https://dav.example.com"
    assert cfg.webdav.remote_dir == "/offload"  # 规整成前导斜杠
    assert cfg.policy.delete_after_upload is True
    # Windows 开发机上 os.path.join 用反斜杠；断言用同一套拼接语义，Linux 上仍是 POSIX 路径
    assert cfg.db_path == os.path.join("/opt/offload/data", "offload.db")


@pytest.mark.parametrize(
    "patch,needle",
    [
        ('token = ""', "telegram.token"),
        ('token = "abc"', "格式不对"),
        ('bind_code = ""', "bind_code"),
        ('bind_code = "short"', "至少 8 位"),
    ],
)
def test_bad_telegram(tmp_path, patch, needle):
    text = VALID
    if patch.startswith("token"):
        text = text.replace('token = "123456:ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefg"', patch)
    else:
        text = text.replace('bind_code = "0123456789abcdef"', patch)
    with pytest.raises(ConfigError, match=needle):
        load_config(_write(tmp_path, text), env=False)


def test_bad_url_and_savepath(tmp_path):
    text = VALID.replace('url = "http://127.0.0.1:8080"', 'url = "127.0.0.1:8080"')
    with pytest.raises(ConfigError, match="http://"):
        load_config(_write(tmp_path, text), env=False)

    text = VALID.replace('save_path = "/opt/offload/downloads"', 'save_path = "downloads"')
    with pytest.raises(ConfigError, match="绝对路径"):
        load_config(_write(tmp_path, text), env=False)


def test_template_requires_name(tmp_path):
    text = VALID + '\n[policy]\nremote_path_template = "{date}"\n'
    with pytest.raises(ConfigError, match="{name}"):
        load_config(_write(tmp_path, text), env=False)


def test_unknown_key_rejected(tmp_path):
    text = VALID.replace(
        'remote_dir = "offload/"', 'remote_dir = "offload/"\nformt = "x"'
    )
    with pytest.raises(ConfigError, match="未知配置项"):
        load_config(_write(tmp_path, text), env=False)


def test_unknown_section_rejected(tmp_path):
    text = VALID + '\n[bogus]\nx = 1\n'
    with pytest.raises(ConfigError, match="未知配置段"):
        load_config(_write(tmp_path, text), env=False)


def test_env_override(tmp_path, monkeypatch):
    monkeypatch.setenv("OFFLOAD_TELEGRAM_TOKEN", "999888:ZZZZ")
    # 令牌格式校验应覆盖：环境变量的值也要过校验
    with pytest.raises(ConfigError, match="格式不对"):
        load_config(_write(tmp_path, VALID), env=True)
    monkeypatch.setenv("OFFLOAD_TELEGRAM_TOKEN", "999888:abcdefghijklmnopqrstuvwxyz")
    cfg = load_config(_write(tmp_path, VALID), env=True)
    assert cfg.telegram.token == "999888:abcdefghijklmnopqrstuvwxyz"


def test_env_override_typed(tmp_path, monkeypatch):
    monkeypatch.setenv("OFFLOAD_POLICY_MAX_ACTIVE_DOWNLOADS", "1")
    monkeypatch.setenv("OFFLOAD_WEBDAV_VERIFY_TLS", "false")
    cfg = load_config(_write(tmp_path, VALID), env=True)
    assert cfg.policy.max_active_downloads == 1
    assert cfg.webdav.verify_tls is False


def test_env_override_bad_int(tmp_path, monkeypatch):
    monkeypatch.setenv("OFFLOAD_POLICY_MAX_ACTIVE_DOWNLOADS", "abc")
    with pytest.raises(ConfigError, match="不是整数"):
        load_config(_write(tmp_path, VALID), env=True)


def test_missing_file(tmp_path):
    with pytest.raises(ConfigError, match="不存在"):
        load_config(tmp_path / "nope.toml", env=False)


def test_invalid_toml(tmp_path):
    with pytest.raises(ConfigError, match="解析失败"):
        load_config(_write(tmp_path, "this is not toml"), env=False)


def test_bad_tz(tmp_path):
    text = VALID + '\n[ui]\ndisplay_tz = "Mars/Olympus"\n'
    with pytest.raises(ConfigError, match="未知时区"):
        load_config(_write(tmp_path, text), env=False)


def test_on_missing_files_enum(tmp_path):
    text = VALID + '\n[policy]\non_missing_files = "ignore"\n'
    with pytest.raises(ConfigError, match="redownload / fail"):
        load_config(_write(tmp_path, text), env=False)


def test_upload_disabled_allows_empty_webdav(tmp_path):
    """回归：validate() 末尾曾无条件重算 remote_dir，把上传关闭时留空的值覆盖掉。"""
    text = VALID.replace('base_url = "https://dav.example.com/"', 'base_url = ""')
    text += "\n[policy]\nupload_enabled = false\n"
    cfg = load_config(_write(tmp_path, text), env=False)
    assert cfg.policy.upload_enabled is False
    assert cfg.webdav.base_url == ""
    assert cfg.webdav.remote_dir == ""


def test_upload_disabled_with_base_url_keeps_remote_dir(tmp_path):
    text = VALID + "\n[policy]\nupload_enabled = false\n"
    cfg = load_config(_write(tmp_path, text), env=False)
    assert cfg.webdav.base_url == "https://dav.example.com"
    assert cfg.webdav.remote_dir == "/offload"


def test_remote_dir_rejects_parent_segments(tmp_path):
    """remote_dir 里写 .. 会让拼接后的远端路径跑出配置目录，直接拒绝。"""
    text = VALID.replace('remote_dir = "offload/"', 'remote_dir = "offload/../etc"')
    with pytest.raises(ConfigError, match=r"\.\."):
        load_config(_write(tmp_path, text), env=False)


CLUSTER = """
[cluster]
enabled = false
lease_path = "custom/lease.json"
check_interval_sec = 300
settle_sec = 3
instance_id = "vps-b"
"""


def test_cluster_section_is_parsed(tmp_path):
    """回归：load_config 曾经漏掉 cluster 参数，整段 [cluster] 被静默忽略。

    后果是 enabled=false 关不掉跨机器仲裁、克隆镜像时配的 instance_id 不生效，
    而 deploy/config.toml.example 里恰好带着这段。
    """
    cfg = load_config(_write(tmp_path, VALID + CLUSTER), env=False)
    assert cfg.cluster.enabled is False
    assert cfg.cluster.lease_path == "custom/lease.json"
    assert cfg.cluster.check_interval_sec == 300
    assert cfg.cluster.instance_id == "vps-b"
    # TOML 的 3 是整数，字段是 float：按 3.0 收下，不逼用户写小数点
    assert cfg.cluster.settle_sec == 3.0
    assert isinstance(cfg.cluster.settle_sec, float)


def test_cluster_defaults_when_section_absent(tmp_path):
    cfg = load_config(_write(tmp_path, VALID), env=False)
    assert cfg.cluster.enabled is True
    assert cfg.cluster.lease_path == "offload-cluster/instance.json"
    assert cfg.cluster.instance_id == ""


def test_cluster_unknown_key_rejected(tmp_path):
    """漏掉 cluster 参数时这段的未知键校验也一并被跳过。"""
    text = VALID + CLUSTER + "bogus_key = 1\n"
    with pytest.raises(ConfigError, match="未知配置项"):
        load_config(_write(tmp_path, text), env=False)


def test_cluster_bad_type_rejected(tmp_path):
    text = VALID + '\n[cluster]\nenabled = "no"\n'
    with pytest.raises(ConfigError, match=r"enabled 应为 bool"):
        load_config(_write(tmp_path, text), env=False)


def test_cluster_env_override(tmp_path, monkeypatch):
    """OFFLOAD_CLUSTER_* 以前写进 data['cluster'] 但没人读，等于死配置。"""
    monkeypatch.setenv("OFFLOAD_CLUSTER_ENABLED", "false")
    monkeypatch.setenv("OFFLOAD_CLUSTER_SETTLE_SEC", "1.5")
    cfg = load_config(_write(tmp_path, VALID), env=True)
    assert cfg.cluster.enabled is False
    assert cfg.cluster.settle_sec == 1.5


def test_cluster_env_override_bad_float(tmp_path, monkeypatch):
    """float 类型的环境变量写错要报 ConfigError，不能漏出裸 ValueError。

    [cluster] 解析补上之前这条路径根本走不到（settle_sec 是唯一 float 字段），
    补上后裸 float() 会直接把栈抛给用户。
    """
    monkeypatch.setenv("OFFLOAD_CLUSTER_SETTLE_SEC", "abc")
    with pytest.raises(ConfigError, match="不是数字"):
        load_config(_write(tmp_path, VALID), env=True)


def test_cluster_lease_path_cannot_be_empty(tmp_path):
    text = VALID + '\n[cluster]\nlease_path = "/"\n'
    with pytest.raises(ConfigError, match="lease_path"):
        load_config(_write(tmp_path, text), env=False)


def test_shipped_example_config_is_structurally_valid():
    """deploy/config.toml.example 必须能被完整解析（只差 telegram.token）。

    回归守卫：load_config 曾漏掉 [cluster]，于是示例里那段配置从没被类型校验
    碰过；补上解析后如果 `settle_sec = 3`（整数）被当成类型错误，全新安装会
    直接起不来。任何新增配置段都该先让这条用例过。
    """
    example = os.path.join(
        os.path.dirname(os.path.dirname(os.path.abspath(__file__))),
        "deploy",
        "config.toml.example",
    )
    with pytest.raises(ConfigError) as exc:
        load_config(example, env=False)
    # 示例里 token/bind_code 留空是给安装脚本填的，只有这一处该报错
    assert "telegram.token" in str(exc.value)
