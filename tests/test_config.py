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
