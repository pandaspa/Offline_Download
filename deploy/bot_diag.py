#!/usr/bin/env python3
"""机器人不回话时的体检脚本（只读，不改任何东西）。

按"最可能的原因"顺序检查，最后给出结论：
  1. 配置：token 是否填了、格式对不对、bind_code
  2. 服务：offload / offload-qbt 是否 active，有没有在反复重启
  3. 单实例锁：是不是已经有另一个进程在跑（同 token 双跑会 409 抢更新）
  4. Telegram API：getMe（token 有效性）、getWebhookInfo（是否有 webhook / 冲突 / 积压）
  5. 日志：最近 40 行，找 traceback / 409 Conflict / Unauthorized
  6. 本地轮询实测：真拉一次 getUpdates，看有没有消息、是否 409

用法（用安装好的 venv 解释器，这样能读到 tomli）：

    cd /opt/offload && ./venv/bin/python deploy/bot_diag.py --config /opt/offload/config.toml

或（脚本在源码目录时）：

    python3 deploy/bot_diag.py --config /opt/offload/config.toml

退出码 0 = 没发现问题；1 = 找到明确故障点。
"""

from __future__ import annotations

import argparse
import json
import os
import re
import subprocess
import sys
import urllib.error
import urllib.parse
import urllib.request

API = "https://api.telegram.org/bot{token}/{method}"

# 脚本放在 deploy/ 下：把项目根加进 sys.path，这样才能 import offload（自检第 7 段用）
_HERE = os.path.dirname(os.path.abspath(__file__))
_ROOT = os.path.dirname(_HERE)
if _ROOT not in sys.path:
    sys.path.insert(0, _ROOT)


def load_cfg(path: str) -> dict:
    try:
        import tomllib as toml_mod  # py3.11+
    except ModuleNotFoundError:
        try:
            import tomli as toml_mod  # py3.10
        except ModuleNotFoundError:
            return {"_error": "缺少 tomli/tomllib，无法解析配置（请用 venv 里的 python）"}
    try:
        with open(path, "rb") as fh:
            return toml_mod.load(fh)
    except FileNotFoundError:
        return {"_error": f"配置文件不存在：{path}"}
    except Exception as exc:
        return {"_error": f"配置解析失败：{exc}"}


def sh(cmd: list[str], timeout: int = 15) -> str:
    try:
        p = subprocess.run(cmd, capture_output=True, text=True, timeout=timeout)
        return (p.stdout + p.stderr).strip()
    except Exception as exc:
        return f"<执行失败：{exc}>"


def tg(token: str, method: str, params: dict | None = None) -> dict:
    url = API.format(token=token, method=method)
    data = None
    if params:
        data = urllib.parse.urlencode(params).encode()
    req = urllib.request.Request(url, data=data)
    try:
        with urllib.request.urlopen(req, timeout=20) as resp:
            return json.loads(resp.read().decode())
    except urllib.error.HTTPError as exc:
        body = exc.read().decode("utf-8", "replace")
        try:
            return json.loads(body)
        except Exception:
            return {"ok": False, "error": f"HTTP {exc.code} {body[:200]}"}
    except Exception as exc:
        return {"ok": False, "error": str(exc)}


# 出错时回的 description 直接决定结论，这里把常见几种翻成人话
DESC_HINTS = {
    "Unauthorized": "token 无效/已被 BotFather 撤销 → 去 @BotFather 重新生成，填进 config.toml 后重启",
    "Not Found": "token 无效（或多了空格/引号）",
    "Conflict": "另一个进程/机器正在用同一个 token 轮询 → 先停旧实例（同 token 双跑必然 409）",
    "terminated by other getUpdates request": "同上：有第二个轮询者在抢",
    "Bad Request: chat not found": "bot 从来没被这个 chat 发过消息（先给 bot 发一条 /start）",
    "Forbidden": "bot 被用户拉黑，或群里的权限不足",
}


def hint(text: str) -> str:
    for key, val in DESC_HINTS.items():
        if key.lower() in (text or "").lower():
            return val
    return ""


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(description="机器人不回话体检")
    p.add_argument("--config", default="/opt/offload/config.toml")
    p.add_argument("--service", default="offload")
    args = p.parse_args(argv)

    problems: list[str] = []
    print(f"配置：{args.config}\n")

    # ---------------------------------------------------------------- 1. 配置
    print("== 1. 配置 ==")
    cfg = load_cfg(args.config)
    if cfg.get("_error"):
        print(f"  ✗ {cfg['_error']}")
        return 1
    tg_sec = cfg.get("telegram") or {}
    token = str(tg_sec.get("token") or "").strip()
    bind = str(tg_sec.get("bind_code") or "").strip()
    masked = (token[:6] + "…" + token[-4:]) if len(token) > 12 else ("<空>" if not token else token)
    print(f"  token      : {masked}")
    print(f"  bind_code  : {'已设置' if bind else '未设置（/bind 会失败）'}")
    policy = cfg.get("policy") or {}
    print(f"  upload_enabled : {policy.get('upload_enabled', True)}")
    daemon = cfg.get("daemon") or {}
    data_dir = str(daemon.get("data_dir") or "/opt/offload/data")
    print(f"  data_dir   : {data_dir}")
    if not token:
        print("  ✗ token 为空 → validate() 直接拒绝启动，服务必然是 failed")
        problems.append("telegram.token 未填")
    else:
        if not re.match(r"^\d{5,10}:[A-Za-z0-9_-]{20,}$", token):
            print("  ✗ token 格式不对（应为 123456:ABC-DEF...，注意不要带引号/空格）")
            problems.append("telegram.token 格式不对")
    if not bind:
        problems.append("telegram.bind_code 未填（无法 /bind）")

    # ---------------------------------------------------------------- 2. 服务
    print("\n== 2. systemd 服务 ==")
    for unit in (args.service, "offload-qbt"):
        active = sh(["systemctl", "is-active", unit])
        enabled = sh(["systemctl", "is-enabled", unit])
        print(f"  {unit}: active={active or '?'} enabled={enabled or '?'}")
        if unit == args.service and active != "active":
            problems.append(f"{unit} 未运行（{active}）")
    print("  最近 8 行状态：")
    for line in sh(["systemctl", "status", args.service, "--no-pager", "-n", "8"]).splitlines()[:12]:
        print("    " + line)

    # ---------------------------------------------------------------- 3. 单实例锁
    print("\n== 3. 单实例锁 ==")
    lock = os.path.join(data_dir, "offload.lock")
    if os.path.isfile(lock):
        try:
            pid_text = open(lock, "r", encoding="utf-8", errors="replace").read().strip()
        except OSError as exc:
            pid_text = f"<读取失败 {exc}>"
        print(f"  {lock} → pid={pid_text or '(空)'}")
        if pid_text.isdigit():
            alive = os.path.isdir(f"/proc/{pid_text}")
            print(f"  pid {pid_text} {'仍在运行' if alive else '已退出（锁内容是残留，不影响启动）'}")
            if alive:
                cmdline = ""
                try:
                    cmdline = open(f"/proc/{pid_text}/cmdline", "rb").read().replace(b"\0", b" ").decode()
                except OSError:
                    pass
                print(f"  该进程：{cmdline.strip() or '?'}")
    else:
        print("  没有锁文件（服务从未成功启动过，或用了 --no-lock）")

    # 有没有非 systemd 的 offload 进程（手跑的 python -m offload 最容易造成 409）
    pids = sh(["pgrep", "-af", "python.*-m offload"])
    ours = [ln for ln in pids.splitlines() if ln.strip()]
    print(f"  匹配 `python -m offload` 的进程：{len(ours)} 条")
    for ln in ours[:6]:
        print("    " + ln)
    if len(ours) > 1:
        print("  ⚠ 有多个 offload 进程：同 token 双跑必然 409，先停掉手跑的那个")
        problems.append(f"存在 {len(ours)} 个 offload 进程（可能双跑抢 Telegram 更新）")

    if not token:
        print("\n== 结论 ==")
        print("  ✗ 先填 telegram.token（@BotFather 获取），然后 systemctl restart offload")
        return 1

    # ---------------------------------------------------------------- 4. Telegram API
    print("\n== 4. Telegram API ==")
    me = tg(token, "getMe")
    if me.get("ok"):
        r = me.get("result") or {}
        print(f"  ✓ getMe: @{r.get('username')} (id={r.get('id')})")
    else:
        desc = str(me.get("description") or me.get("error"))
        print(f"  ✗ getMe 失败：{desc}")
        h = hint(desc)
        if h:
            print(f"    → {h}")
        problems.append(f"token 被 Telegram 拒绝：{desc}")
        if desc.lower().startswith("unauthorized") or "not found" in desc.lower():
            print("\n== 结论 ==")
            print("  ✗ token 无效：修正 token → systemctl restart offload")
            return 1

    wh = tg(token, "getWebhookInfo")
    if wh.get("ok"):
        r = wh.get("result") or {}
        print(f"  webhook url      : {r.get('url') or '(未设置，正确：长轮询模式)'}")
        print(f"  pending_updates  : {r.get('pending_update_count')}")
        if r.get("last_error_message"):
            print(f"  last_error       : {r.get('last_error_message')}")
            print(f"    → {hint(str(r.get('last_error_message')))}")
        if r.get("url"):
            print("  ✗ 设置了 webhook → 长轮询收不到任何更新（start_polling 会 delete_webhook，")
            print("    但若服务没跑起来就没人删）→ systemctl restart offload 或手动 deleteWebhook")
            problems.append("存在 webhook，与长轮询冲突")

    # ---------------------------------------------------------------- 5. 日志
    print("\n== 5. journalctl 最近 40 行 ==")
    log = sh(["journalctl", "-u", args.service, "-n", "40", "--no-pager"])
    found = []
    for line in log.splitlines():
        mark = ""
        low = line.lower()
        for key in ("409", "conflict", "unauthorized", "traceback", "error", "配置错误", "exception", "invalid token"):
            if key in low:
                mark = "  ←"
                found.append(line.strip())
                break
        print("    " + line + mark)
    if found:
        print(f"  以上 {len(found)} 行含错误关键词（带 ←）")

    # 轮询是否真的启动过：这一行是"bot 在工作"的最直接证据
    key_lines = {
        "Bot 开始长轮询": "✓ 轮询已启动（bot 在工作）",
        "启动重排": "✓ 进程启动过（有排队任务被重排）",
        "注册命令菜单失败": "⚠ 命令菜单注册失败（不影响收发）",
        "收到退出信号": "⚠ 进程曾收到退出信号（可能刚被重启）",
    }
    hits = {k: v for k, v in key_lines.items() if k in log}
    for k, v in hits.items():
        print(f"  {v}")
    if "Bot 开始长轮询" not in log and log and "No entries" not in log:
        print("  ✗ 日志里找不到「Bot 开始长轮询」：bot 很可能根本没进入轮询阶段")
        problems.append("bot 未进入长轮询（看上面的错误行）")

    # ---------------------------------------------------------------- 6. 本地轮询实测
    print("\n== 6. 实测 getUpdates（不带 offset，只看有没有积压/冲突）==")
    upd = tg(token, "getUpdates", {"timeout": "0", "limit": "10"})
    if upd.get("ok"):
        res = upd.get("result") or []
        print(f"  ✓ 拉取成功，积压 {len(res)} 条更新")
        for u in res[:5]:
            msg = u.get("message") or {}
            text = (msg.get("text") or "")[:40].replace("\n", " ")
            who = (msg.get("from") or {}).get("username") or (msg.get("from") or {}).get("id")
            print(f"    update_id={u.get('update_id')} from={who} text={text!r}")
        if not res:
            print("    积压为 0：说明轮询者把消息都消费掉了（服务在跑，问题在回复逻辑/异常）")
        msgs = [u for u in res if (u.get("message") or {}).get("chat")]
        if msgs:
            chats = {(u["message"]["chat"].get("id"), u["message"]["chat"].get("type")) for u in msgs}
            print(f"  出现过的 chat：{sorted(chats)}")
    else:
        desc = str(upd.get("description") or upd.get("error"))
        print(f"  ✗ getUpdates 失败：{desc}")
        h = hint(desc)
        if h:
            print(f"    → {h}")
        if "conflict" in desc.lower() or "terminated" in desc.lower():
            print("    注意：如果 offload 服务正在正常轮询，这条也会 409——")
            print("    先 systemctl stop offload 再跑本脚本，结论才干净")
        else:
            problems.append(f"getUpdates 失败：{desc}")

    # ---------------------------------------------------------------- 7. 依赖与导入自检
    print("\n== 7. 依赖与导入自检 ==")
    try:
        import aiogram
        import aiohttp

        print(f"  ✓ aiogram {aiogram.__version__} / aiohttp {aiohttp.__version__}")
    except Exception as exc:
        print(f"  ✗ 依赖导入失败：{exc}")
        problems.append(f"依赖缺失：{exc}")
    try:
        import offload
        from offload import bot as _bot, worker as _worker

        print(f"  ✓ offload {getattr(offload, '__version__', '?')} 可导入"
              f"（bot={hasattr(_bot, 'BotApp')} worker={hasattr(_worker, 'Worker')}）")
    except Exception as exc:
        print(f"  ✗ offload 导入失败：{exc}")
        print("    → 说明当前 python 解释器的 sys.path 里没有 offload 包：")
        print("      用 `cd /opt/offload && ./venv/bin/python deploy/bot_diag.py ...`")
        problems.append(f"offload 包导入失败：{exc}")

    # ---------------------------------------------------------------- 结论
    print("\n== 结论 ==")
    if problems:
        for i, pr in enumerate(problems, 1):
            print(f"  ✗ {pr}")
        print("\n  按上面 ✗ 逐条处理，然后 systemctl restart offload")
        return 1
    print("  ✓ 没发现配置/平台层问题。")
    print("    若仍是发了没反应，重点看：")
    print("      1) 是否已 /bind（未绑定时只有第一条会提示「未授权」，之后 60s 静默一次）")
    print("      2) journalctl -u offload -f 发一条 /menu，观察有没有异常堆栈")
    return 0


if __name__ == "__main__":
    sys.exit(main())
