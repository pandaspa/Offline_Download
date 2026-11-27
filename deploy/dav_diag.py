#!/usr/bin/env python3
"""WebDAV 写入诊断：在真实网盘上跑一组 PUT 变体，找出"MKCOL 成功但 PUT 500"卡在哪。

背景：某些网盘（尤其带网关/缓存层的托管盘，如响应头里的 `cache-status: SyncArk`）
网页端上传正常，但 WebDAV 的 PUT 返回 SabreDAV 兜底文案
`<d:error><d:responsedescription>The request could not be completed</d:responsedescription></d:error>`
（没有 <d:exception>，真因被网关吞掉）。这类 500 只能靠变换请求特征来二分。

只依赖标准库（http.client），不需要 aiohttp/tomli，VPS 上可直接跑。

用法（密码走环境变量，别进 shell 历史）：

    DAV_USER='u' DAV_PASS='p' python3 deploy/dav_diag.py \
        --base https://dav.example.com/webdav --dir offload

可选：
    --insecure      跳过 TLS 校验（自签证书）
    --keep          保留探针文件（默认删除）；想在网页端核对时用
    --timeout 30

输出三块，按这个顺序看：
    1. 连通性 + 目录到底建没建（PROPFIND 核实，别信 MKCOL 的返回码）
    2. PUT 变体（关键）
    3. 服务端视角的目录清单（和网页对照，区分"没写进去"和"网页没刷新"）

退出码 0 = 至少一种变体成功（客户端可对齐）；1 = 全部失败（网盘侧限制）。
"""

from __future__ import annotations

import argparse
import base64
import http.client
import os
import re
import ssl
import sys
from urllib.parse import quote, urlsplit

PAYLOAD = b"offload dav diag\n"
BROWSER_UA = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
    "(KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36"
)
PROBE_DIR = "davdiag"

_HREF_RE = re.compile(rb"<[^>:]*:?href[^>]*>(.*?)</", re.IGNORECASE)


class Conn:
    """极简 WebDAV 客户端：每次请求新建连接（探针次数少，省得管复用）。"""

    def __init__(self, base: str, user: str, password: str, *, insecure: bool) -> None:
        parts = urlsplit(base)
        self.scheme = parts.scheme
        self.host = parts.hostname or ""
        self.port = parts.port
        self.prefix = parts.path.rstrip("/")
        self.user = user
        self.password = password
        self.ctx = (
            ssl._create_unverified_context() if insecure else ssl.create_default_context()
        )

    def path_of(self, rel: str) -> str:
        rel = rel.strip("/")
        if not rel:
            # 末尾斜杠在部分实现里会被当成另一个（不存在的）路径
            return quote(self.prefix) or "/"
        return quote(f"{self.prefix}/{rel}", safe="/")

    def auth_header(self) -> dict[str, str]:
        if not self.user and not self.password:
            return {}
        raw = f"{self.user}:{self.password}".encode()
        return {"Authorization": "Basic " + base64.b64encode(raw).decode()}

    def request(
        self,
        method: str,
        rel: str,
        *,
        body: bytes | None = None,
        headers: dict[str, str] | None = None,
        timeout: float = 30,
        chunked: bool = False,
    ) -> tuple[int, dict[str, str], bytes]:
        if self.scheme == "https":
            conn: http.client.HTTPConnection = http.client.HTTPSConnection(
                self.host, self.port, timeout=timeout, context=self.ctx
            )
        else:
            conn = http.client.HTTPConnection(self.host, self.port, timeout=timeout)
        hdrs = {"User-Agent": "offload-davdiag/1.0", **self.auth_header()}
        hdrs.update(headers or {})
        if body is not None and not chunked:
            hdrs["Content-Length"] = str(len(body))
        if chunked:
            hdrs.pop("Content-Length", None)
        try:
            conn.putrequest(method, self.path_of(rel), skip_accept_encoding=True)
            for k, v in hdrs.items():
                conn.putheader(k, v)
            if chunked:
                conn.putheader("Transfer-Encoding", "chunked")
            conn.endheaders()
            if body is not None:
                if chunked:
                    conn.send(b"%x\r\n" % len(body) + body + b"\r\n0\r\n\r\n")
                else:
                    conn.send(body)
            resp = conn.getresponse()
            data = resp.read(8192)
            return resp.status, {k.lower(): v for k, v in resp.getheaders()}, data
        finally:
            conn.close()

    def list_dir(self, rel: str, timeout: float) -> tuple[int, list[str]]:
        """PROPFIND Depth:1 → [(状态, href 列表)]，用来核实"目录/文件到底存不存在"。"""
        status, _h, body = self.request(
            "PROPFIND",
            rel,
            headers={"Depth": "1", "Content-Type": "application/xml"},
            body=(
                b'<?xml version="1.0"?><D:propfind xmlns:D="DAV:"><D:prop><D:resourcetype/>'
                b"<D:getcontentlength/></D:prop></D:propfind>"
            ),
            timeout=timeout,
        )
        hrefs: list[str] = []
        for raw in _HREF_RE.findall(body):
            text = raw.decode("utf-8", "replace").strip()
            if text:
                hrefs.append(text)
        return status, hrefs

    def privileges(self, rel: str, timeout: float) -> tuple[int, str]:
        """PROPFIND current-user-privilege-set：服务端**声称**这个账号有什么权限。

        这是最省事的一条判据：只读挂载/只读分享链接通常只给 read，
        而网页端走的是另一套 API，所以"网页能上传、WebDAV 不能"完全自洽。
        """
        status, _h, body = self.request(
            "PROPFIND",
            rel,
            headers={"Depth": "0", "Content-Type": "application/xml"},
            body=(
                b'<?xml version="1.0"?><D:propfind xmlns:D="DAV:"><D:prop>'
                b"<D:current-user-privilege-set/></D:prop></D:propfind>"
            ),
            timeout=timeout,
        )
        text = body.decode("utf-8", "replace")
        privs = sorted(set(re.findall(r"<[^>]*privilege>\s*<[^>]*:?(\w+)\s*/?>", text)))
        if not privs:
            privs = sorted(set(re.findall(r"<D:(\w+)\s*/>", text)) - {"prop", "privilege"})
        if not privs:
            # 服务端没实现这个属性（或直接返回了 multistatus 里的 href）：
            # 交给调用方显示原始片段的截断，别当成"只有 read"来误判
            return status, ""
        return status, ", ".join(privs)


def brief(body: bytes, limit: int = 260) -> str:
    text = body.decode("utf-8", "replace").replace("\n", " ").strip()
    return text[:limit] + ("…" if len(text) > limit else "")


def ok(status: int) -> bool:
    return 200 <= status < 300


VARIANTS: list[tuple[str, str, str, dict[str, str], bool, bytes]] = [
    ("baseline", "最小 PUT（无 Content-Type）", "a.txt", {}, False, PAYLOAD),
    ("zero", "0 字节 PUT（排除体积/配额限制）", "k.bin", {}, False, b""),
    ("octet", "Content-Type: application/octet-stream", "b.txt",
     {"Content-Type": "application/octet-stream"}, False, PAYLOAD),
    ("text-plain", "Content-Type: text/plain", "c.txt",
     {"Content-Type": "text/plain"}, False, PAYLOAD),
    ("browser-ua", "换浏览器 User-Agent（网关常按 UA 拦非浏览器客户端）", "d.txt",
     {"User-Agent": BROWSER_UA}, False, PAYLOAD),
    ("expect-100", "Expect: 100-continue", "e.txt",
     {"Expect": "100-continue"}, False, PAYLOAD),
    ("chunked", "无 Content-Length，chunked 上传", "f.txt", {}, True, PAYLOAD),
    ("no-ua", "完全不带 User-Agent", "g.txt", {"User-Agent": ""}, False, PAYLOAD),
    ("xhr", "X-Requested-With: XMLHttpRequest（模拟网页客户端）", "h.txt",
     {"X-Requested-With": "XMLHttpRequest", "User-Agent": BROWSER_UA}, False, PAYLOAD),
    ("ext-bin", "改成 .bin 扩展名（排除扩展名白名单）", "i.bin", {}, False, PAYLOAD),
    ("1mb", "1MB 请求体（排除只接受大文件的限制）", "j.bin", {}, False,
     b"x" * (1024 * 1024)),
    ("8mb", "8MB 请求体（找单请求体积上限）", "l.bin", {}, False,
     b"x" * (8 * 1024 * 1024)),
    ("webdav-root", "写到 WebDAV 根（不在 remote_dir 下）", "davdiag-root.txt", {}, False,
     PAYLOAD),
    ("offload-root", "写到 remote_dir 根（不在探针子目录）", "davdiag-offload-root.txt",
     {"Content-Type": "application/octet-stream"}, False, PAYLOAD),
]


def load_webdav_config(path: str) -> dict[str, str]:
    """从 offload 的 config.toml 取 [webdav] 段（免得把密码贴到命令行/历史里）。"""
    try:
        import tomllib as toml
    except ModuleNotFoundError:
        try:
            import tomli as toml  # Python 3.10
        except ModuleNotFoundError as exc:
            raise SystemExit(
                "读取 --config 需要 Python 3.11+（tomllib）或安装 tomli；"
                "也可以用 --base/--user/--password 手动传"
            ) from exc
    try:
        with open(path, "rb") as fh:
            data = toml.load(fh)
    except OSError as exc:
        raise SystemExit(f"读不到配置文件：{exc}") from exc
    except Exception as exc:
        raise SystemExit(f"解析配置失败：{exc}") from exc
    webdav = data.get("webdav") or {}
    if not isinstance(webdav, dict):
        raise SystemExit("[webdav] 段格式不对")
    return {
        "base": str(webdav.get("base_url", "") or ""),
        "dir": str(webdav.get("remote_dir", "") or "").strip("/"),
        "user": str(webdav.get("username", "") or ""),
        "password": str(webdav.get("password", "") or ""),
    }


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(description="WebDAV 写入诊断（PUT 变体二分）")
    p.add_argument("--config", default="",
                   help="从 config.toml 读取 [webdav]（base_url/username/password/remote_dir）")
    p.add_argument("--base", default="",
                   help="base_url，例如 https://dav.example.com/webdav（也可由 --config 提供）")
    p.add_argument("--dir", default=None, help="remote_dir（默认取 config 或 offload）")
    p.add_argument("--user", default=os.environ.get("DAV_USER", ""))
    p.add_argument("--password", default=os.environ.get("DAV_PASS", ""))
    p.add_argument("--insecure", action="store_true", help="跳过 TLS 证书校验")
    p.add_argument("--keep", action="store_true", help="保留探针文件（默认删除）")
    p.add_argument("--timeout", type=float, default=30.0)
    p.add_argument("--quick", action="store_true",
                   help="只跑 4 种关键变体（换账号/快速复测时用）")
    args = p.parse_args(argv)

    cfg: dict[str, str] = {}
    if args.config:
        cfg = load_webdav_config(args.config)
    base = args.base or cfg.get("base", "")
    if not base:
        p.error("必须提供 --base 或 --config")
    dir_ = args.dir if args.dir is not None else (cfg.get("dir") or "offload")
    user = args.user or cfg.get("user", "")
    password = args.password or cfg.get("password", "")

    conn = Conn(base, user, password, insecure=args.insecure)
    pre = dir_.strip("/")
    print(f"目标：{base}   remote_dir={pre or '/'}")
    if args.config:
        print(f"配置：{args.config}（账号 {user or '未填'}）")
    if not user:
        print("提示：未提供用户名（--user / DAV_USER / --config），若网盘要求鉴权会全部 401")

    def full(rel: str) -> str:
        rel = rel.strip("/")
        return f"{pre}/{rel}" if pre else rel

    print("\n== 连通性 ==")
    try:
        st, _h, b = conn.request("PROPFIND", full(""), headers={"Depth": "0"},
                                 timeout=args.timeout)
        print(f"  PROPFIND /{pre or ''} → {st}")
        # 打印服务端返回的 href：base_url 少写/多写账号路径时，MKCOL 可能过、PUT 却 500
        m = re.search(rb"<[^>]*href[^>]*>([^<]+)</", b or b"")
        if m:
            print(f"  服务端根 href：{m.group(1).decode('utf-8', 'replace')}")
        if st in (401, 403):
            print("  鉴权失败，后续无意义（检查账号密码/令牌）")
            return 1
    except Exception as exc:
        print(f"  ！连接失败：{exc}")
        return 1

    print("\n== 建目录并核实（不信 MKCOL 的返回码，用 PROPFIND 验）==")
    # 必须父→子：先 remote_dir 再探针子目录，否则 MKCOL 409、后续 PUT 全 409
    for target in [full("").rstrip("/"), full(PROBE_DIR)]:
        if not target:
            continue
        try:
            st, _h, b = conn.request("MKCOL", target, timeout=args.timeout)
            mark = "✓" if st in (200, 201, 405) else "✗"
            print(f"  {mark} MKCOL /{target} → {st}{'（已存在 405）' if st == 405 else ''}")
            if st == 409:
                print("     409 = 父目录缺失：检查 --base / --dir 是否对应网盘上真实存在的路径")
        except Exception as exc:
            print(f"  ✗ MKCOL /{target} → 异常 {exc}")
    try:
        st, hrefs = conn.list_dir(full(""), args.timeout)
        print(f"  PROPFIND /{pre or ''} (Depth:1) → {st}，共 {len(hrefs)} 项")
        for h in hrefs[:12]:
            print(f"      {h}")
        joined = " ".join(hrefs)
        has_probe = f"/{PROBE_DIR}" in joined or f"/{PROBE_DIR}/" in joined
        if st == 207 and len(hrefs) <= 1:
            # 只回自己的 href：这个实现不支持 Depth:1 列举，别据此下结论
            print("  - 服务端未返回任何子项（不支持 Depth:1 列举），无法用清单核实")
        elif st == 207 and has_probe:
            print(f"  ✓ 探针目录 {PROBE_DIR}/ 确实建出来了（服务端清单可见）")
        elif st == 207:
            print(f"  ✗ 探针目录 {PROBE_DIR}/ 未出现在清单里：MKCOL 回了成功码，但服务端没有这个目录")
            print("    → 网关吞了 MKCOL：写入通道（MKCOL 与 PUT）都被拦，需找网盘方开通 dav 写权限")
    except Exception as exc:
        print(f"  ✗ 列目录失败：{exc}")

    print("\n== 权限（服务端声称的 current-user-privilege-set）==")
    for label, rel in (("remote_dir", full("")), ("WebDAV 根", "")):
        try:
            st, privs = conn.privileges(rel, args.timeout)
            print(f"  /{rel or ''} → {st}  权限：{privs or '（服务端未返回）'}")
            if st in (200, 207) and privs:
                write_like = re.search(r"\b(write|bind|unbind|mkcol|write-content|write-properties)\b", privs)
                if not write_like and "read" in privs:
                    print("    → 只有 read：这是**只读**的 WebDAV 挂载/分享，PUT 必然失败")
        except Exception as exc:
            print(f"  /{rel or ''} → 异常 {exc}")

    print("\n== PUT 变体（关键）==")
    variants = VARIANTS
    if args.quick:
        keep = {"baseline", "zero", "octet", "webdav-root"}
        variants = [v for v in VARIANTS if v[0] in keep]
        print(f"  （快速模式：只跑 {len(variants)} 种）")
    results: list[tuple[str, bool, str]] = []
    for name, desc, rel, extra, chunked, body in variants:
        target = full(rel)
        try:
            st, hdrs, resp = conn.request(
                "PUT", target, body=body, headers=extra,
                timeout=args.timeout, chunked=chunked,
            )
            good = ok(st)
            note = ""
            if not good:
                if (ra := hdrs.get("retry-after")) is not None:
                    note += f" [retry-after={ra}]"
                note += " " + brief(resp)
            else:
                note = ""
            results.append((name, good, f"{st}{note}"))
            print(f"  {'✓' if good else '✗'} {name:<13} {st}{note}\n      {desc}")
        except Exception as exc:
            results.append((name, False, f"异常 {exc}"))
            print(f"  ✗ {name:<13} 异常 {exc}\n      {desc}")

    print("\n== 覆盖写（同路径 PUT 两次）==")
    overwrite_rel = full(f"{PROBE_DIR}/overwrite.txt")
    try:
        st1, _h, _b = conn.request("PUT", overwrite_rel, body=PAYLOAD, timeout=args.timeout)
        st2, _h, b2 = conn.request(
            "PUT", overwrite_rel, body=PAYLOAD + b"x", timeout=args.timeout
        )
        print(f"  第一次 {st1} / 第二次 {st2}"
              + ("" if ok(st1) and ok(st2) else "  " + brief(b2)))
    except Exception as exc:
        print(f"  异常 {exc}")

    print("\n== 服务端视角的目录清单（和网页对照）==")
    for rel in (full(PROBE_DIR), full("")):
        try:
            st, hrefs = conn.list_dir(rel, args.timeout)
            print(f"  /{rel or ''} → {st}")
            for h in hrefs[:15]:
                print(f"      {h}")
            if len(hrefs) > 15:
                print(f"      …还有 {len(hrefs) - 15} 项")
        except Exception as exc:
            print(f"  /{rel} → 异常 {exc}")

    if not args.keep:
        print("\n== 清理 ==")
        for rel in (
            full(f"{PROBE_DIR}/overwrite.txt"),
            *[full(r) for _n, _d, r, _e, _c, _b in VARIANTS],
            full(PROBE_DIR),
        ):
            try:
                conn.request("DELETE", rel, timeout=min(args.timeout, 15))
            except Exception:
                pass
        print("  已尽力删除探针文件（--keep 可保留）")
    else:
        print("\n== 保留探针文件（--keep）：去网页端核对是否存在 ==")

    passed = [r for r in results if r[1]]
    print("\n== 结论 ==")
    if passed:
        names = ", ".join(n for n, _okv, _s in passed)
        print(f"  有 {len(passed)} 种变体成功：{names}")
        print("  → 客户端对齐成功的那种请求特征即可（把这份输出贴回来，改 webdav.py）")
        return 0
    print("  全部 PUT 变体失败：网盘侧不允许 WebDAV 写入（与客户端实现无关）")
    print("  → 网页能上传、WebDAV 不行 = dav 写入通道被单独禁用/网关拦截，找网盘方开通")
    return 1


if __name__ == "__main__":
    sys.exit(main())
