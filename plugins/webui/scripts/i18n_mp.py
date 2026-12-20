#!/usr/bin/env python3
"""把 webui 插件的可读 toml 语言源编码成框架运行时读的 <lang>.mp。

与 daemon/build.rs 的编码约定一致：MessagePack 的 map<string, string>。
key 不带命名空间前缀，框架加载插件 mp 时会自动补 "plugin.webui."。

用法：
    python3 scripts/i18n_mp.py <源目录> <输出目录>
例：
    python3 scripts/i18n_mp.py i18n i18n            # 就地刷新仓库里的 mp
    python3 scripts/i18n_mp.py i18n outputs/i18n    # 构建时输出到产物目录
"""
import pathlib
import struct
import sys
import tomllib


def mp_str(s: str) -> bytes:
    b = s.encode("utf-8")
    n = len(b)
    if n <= 31:
        return bytes([0xA0 | n]) + b
    if n <= 255:
        return b"\xd9" + bytes([n]) + b
    return b"\xda" + struct.pack(">H", n) + b


def mp_map(m: dict) -> bytes:
    n = len(m)
    out = bytes([0x80 | n]) if n <= 15 else b"\xde" + struct.pack(">H", n)
    for k in sorted(m):
        out += mp_str(k) + mp_str(m[k])
    return out


def main() -> int:
    if len(sys.argv) != 3:
        print(__doc__, file=sys.stderr)
        return 2
    src, dst = pathlib.Path(sys.argv[1]), pathlib.Path(sys.argv[2])
    merged: dict[str, dict[str, str]] = {}
    for f in sorted(src.glob("*.toml")):
        doc = tomllib.loads(f.read_text(encoding="utf-8"))
        for lang, table in doc.items():
            bucket = merged.setdefault(lang, {})
            for k, v in table.items():
                if "." not in k or not isinstance(v, str):
                    raise ValueError(f"{f}: [{lang}] 的 {k!r} 必须是带 '.' 的扁平字符串键")
                bucket[k] = v
    dst.mkdir(parents=True, exist_ok=True)
    for lang, kv in merged.items():
        (dst / f"{lang}.mp").write_bytes(mp_map(kv))
        print(f"[webui i18n] {lang}: {len(kv)} keys -> {dst / (lang + '.mp')}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
