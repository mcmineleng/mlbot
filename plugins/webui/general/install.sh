#!/bin/sh
# webui 安装脚本（Unix）
#
# 由框架在解压插件包后执行，工作目录 cwd = 包内容根目录，框架注入：
#   PLUGIN_TEMP_DIR     解压临时目录
#   PLUGIN_INSTALL_DIR  目标安装目录（插件加载器会读其下的 manifest.toml / webui）
#   PLUGIN_ID / PLUGIN_NAME / PLUGIN_AUTHOR / PLUGIN_DESC / PLUGIN_DESCFILE
#   PLUGIN_START_CMD / PLUGIN_STOP_CMD / PLUGIN_RESTART_CMD / PLUGIN_RELOAD_CMD
#   ARCH / SYSTEM / KERNEL
#
# 包内布局：
#   general/manifest.toml            清单
#   webui-<host-triple>/webui        按架构编译的二进制
# 本脚本把二者安放到 PLUGIN_INSTALL_DIR 根，使插件加载器
# （读 <根目录>/manifest.toml，start="webui" 找根目录二进制）能直接加载。

set -eu

: "${PLUGIN_INSTALL_DIR:?PLUGIN_INSTALL_DIR 未注入}"
dest="$PLUGIN_INSTALL_DIR"
mkdir -p "$dest"

# 找二进制：包内形如 webui-aarch64-unknown-linux-gnu/webui。
# 不用 ARCH/SYSTEM/KERNEL 拼目录名（拼不出 triple 里的 vendor 段），直接 glob 匹配。
bin=""
for d in webui-*/; do
    if [ -f "${d}webui" ]; then
        bin="${d}webui"
        break
    fi
done
if [ -z "$bin" ]; then
    echo "[webui install] 未找到 webui-*/webui 二进制" >&2
    exit 1
fi
cp -f "$bin" "$dest/webui"
chmod 755 "$dest/webui"

# 清单：general/manifest.toml -> 根目录 manifest.toml
if [ -f general/manifest.toml ]; then
    cp -f general/manifest.toml "$dest/manifest.toml"
else
    echo "[webui install] 未找到 general/manifest.toml" >&2
    exit 1
fi

# 语言包：i18n/*.mp -> <安装目录>/i18n/，框架 i18n 会按插件 id 从这里加载
if [ -d i18n ]; then
    mkdir -p "$dest/i18n"
    cp -f i18n/*.mp "$dest/i18n/" 2>/dev/null || true
fi

echo "[webui install] 已安装到 $dest"
