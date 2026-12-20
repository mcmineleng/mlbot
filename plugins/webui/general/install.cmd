@echo off
rem webui 安装脚本（Windows）
rem 由框架在解压插件包后以 cmd /C 执行，工作目录 cwd = 包内容根目录，框架注入：
rem   PLUGIN_INSTALL_DIR  目标安装目录（插件加载器读其下 manifest.toml / webui.exe）
rem   PLUGIN_TEMP_DIR / PLUGIN_ID / PLUGIN_NAME / PLUGIN_AUTHOR / PLUGIN_DESC
rem   PLUGIN_DESCFILE / PLUGIN_START_CMD / PLUGIN_STOP_CMD / PLUGIN_RESTART_CMD
rem   PLUGIN_RELOAD_CMD / ARCH / SYSTEM / KERNEL
rem
rem 包内布局：general\manifest.toml、webui-<host-triple>\webui.exe
rem 本脚本把二者安放到 PLUGIN_INSTALL_DIR 根。

setlocal enabledelayedexpansion

if "%PLUGIN_INSTALL_DIR%"=="" (
  echo [webui install] PLUGIN_INSTALL_DIR 未注入 1>&2
  exit /b 1
)
if not exist "%PLUGIN_INSTALL_DIR%" mkdir "%PLUGIN_INSTALL_DIR%"

rem 找二进制：webui-<triple>\webui.exe
set "BIN="
for /d %%D in (webui-*) do (
  if exist "%%D\webui.exe" set "BIN=%%D\webui.exe"
)
if "%BIN%"=="" (
  echo [webui install] 未找到 webui-*\webui.exe 1>&2
  exit /b 1
)
copy /Y "%BIN%" "%PLUGIN_INSTALL_DIR%\webui.exe" >nul
if errorlevel 1 exit /b 1

if exist "general\manifest.toml" (
  copy /Y "general\manifest.toml" "%PLUGIN_INSTALL_DIR%\manifest.toml" >nul
) else (
  echo [webui install] 未找到 general\manifest.toml 1>&2
  exit /b 1
)
if errorlevel 1 exit /b 1

rem 语言包：i18n\*.mp -> <安装目录>\i18n\，框架 i18n 会按插件 id 从这里加载
if exist "i18n\*.mp" (
  if not exist "%PLUGIN_INSTALL_DIR%\i18n" mkdir "%PLUGIN_INSTALL_DIR%\i18n"
  copy /Y "i18n\*.mp" "%PLUGIN_INSTALL_DIR%\i18n\" >nul
)

echo [webui install] 已安装到 %PLUGIN_INSTALL_DIR%
endlocal
