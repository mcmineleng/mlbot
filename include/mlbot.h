/* mlbot Wasm 插件 ABI —— C/C++ 及其他语言裸调接口。
 *
 * 对应 Rust SDK：/sdk（mlbot_plugin_sdk）。两者必须与 daemon/src/wasm/abi.rs 对齐。
 *
 * ── 约定 ───────────────────────────────────────────────────────────────
 *  - 字符串跨边界：UTF-8，ptr + len。ptr 为 Wasm 线性内存地址（i64 承载，实际高 32 位为 0），
 *    len 为字节数（i32）。
 *  - 宿主返回字符串：打包成单个 i64 —— 高 32 位 = len，低 32 位 = ptr；空串为 0。
 *    用 MLBOT_RET_LEN/MLBOT_RET_PTR 拆。返回的字符串内存由宿主管理（在本次调用内有效）。
 *  - 返回 int32_t 的函数：0 成功，非 0 失败（具体码见各函数）。
 *  - 事件分量大小写：接收(事件)组件大写 Plain/At/Image；发送组件小写 plain/at/image。
 *  - UMO：platform:message_type:session_id，本版 platform 仅 "onebotv11"。
 *
 * ── 两个方向 ───────────────────────────────────────────────────────────
 *  [导入] 插件调用宿主：下面 mlbot_* 函数（Wasm import module "mlbot"）。
 *  [导出] 宿主调用插件：plugin_main / plugin_stop / plugin_reload /
 *         plugin_event_message / plugin_event_command / plugin_event_log / plugin_bus。
 *         插件必须用对应语言导出这些符号（宏/样板见 SDK）。
 */
#ifndef MLBOT_H
#define MLBOT_H

#include <stdint.h>
#include <stddef.h>

#ifdef __cplusplus
extern "C" {
#endif

/* ---- 返回值打包：i64 = (len:u32 << 32) | (ptr:u32) ---- */
#define MLBOT_RET_PTR(r)  ((uint32_t)((uint64_t)(r) & 0xFFFFFFFFu))
#define MLBOT_RET_LEN(r)  ((uint32_t)(((uint64_t)(r) >> 32) & 0xFFFFFFFFu))

/* =====================================================================
 * 一、生命周期 / 控制（导入）
 * ===================================================================== */

/* 插件导出（宿主调用）：实现者需按此签名导出。 */
int32_t plugin_main(int64_t cmdline_ptr, int32_t cmdline_len); /* 主循环，返回退出码 */
void    plugin_stop(void);                                     /* 收尾信号，main 应据此返回 */
int32_t plugin_reload(void);                                   /* 自定义重载，0 成功 */

/* 宿主导出（插件调用）：控制其他插件。 */
int32_t mlbot_start(const char* name_ptr, int32_t name_len,
                    const char* cmd_ptr,  int32_t cmd_len);
int32_t mlbot_stop(const char* name_ptr, int32_t name_len);
int32_t mlbot_restart(const char* name_ptr, int32_t name_len);
int32_t mlbot_reload(const char* name_ptr, int32_t name_len);

/* =====================================================================
 * 二、声明式订阅（导入）
 * ===================================================================== */

/* register(decl_json_ptr, decl_json_len) -> int32（0 成功）。
 * decl JSON: {commands:[], listen_message:bool, listen_log:{scope,plugin_id?},
 *             http_routes:[{path,kind,mode}], ws_routes:[...]} */
int32_t mlbot_register(int64_t decl_ptr, int32_t decl_len);

/* =====================================================================
 * 三、消息（导入）
 * ===================================================================== */

/* message_send(OutMessage_json_ptr, len) -> i64 打包 (msg_id 串)；失败返回 0。
 * OutMessage: {umo, message:[{type小写,...}]} */
int64_t mlbot_message_send(int64_t ptr, int32_t len);

/* query_log / query_message(QueryCond_json_ptr, len) -> i64 打包(JSON 数组串)。
 * QueryCond: {umo?,sender?,keyword?,regex?,level?,target?,direction?,time_from?,time_to?,limit?,before?}
 * message 返回 [{type:"receive"|"send", data:{...}}, ...] */
int64_t mlbot_query_log(int64_t ptr, int32_t len);
int64_t mlbot_query_message(int64_t ptr, int32_t len);

/* =====================================================================
 * 四、配置 / KV（导入，scope 显式：framework | plugin:<id>）
 * ===================================================================== */

int64_t mlbot_config_get(int64_t scope_ptr, int32_t scope_len,
                         int64_t key_ptr,   int32_t key_len);
int64_t mlbot_kv_get(int64_t scope_ptr, int32_t scope_len,
                     int64_t key_ptr,   int32_t key_len);
int32_t mlbot_kv_set(int64_t scope_ptr, int32_t scope_len,
                     int64_t key_ptr,   int32_t key_len,
                     int64_t val_ptr,   int32_t val_len);
int32_t mlbot_kv_del(int64_t scope_ptr, int32_t scope_len,
                     int64_t key_ptr,   int32_t key_len);
int64_t mlbot_kv_list(int64_t scope_ptr, int32_t scope_len,
                      int64_t prefix_ptr, int32_t prefix_len);

/* =====================================================================
 * 五、日志（导入）
 * ===================================================================== */

/* 简单打日志：level="debug|info|warn|error"，msg 已格式化。 */
void    mlbot_log(int64_t level_ptr, int32_t level_len,
                  int64_t msg_ptr,   int32_t msg_len);

/* 带 vars 表打日志：vars_json 为 get_batch_text 同款 {global:{k:v},per_key:[...]}。
 * 落盘存原始 ${var:xxx} + vars 字段；展示时才展开。 */
void    mlbot_log_ex(int64_t level_ptr, int32_t level_len,
                     int64_t msg_ptr,   int32_t msg_len,
                     int64_t vars_ptr,  int32_t vars_len);

/* =====================================================================
 * 六、跨插件 bus（导入，经宿主代理）
 * ===================================================================== */

/* bus_send(target_plugin_id, table_json) -> int32。 */
int32_t mlbot_bus_send(int64_t target_ptr, int32_t target_len,
                       int64_t table_ptr,  int32_t table_len);

/* =====================================================================
 * 七、进程（导入，真 PID；危险）
 * ===================================================================== */

/* spawn(Command_json_ptr,len) -> i64 字符串化真 PID（失败 0）。
 * Command: {path, argv:[], env:{}, cwd} */
int64_t mlbot_spawn(int64_t cmd_ptr, int32_t cmd_len);
int32_t mlbot_wait(int64_t pid_ptr, int32_t pid_len);   /* -> 退出码 */
int32_t mlbot_kill(int64_t pid_ptr, int32_t pid_len,
                   int64_t sig_ptr, int32_t sig_len);

/* 危险：替换“插件自己”的代码为另一个 wasm。调用前务必自知。 */
int32_t mlbot_plugin_exec(int64_t name_ptr, int32_t name_len,
                          int64_t wasm_ptr, int32_t wasm_len);
/* 极危险：替换 mlbot 框架自身代码（exec 自我替换）。README 必须警告。 */
int32_t mlbot_exec_self(int64_t path_ptr, int32_t path_len,
                        int64_t argv_ptr, int32_t argv_len);

/* =====================================================================
 * 八、i18n（导入）—— 全局函数影响主框架与其他插件数据源；
 *     线程局部用 thread_* 系列（各线程独立视图）。与 qx-locale 一一对应。
 * ===================================================================== */

/* 版本/错误 */
int64_t mlbot_i18n_version(void);                 /* 打包串 */
int64_t mlbot_i18n_last_error(void);              /* 打包串，需释放? 不，宿主管理 */

/* 全局配置 */
int32_t mlbot_i18n_set_locale(int64_t s,int32_t n);
int64_t mlbot_i18n_get_locale(void);
int64_t mlbot_i18n_get_system_locale(void);
int32_t mlbot_i18n_set_domain(int64_t s,int32_t n);
int64_t mlbot_i18n_get_domain(void);
int32_t mlbot_i18n_set_locale_dir(int64_t arr,int32_t n);
int64_t mlbot_i18n_get_locale_dir(void);
int32_t mlbot_i18n_set_fallback_order(int64_t arr,int32_t n);
int64_t mlbot_i18n_get_fallback_order(void);

/* 加载 */
int32_t mlbot_i18n_load_locale_file(int64_t path,int32_t pn,int64_t loc,int32_t ln,int64_t dom,int32_t dn);
int32_t mlbot_i18n_load_locale_bin(int64_t bin,int32_t bn,int64_t loc,int32_t ln,int64_t dom,int32_t dn);

/* 取文本：get_text(key, domain?可NULL, locale?可NULL, vars_json?可NULL) -> 打包串 */
int64_t mlbot_i18n_get_text(int64_t key,int32_t kn,int64_t dom,int32_t dn,
                            int64_t loc,int32_t ln,int64_t vars,int32_t vn);
/* get_batch_text(keys_json_arr, domain?, locale?, vars_json?) -> 打包 JSON 数组串 */
int64_t mlbot_i18n_get_batch_text(int64_t keys,int32_t kn,int64_t dom,int32_t dn,
                                  int64_t loc,int32_t ln,int64_t vars,int32_t vn);

/* 线程局部视图（先 enable 再调 thread_*；不用了 disable） */
int32_t mlbot_i18n_thread_enable(void);
int32_t mlbot_i18n_thread_disable(void);
int32_t mlbot_i18n_thread_set_locale(int64_t s,int32_t n);
int64_t mlbot_i18n_thread_get_locale(void);
int64_t mlbot_i18n_thread_get_system_locale(void);
int32_t mlbot_i18n_thread_set_domain(int64_t s,int32_t n);
int64_t mlbot_i18n_thread_get_domain(void);
int32_t mlbot_i18n_thread_set_locale_dir(int64_t arr,int32_t n);
int64_t mlbot_i18n_thread_get_locale_dir(void);
int32_t mlbot_i18n_thread_set_fallback_order(int64_t arr,int32_t n);
int64_t mlbot_i18n_thread_get_fallback_order(void);
int32_t mlbot_i18n_thread_load_locale_file(int64_t p,int32_t pn,int64_t l,int32_t ln,int64_t d,int32_t dn);
int32_t mlbot_i18n_thread_load_locale_bin(int64_t b,int32_t bn,int64_t l,int32_t ln,int64_t d,int32_t dn);
int64_t mlbot_i18n_thread_get_text(int64_t k,int32_t kn,int64_t d,int32_t dn,int64_t l,int32_t ln,int64_t v,int32_t vn);
int64_t mlbot_i18n_thread_get_batch_text(int64_t k,int32_t kn,int64_t d,int32_t dn,int64_t l,int32_t ln,int64_t v,int32_t vn);

/* 规范化工具 */
int64_t mlbot_i18n_canonical_locale(int64_t s,int32_t n);
int64_t mlbot_i18n_locale_match_key(int64_t s,int32_t n);

/* =====================================================================
 * 九、宿主调用插件的事件导出（宿主调用，插件实现）
 * ===================================================================== */

/* 事件信封 JSON：{type:"message"|"command"|"log", data:{...}} */
void plugin_event_message(int64_t env_ptr, int32_t env_len);
void plugin_event_command(int64_t env_ptr, int32_t env_len);
void plugin_event_log(int64_t env_ptr, int32_t env_len);
/* bus：任意表，target 为发送方插件 id */
void plugin_bus(int64_t from_ptr, int32_t from_len,
                int64_t table_ptr, int32_t table_len);

#ifdef __cplusplus
} /* extern "C" */
#endif

#endif /* MLBOT_H */
