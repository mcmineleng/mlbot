//! 配置 / KV / RAMKV 统一读写。
//!
//! 三套后端，一套语义：
//!   * `config.toml` —— 用 `toml_edit` 就地改，保留注释、键顺序、表结构；
//!     不用 `toml` 反序列化再序列化（那会把整个文件重排、丢注释）。
//!   * `data/kv_storage/<id>.kv` —— JSON 纯文本，落盘，按插件 id 隔离。
//!   * RAMKV —— 只存框架内存，进程退出即丢，同样按插件 id 隔离。
//!
//! 编辑语义（三套后端一致，见 proto::StorageReq）：
//!   `edit`   覆盖写入；嵌套对象逐层下钻，数组整体替换，null 写真实空值（TOML 不支持）。
//!   `add`    数组追加；关联表插新键，已存在则失败，不覆盖。
//!   `remove` 数组按值删全部匹配项；整数数组按「第 n 项」(1-based) 删；null 砍掉该键。
//! 多个操作同时给时按 remove -> add -> edit 执行。

use anyhow::{anyhow, bail, Context, Result};
use serde_json::{Map, Value};
use std::collections::HashMap;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::{Mutex, OnceLock};
use toml_edit::{Array, DocumentMut, InlineTable, Item, Table, Value as TValue};

use crate::proto::{StorageReq, StorageResp};

#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub enum Kind {
    Config,
    Kv,
    Ramkv,
}

#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub enum Action {
    Get,
    Edit,
}

/// `execute` 的结果：读取结果放 data，data_dir 的路径放 path。
#[derive(Default)]
pub struct Reply {
    pub data: Option<Value>,
    pub path: Option<String>,
}

impl Reply {
    pub fn into_resp(self, typ: &str, id: &str) -> StorageResp {
        StorageResp {
            r#type: typ.to_string(),
            id: id.to_string(),
            ok: true,
            data: self.data,
            path: self.path,
            error: None,
        }
    }
}

pub fn err_resp(typ: &str, id: &str, e: impl std::fmt::Display) -> StorageResp {
    StorageResp {
        r#type: typ.to_string(),
        id: id.to_string(),
        ok: false,
        data: None,
        path: None,
        error: Some(e.to_string()),
    }
}

// ---------------------------------------------------------------- 路径与目录

pub fn config_file(base: &Path) -> PathBuf {
    base.join("config.toml")
}

pub fn kv_file(base: &Path, id: &str) -> PathBuf {
    base.join("data")
        .join("kv_storage")
        .join(format!("{id}.kv"))
}

pub fn data_dir(base: &Path, id: &str) -> PathBuf {
    base.join("data").join("plugins").join(id)
}

pub fn cache_dir(base: &Path, id: &str) -> PathBuf {
    base.join("cache").join(id)
}

/// 启动时建好三个根目录；不存在则创建，已存在不改动内容。
pub fn ensure_dirs(base: &Path) -> Result<()> {
    fs::create_dir_all(base.join("data").join("kv_storage"))?;
    fs::create_dir_all(base.join("data").join("plugins"))?;
    fs::create_dir_all(base.join("cache"))?;
    Ok(())
}

/// 建某个插件专属的数据/缓存目录（spawn 插件与 data_dir 请求时调用）。
pub fn ensure_plugin_dirs(base: &Path, id: &str) -> Result<()> {
    ensure_dirs(base)?;
    fs::create_dir_all(data_dir(base, id))?;
    fs::create_dir_all(cache_dir(base, id))?;
    Ok(())
}

/// 插件 id 会直接拼进文件名/目录名，禁止路径穿越与分隔符。
fn valid_id(id: &str) -> bool {
    !id.is_empty()
        && id.len() <= 128
        && id != "."
        && !id.contains("..")
        && id
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || c == '_' || c == '-' || c == '.')
}

/// 目标插件 id：显式 plugin_id 优先，否则取连接注册 id（KV/RAMKV/data_dir 的隔离依据）。
fn target_id(self_id: Option<&str>, plugin_id: Option<&str>) -> Result<String> {
    let id = plugin_id
        .map(str::to_string)
        .or_else(|| self_id.map(str::to_string))
        .ok_or_else(|| anyhow!("未注册连接必须显式指定 plugin_id"))?;
    if !valid_id(&id) {
        bail!("非法插件 id: {id}");
    }
    Ok(id)
}

/// `path` 可以是 "connect.event" 或 ["connect","event"]；省略表示整份。
pub fn parse_path(v: Option<&Value>) -> Result<Vec<String>> {
    Ok(match v {
        None | Some(Value::Null) => Vec::new(),
        Some(Value::String(s)) => s
            .split('.')
            .filter(|p| !p.is_empty())
            .map(str::to_string)
            .collect(),
        Some(Value::Array(a)) => a
            .iter()
            .map(|x| {
                x.as_str()
                    .map(str::to_string)
                    .ok_or_else(|| anyhow!("path 数组元素必须是字符串"))
            })
            .collect::<Result<Vec<_>>>()?,
        _ => bail!("path 必须是字符串或字符串数组"),
    })
}

// ---------------------------------------------------------------- 入口

pub(crate) struct Ops<'a> {
    pub(crate) edit: Option<&'a Value>,
    pub(crate) add: Option<&'a Value>,
    pub(crate) remove: Option<&'a Value>,
}

/// 统一入口：按后端 + 动作分派。self_id 为连接注册 id（未注册为 None）。
pub fn execute(
    kind: Kind,
    action: Action,
    base: &Path,
    self_id: Option<&str>,
    req: &StorageReq,
) -> Result<Reply> {
    let ops = Ops {
        edit: req.edit.as_ref(),
        add: req.add.as_ref(),
        remove: req.remove.as_ref(),
    };
    match (kind, action) {
        (Kind::Config, Action::Get) => config_get(base, &parse_path(req.path.as_ref())?),
        (Kind::Config, Action::Edit) => {
            config_edit(base, &ops)?;
            Ok(Reply::default())
        }
        (Kind::Kv, Action::Get) => {
            let id = target_id(self_id, req.plugin_id.as_deref())?;
            kv_get(base, &id, &parse_path(req.path.as_ref())?)
        }
        (Kind::Kv, Action::Edit) => {
            let id = target_id(self_id, req.plugin_id.as_deref())?;
            kv_edit(base, &id, &ops)?;
            Ok(Reply::default())
        }
        (Kind::Ramkv, Action::Get) => {
            let id = target_id(self_id, req.plugin_id.as_deref())?;
            ramkv_get(&id, &parse_path(req.path.as_ref())?)
        }
        (Kind::Ramkv, Action::Edit) => {
            let id = target_id(self_id, req.plugin_id.as_deref())?;
            ramkv_edit(&id, &ops)?;
            Ok(Reply::default())
        }
    }
}

/// 取（自己或别的插件的）数据目录与缓存目录。
pub fn data_dir_reply(base: &Path, self_id: Option<&str>, req: &StorageReq) -> Result<Reply> {
    let id = target_id(self_id, req.plugin_id.as_deref())?;
    ensure_plugin_dirs(base, &id)?;
    let data = data_dir(base, &id);
    let cache = cache_dir(base, &id);
    Ok(Reply {
        path: Some(data.display().to_string()),
        data: Some(serde_json::json!({
            "data": data.display().to_string(),
            "cache": cache.display().to_string(),
        })),
    })
}

// ---------------------------------------------------------------- config.toml

fn read_doc(base: &Path) -> Result<DocumentMut> {
    let path = config_file(base);
    let raw = fs::read_to_string(&path).with_context(|| format!("读取 {} 失败", path.display()))?;
    raw.parse::<DocumentMut>()
        .with_context(|| format!("解析 {} 失败", path.display()))
}

fn write_doc(base: &Path, doc: &DocumentMut) -> Result<()> {
    write_atomic(&config_file(base), &doc.to_string())
}

/// 先写临时文件再改名，避免写一半崩掉毁掉配置。
fn write_atomic(path: &Path, content: &str) -> Result<()> {
    let tmp = path.with_extension("tmp");
    fs::write(&tmp, content)?;
    if cfg!(windows) && path.exists() {
        fs::remove_file(path)?;
    }
    fs::rename(&tmp, path)?;
    Ok(())
}

/// 沿路径取 Item；中间层必须是表（数组表不做索引寻址）。
fn te_item_at<'a>(t: &'a Table, path: &[String]) -> Option<&'a Item> {
    if path.is_empty() {
        return None; // 整份由调用方特殊处理
    }
    let mut cur = t;
    for (i, p) in path.iter().enumerate() {
        let item = cur.get(p)?;
        if i + 1 == path.len() {
            return Some(item);
        }
        cur = item.as_table()?;
    }
    None
}

pub fn config_get(base: &Path, path: &[String]) -> Result<Reply> {
    let doc = read_doc(base)?;
    let v = if path.is_empty() {
        te_table_to_json(doc.as_table())
    } else {
        te_item_at(doc.as_table(), path)
            .map(te_item_to_json)
            .ok_or_else(|| anyhow!("配置路径不存在: {}", path.join(".")))?
    };
    Ok(Reply {
        data: Some(v),
        ..Default::default()
    })
}

pub fn config_edit(base: &Path, ops: &Ops) -> Result<()> {
    let mut doc = read_doc(base)?;
    te_apply(doc.as_table_mut(), ops)?;
    write_doc(base, &doc)
}

fn te_apply(t: &mut Table, ops: &Ops) -> Result<()> {
    // 顺序固定：先删旧的，再追加，最后覆盖。
    if let Some(v) = ops.remove {
        te_remove(t, v)?;
    }
    if let Some(v) = ops.add {
        te_add(t, v)?;
    }
    if let Some(v) = ops.edit {
        te_edit(t, v)?;
    }
    Ok(())
}

fn patch_obj(patch: &Value) -> Result<&Map<String, Value>> {
    patch
        .as_object()
        .ok_or_else(|| anyhow!("edit/add/remove 必须是嵌套 JSON 对象"))
}

fn te_ensure_table<'a>(t: &'a mut Table, k: &str) -> Result<&'a mut Table> {
    let is_table = t.get(k).map(|i| i.is_table()).unwrap_or(false);
    if !is_table {
        let _ = t.insert(k, Item::Table(Table::new()));
    }
    t.get_mut(k)
        .and_then(Item::as_table_mut)
        .ok_or_else(|| anyhow!("无法创建表 {k}"))
}

/// 只在 key 不存在时建表；已存在但不是表则报错（add 不覆盖）。
fn te_add_table<'a>(t: &'a mut Table, k: &str) -> Result<&'a mut Table> {
    let exists = t.get(k).is_some();
    let is_table = t.get(k).map(|i| i.is_table()).unwrap_or(false);
    if exists && !is_table {
        bail!("add: 键 {k} 已存在且不是表");
    }
    if !exists {
        let _ = t.insert(k, Item::Table(Table::new()));
    }
    t.get_mut(k)
        .and_then(Item::as_table_mut)
        .ok_or_else(|| anyhow!("无法创建表 {k}"))
}

fn te_edit(t: &mut Table, patch: &Value) -> Result<()> {
    for (k, v) in patch_obj(patch)? {
        if v.is_object() {
            let sub = te_ensure_table(t, k)?;
            te_edit(sub, v)?;
        } else if v.is_null() {
            bail!("TOML 无 null 类型：{k} 想删键请用 remove（KV/RAMKV 才支持 edit 写 null）");
        } else {
            let _ = t.insert(k, Item::Value(json_to_tvalue(v)?));
        }
    }
    Ok(())
}

fn te_add(t: &mut Table, patch: &Value) -> Result<()> {
    for (k, v) in patch_obj(patch)? {
        if v.is_object() {
            let sub = te_add_table(t, k)?;
            te_add(sub, v)?;
        } else if v.is_array() {
            let mut cur = te_array(t, k)?;
            for x in v.as_array().unwrap() {
                cur.push(json_to_tvalue(x)?);
            }
            te_set_array(t, k, cur);
        } else if v.is_null() {
            bail!("add: {k} 为 null，请用 remove 删键或 edit 写空值");
        } else {
            if t.get(k).is_some() {
                bail!("add: 键 {k} 已存在，如需覆盖请用 edit");
            }
            let _ = t.insert(k, Item::Value(json_to_tvalue(v)?));
        }
    }
    Ok(())
}

fn te_remove(t: &mut Table, patch: &Value) -> Result<()> {
    for (k, v) in patch_obj(patch)? {
        match v {
            Value::Null => {
                t.remove(k);
            }
            Value::Array(spec) => te_remove_array(t, k, spec)?,
            Value::Object(_) => match t.get_mut(k) {
                Some(item) => {
                    let sub = item
                        .as_table_mut()
                        .ok_or_else(|| anyhow!("remove: {k} 不是表"))?;
                    te_remove(sub, v)?;
                }
                None => {} // 键不存在：无操作
            },
            scalar => {
                // 标量：目标是数组则按值删，否则直接砍键
                if te_array(t, k).is_ok() {
                    te_remove_array(t, k, &[scalar.clone()])?;
                } else {
                    t.remove(k);
                }
            }
        }
    }
    Ok(())
}

/// 取出数组内容（克隆值，保留原 decor），不存在返回空、类型不对报错。
fn te_array(t: &Table, k: &str) -> Result<Vec<TValue>> {
    match t.get(k) {
        None => Ok(Vec::new()),
        Some(item) => match item.as_value().and_then(TValue::as_array) {
            Some(a) => Ok(a.iter().cloned().collect()),
            None => bail!("{k} 不是数组"),
        },
    }
}

fn te_set_array(t: &mut Table, k: &str, vals: Vec<TValue>) {
    let mut a = Array::new();
    for v in vals {
        a.push(v);
    }
    let _ = t.insert(k, Item::Value(TValue::Array(a)));
}

/// 整数 spec = 删「第 n 项」(1-based)；其余 = 删全部值匹配项。
fn te_remove_array(t: &mut Table, k: &str, spec: &[Value]) -> Result<()> {
    let mut vals = match te_array(t, k) {
        Ok(v) => v,
        Err(_) => return Ok(()),
    };
    let as_index: Option<Vec<usize>> = spec
        .iter()
        .map(|x| x.as_u64().map(|n| n as usize))
        .collect();
    match as_index {
        Some(nums) if !spec.is_empty() => {
            let mut idx: Vec<usize> = nums
                .into_iter()
                .filter_map(|n| n.checked_sub(1))
                .filter(|i| *i < vals.len())
                .collect();
            idx.sort_unstable();
            idx.dedup();
            for i in idx.into_iter().rev() {
                vals.remove(i);
            }
        }
        _ => {
            let want: Vec<TValue> = spec
                .iter()
                .map(json_to_tvalue)
                .collect::<Result<Vec<_>>>()?;
            vals.retain(|v| !want.iter().any(|w| te_value_eq(v, w)));
        }
    }
    te_set_array(t, k, vals);
    Ok(())
}

fn te_value_eq(a: &TValue, b: &TValue) -> bool {
    if let (Some(x), Some(y)) = (a.as_str(), b.as_str()) {
        return x == y;
    }
    if let (Some(x), Some(y)) = (a.as_integer(), b.as_integer()) {
        return x == y;
    }
    if let (Some(x), Some(y)) = (a.as_float(), b.as_float()) {
        return x == y;
    }
    if let (Some(x), Some(y)) = (a.as_bool(), b.as_bool()) {
        return x == y;
    }
    a.to_string().trim() == b.to_string().trim()
}

/// JSON 标量/数组/内联表 -> toml_edit::Value。
fn json_to_tvalue(v: &Value) -> Result<TValue> {
    Ok(match v {
        Value::Null => bail!("TOML 不支持 null"),
        Value::Bool(b) => TValue::from(*b),
        Value::Number(n) => {
            if let Some(i) = n.as_i64() {
                TValue::from(i)
            } else if let Some(f) = n.as_f64() {
                TValue::from(f)
            } else {
                bail!("不支持的数字 {n}")
            }
        }
        Value::String(s) => TValue::from(s.as_str()),
        Value::Array(a) => {
            let mut arr = Array::new();
            for x in a {
                arr.push(json_to_tvalue(x)?);
            }
            TValue::Array(arr)
        }
        Value::Object(o) => {
            let mut it = InlineTable::new();
            for (k, x) in o {
                let _ = it.insert(k.as_str(), json_to_tvalue(x)?);
            }
            TValue::InlineTable(it)
        }
    })
}

fn te_item_to_json(item: &Item) -> Value {
    if let Some(v) = item.as_value() {
        return te_value_to_json(v);
    }
    if let Some(t) = item.as_table() {
        return te_table_to_json(t);
    }
    if let Some(a) = item.as_array_of_tables() {
        return Value::Array(a.iter().map(te_table_to_json).collect());
    }
    Value::Null
}

fn te_table_to_json(t: &Table) -> Value {
    let mut m = Map::new();
    for (k, item) in t.iter() {
        m.insert(k.to_string(), te_item_to_json(item));
    }
    Value::Object(m)
}

fn te_value_to_json(v: &TValue) -> Value {
    match v {
        TValue::String(s) => Value::String(s.value().clone()),
        TValue::Integer(i) => Value::from(*i.value()),
        TValue::Float(f) => Value::from(*f.value()),
        TValue::Boolean(b) => Value::Bool(*b.value()),
        TValue::Datetime(d) => Value::String(d.value().to_string()),
        TValue::Array(a) => Value::Array(a.iter().map(te_value_to_json).collect()),
        TValue::InlineTable(t) => {
            let mut m = Map::new();
            for (k, x) in t.iter() {
                m.insert(k.to_string(), te_value_to_json(x));
            }
            Value::Object(m)
        }
    }
}

// ---------------------------------------------------------------- KV / RAMKV（共用 JSON patch 引擎）

fn read_kv(base: &Path, id: &str) -> Result<Value> {
    let path = kv_file(base, id);
    match fs::read_to_string(&path) {
        Ok(s) if !s.trim().is_empty() => {
            serde_json::from_str(&s).with_context(|| format!("解析 KV {} 失败", path.display()))
        }
        Ok(_) => Ok(Value::Object(Map::new())),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(Value::Object(Map::new())),
        Err(e) => bail!("读取 KV {} 失败: {e}", path.display()),
    }
}

fn write_kv(base: &Path, id: &str, v: &Value) -> Result<()> {
    ensure_dirs(base)?;
    let text = serde_json::to_string_pretty(v)?;
    write_atomic(&kv_file(base, id), &format!("{text}\n"))
}

fn json_at(root: &Value, path: &[String]) -> Option<Value> {
    let mut cur = root;
    for p in path {
        cur = match cur {
            Value::Object(o) => o.get(p)?,
            Value::Array(a) => a.get(p.parse::<usize>().ok()?)?,
            _ => return None,
        };
    }
    Some(cur.clone())
}

pub fn kv_get(base: &Path, id: &str, path: &[String]) -> Result<Reply> {
    let root = read_kv(base, id)?;
    let v = if path.is_empty() {
        root
    } else {
        json_at(&root, path).unwrap_or(Value::Null)
    };
    Ok(Reply {
        data: Some(v),
        ..Default::default()
    })
}

pub fn kv_edit(base: &Path, id: &str, ops: &Ops) -> Result<()> {
    let mut root = read_kv(base, id)?;
    json_apply(&mut root, ops)?;
    write_kv(base, id, &root)
}

static RAMKV: OnceLock<Mutex<HashMap<String, Value>>> = OnceLock::new();

fn ramkv_store() -> &'static Mutex<HashMap<String, Value>> {
    RAMKV.get_or_init(|| Mutex::new(HashMap::new()))
}

pub fn ramkv_get(id: &str, path: &[String]) -> Result<Reply> {
    let guard = ramkv_store().lock().unwrap_or_else(|e| e.into_inner());
    let root = guard
        .get(id)
        .cloned()
        .unwrap_or_else(|| Value::Object(Map::new()));
    let v = if path.is_empty() {
        root
    } else {
        json_at(&root, path).unwrap_or(Value::Null)
    };
    Ok(Reply {
        data: Some(v),
        ..Default::default()
    })
}

pub fn ramkv_edit(id: &str, ops: &Ops) -> Result<()> {
    let mut guard = ramkv_store().lock().unwrap_or_else(|e| e.into_inner());
    let mut root = guard
        .get(id)
        .cloned()
        .unwrap_or_else(|| Value::Object(Map::new()));
    json_apply(&mut root, ops)?;
    guard.insert(id.to_string(), root);
    Ok(())
}

fn json_apply(root: &mut Value, ops: &Ops) -> Result<()> {
    if !root.is_object() {
        *root = Value::Object(Map::new());
    }
    let o = root.as_object_mut().unwrap();
    if let Some(v) = ops.remove {
        json_remove(o, v)?;
    }
    if let Some(v) = ops.add {
        json_add(o, v)?;
    }
    if let Some(v) = ops.edit {
        json_edit(o, v)?;
    }
    Ok(())
}

fn json_ensure_obj<'a>(
    o: &'a mut Map<String, Value>,
    k: &str,
) -> Result<&'a mut Map<String, Value>> {
    let is_obj = o.get(k).map(|v| v.is_object()).unwrap_or(false);
    if !is_obj {
        o.insert(k.to_string(), Value::Object(Map::new()));
    }
    Ok(o.get_mut(k)
        .and_then(Value::as_object_mut)
        .ok_or_else(|| anyhow!("无法创建对象 {k}"))?)
}

fn json_edit(o: &mut Map<String, Value>, patch: &Value) -> Result<()> {
    for (k, v) in patch_obj(patch)? {
        if v.is_object() {
            let sub = json_ensure_obj(o, k)?;
            json_edit(sub, v)?;
        } else {
            // 含 null：KV/RAMKV 是 JSON 存储，这里就是真的写入 null。
            o.insert(k.clone(), v.clone());
        }
    }
    Ok(())
}

fn json_add(o: &mut Map<String, Value>, patch: &Value) -> Result<()> {
    for (k, v) in patch_obj(patch)? {
        if v.is_object() {
            if o.contains_key(k) && !o[k].is_object() {
                bail!("add: 键 {k} 已存在且不是对象");
            }
            let sub = json_ensure_obj(o, k)?;
            json_add(sub, v)?;
        } else if v.is_array() {
            let arr = json_ensure_array(o, k)?;
            arr.extend(v.as_array().unwrap().iter().cloned());
        } else {
            if o.contains_key(k) {
                bail!("add: 键 {k} 已存在，如需覆盖请用 edit");
            }
            o.insert(k.clone(), v.clone());
        }
    }
    Ok(())
}

fn json_ensure_array<'a>(o: &'a mut Map<String, Value>, k: &str) -> Result<&'a mut Vec<Value>> {
    let exists = o.contains_key(k);
    let is_array = o.get(k).map(|v| v.is_array()).unwrap_or(false);
    if exists && !is_array {
        bail!("{k} 不是数组");
    }
    if !exists {
        o.insert(k.to_string(), Value::Array(Vec::new()));
    }
    Ok(o.get_mut(k)
        .and_then(Value::as_array_mut)
        .ok_or_else(|| anyhow!("无法创建数组 {k}"))?)
}

fn json_remove(o: &mut Map<String, Value>, patch: &Value) -> Result<()> {
    for (k, v) in patch_obj(patch)? {
        match v {
            Value::Null => {
                o.remove(k);
            }
            Value::Array(spec) => json_remove_array(o, k, spec)?,
            Value::Object(_) => match o.get_mut(k) {
                Some(Value::Object(sub)) => json_remove(sub, v)?,
                Some(_) => bail!("remove: {k} 不是对象"),
                None => {}
            },
            scalar => {
                if o.get(k).map(|x| x.is_array()).unwrap_or(false) {
                    json_remove_array(o, k, &[scalar.clone()])?;
                } else {
                    o.remove(k);
                }
            }
        }
    }
    Ok(())
}

/// 整数 spec = 删「第 n 项」(1-based)；其余 = 删全部值匹配项。
fn json_remove_array(o: &mut Map<String, Value>, k: &str, spec: &[Value]) -> Result<()> {
    if !o.contains_key(k) {
        return Ok(());
    }
    let arr = json_ensure_array(o, k)?;
    let as_index: Option<Vec<usize>> = spec
        .iter()
        .map(|x| x.as_u64().map(|n| n as usize))
        .collect();
    match as_index {
        Some(nums) if !spec.is_empty() => {
            let mut idx: Vec<usize> = nums
                .into_iter()
                .filter_map(|n| n.checked_sub(1))
                .filter(|i| *i < arr.len())
                .collect();
            idx.sort_unstable();
            idx.dedup();
            for i in idx.into_iter().rev() {
                arr.remove(i);
            }
        }
        _ => arr.retain(|x| !spec.contains(x)),
    }
    Ok(())
}
