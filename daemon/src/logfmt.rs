//! 日志文本模板：`${field[_mod...]}` 占位符解析与渲染。
//!
//! 时间取一次快照（[`Stamp::now`]），同一条日志的所有字段都来自这一刻，避免跨秒漂移。
//! 字段别名与后缀见 [`parse_spec`]。未知字段/畸形占位符原样保留，方便排错。

use chrono::{Datelike, Local, Timelike};

/// 一次日志的时间快照（本地时区）。
#[derive(Debug, Clone, Copy)]
pub struct Stamp {
    pub year: i32,
    pub month: u32,
    pub day: u32,
    /// 0..23（24 小时制原始值）
    pub hour: u32,
    pub minute: u32,
    pub second: u32,
    /// 纳秒 0..999_999_999
    pub nanos: u32,
}

impl Stamp {
    /// 读系统本地时区（含 DST），全平台通用。
    pub fn now() -> Self {
        let l = Local::now();
        Self {
            year: l.year(),
            month: l.month(),
            day: l.day(),
            hour: l.hour(),
            minute: l.minute(),
            second: l.second(),
            nanos: l.timestamp_subsec_nanos(),
        }
    }

}

/// daypart 语言。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Lang {
    /// 上午 / 下午
    Zh,
    /// AM / PM
    En,
}

impl Lang {
    fn parse(s: Option<&str>) -> Self {
        match s.unwrap_or("").trim().to_ascii_lowercase().as_str() {
            "en" | "english" | "us" => Lang::En,
            _ => Lang::Zh,
        }
    }
    fn daypart(self, hour: u32) -> &'static str {
        let pm = hour >= 12;
        match self {
            Lang::Zh => if pm { "下午" } else { "上午" },
            Lang::En => if pm { "PM" } else { "AM" },
        }
    }
}

#[derive(Debug, Clone, Copy)]
enum Field {
    Year,
    Month,
    Day,
    DayPart,
    Hour,
    Minute,
    Second,
    SubSecond,
    Level,
    Source,
    Target,
    Msg,
}

/// 字段附加修饰，全部从占位符的下划线后缀解析，可叠加。
#[derive(Debug, Clone, Copy)]
struct Mods {
    /// year：_centry/_c，输出 year % 100
    centry: bool,
    /// hour：_12h 12 小时制；否则 24 小时制
    hour12: bool,
    /// subsecond：取前几位亚秒数字。0 表示默认（2 位，厘秒）
    sub_digits: u8,
    /// 补位宽度（整数左补零；亚秒右补零）。None 表示不补
    width: Option<usize>,
}

impl Default for Mods {
    fn default() -> Self {
        Self { centry: false, hour12: false, sub_digits: 0, width: None }
    }
}

#[derive(Debug, Clone, Copy)]
struct Spec {
    field: Field,
    mods: Mods,
}

#[derive(Debug, Clone)]
enum Piece {
    Lit(String),
    F(Spec),
}

/// 默认文本格式：日期(空格)时间 大写级别 target msg。
/// 与旧版观感一致，但日期/时间之间是空格而非 T，级别大写。
pub const DEFAULT_PRINT: &str =
    "${year_%4d}-${month_%2d}-${day_%2d} ${hour_%2d}:${minute_%2d}:${second_%2d} ${level} ${target} ${msg}";

/// 编译后的模板。
#[derive(Debug, Clone)]
pub struct Formatter {
    pieces: Vec<Piece>,
    lang: Lang,
}

impl Formatter {
    /// 解析模板。lang 由 log.lang 配置，默认 zh。
    pub fn parse(template: &str, lang: Option<&str>) -> Self {
        let lang = Lang::parse(lang);
        let mut pieces = Vec::new();
        let mut lit = String::new();
        let mut rest = template;
        while let Some(i) = rest.find("${") {
            lit.push_str(&rest[..i]);
            let after = &rest[i + 2..];
            let Some(j) = after.find('}') else {
                // 没有闭合 }：后面整段按字面量保留
                lit.push_str(&rest[i..]);
                rest = "";
                break;
            };
            let expr = &after[..j];
            if !lit.is_empty() {
                pieces.push(Piece::Lit(std::mem::take(&mut lit)));
            }
            match parse_spec(expr) {
                Some(spec) => pieces.push(Piece::F(spec)),
                None => lit.push_str(&format!("${{{expr}}}")),
            }
            rest = &after[j + 1..];
        }
        lit.push_str(rest);
        if !lit.is_empty() {
            pieces.push(Piece::Lit(lit));
        }
        Self { pieces, lang }
    }

    /// 渲染一条文本日志。level 传入的是已大写的字符串。
    pub fn render(&self, stamp: &Stamp, level: &str, source: &str, target: &str, msg: &str) -> String {
        let mut out = String::new();
        for p in &self.pieces {
            match p {
                Piece::Lit(s) => out.push_str(s),
                Piece::F(spec) => out.push_str(&render_field(*spec, self.lang, stamp, level, source, target, msg)),
            }
        }
        out
    }
}

/// 单个字段名（含别名）到字段的映射。是字段名的唯一真相源。
fn field_from_name(name: &str) -> Option<Field> {
    Some(match name {
        "year" | "Y" | "y" => Field::Year,
        "month" | "M" => Field::Month,
        "day" => Field::Day,
        "daypart" => Field::DayPart,
        "hour" | "H" | "h" => Field::Hour,
        "minute" | "min" | "m" => Field::Minute,
        "second" | "sec" | "S" | "s" => Field::Second,
        "subsecond" | "SS" | "ss" | "Ss" | "sS" => Field::SubSecond,
        "level" => Field::Level,
        "source" => Field::Source,
        "target" => Field::Target,
        "msg" => Field::Msg,
        _ => return None,
    })
}

/// 判断占位符表达式的首段是否为 logfmt 已知字段（含别名）。
/// 配置加载的环境变量展开器用它来跳过模板占位符：已知字段原样保留，
/// 只有不认识的变量才去环境里读。
pub fn is_known_field(expr: &str) -> bool {
    let first = expr.split('_').next().unwrap_or("");
    field_from_name(first).is_some()
}

/// 解析 `${...}` 里的表达式：首个 token 是字段名（或别名），后续是 `_` 分隔的修饰。
fn parse_spec(expr: &str) -> Option<Spec> {
    let mut it = expr.split('_');
    let name = it.next()?;
    let field = field_from_name(name)?;
    let mut mods = Mods::default();
    for m in it {
        match m {
            "centry" | "c" => mods.centry = true,
            "12h" => mods.hour12 = true,
            "24h" => mods.hour12 = false,
            "1" => mods.sub_digits = 1,
            "2" | "full" => mods.sub_digits = 2,
            // 补位：_%2d / _%3d / _%nd；n 为 1..=9
            _ if m.starts_with('%') && m.ends_with('d') && m.len() >= 3 => {
                let n = &m[1..m.len() - 1];
                if let Ok(w) = n.parse::<usize>() {
                    if (1..=9).contains(&w) {
                        mods.width = Some(w);
                    }
                }
            }
            _ => {} // 未知修饰忽略，保持向前兼容
        }
    }
    Some(Spec { field, mods })
}

/// 整数补零（左补）。
fn pad(v: u64, width: Option<usize>) -> String {
    match width {
        Some(w) => format!("{v:0w$}"),
        None => v.to_string(),
    }
}

fn render_field(
    spec: Spec,
    lang: Lang,
    st: &Stamp,
    level: &str,
    source: &str,
    target: &str,
    msg: &str,
) -> String {
    let m = spec.mods;
    match spec.field {
        Field::Year => {
            let y = if m.centry { st.year.rem_euclid(100) as u64 } else { st.year as u64 };
            // year 默认补 4 位，除非显式给了 _%nd 或 _c
            let w = m.width.or(if m.centry { None } else { Some(4) });
            pad(y, w)
        }
        Field::Month => pad(st.month as u64, m.width),
        Field::Day => pad(st.day as u64, m.width),
        Field::DayPart => lang.daypart(st.hour).to_string(),
        Field::Hour => {
            let h = if m.hour12 {
                let x = st.hour % 12;
                if x == 0 { 12 } else { x }
            } else {
                st.hour
            };
            pad(h as u64, m.width)
        }
        Field::Minute => pad(st.minute as u64, m.width),
        Field::Second => pad(st.second as u64, m.width),
        Field::SubSecond => {
            // 亚秒取纳秒的前 N 位；默认 2 位（厘秒，与旧 iso 时间一致）。
            let n = if m.sub_digits == 0 { 2 } else { m.sub_digits as usize };
            let nine = format!("{:09}", st.nanos);
            let mut s = nine[..n.min(9)].to_string();
            // 亚秒补位是往后面加零，与整数左补相反。
            if let Some(w) = m.width {
                while s.len() < w {
                    s.push('0');
                }
            }
            s
        }
        Field::Level => level.to_string(),
        Field::Source => source.to_string(),
        Field::Target => target.to_string(),
        Field::Msg => msg.to_string(),
    }
}
