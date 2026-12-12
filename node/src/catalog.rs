//! The control catalog: what a requester may put in an inlist.
//!
//! Requesters may set any control that ships with MESA. Two things keep that
//! safe on a volunteer's machine:
//!
//! * every value must be one of three strict token forms (a logical, a
//!   number, or a quoted string of plain characters with no path separators),
//!   so an inlist can only name files by bare name; and
//! * a small set of controls is off limits: the ones that read other files,
//!   choose where output goes, need `run_star_extras`, or drive graphics.
//!
//! The catalog is generated from MESA's own `*.defaults` files by
//! `starsathome-node catalog` and committed, so it can be reviewed like code.

use anyhow::{bail, Context, Result};
use serde_json::{json, Map, Value};
use std::collections::HashMap;
use std::path::Path;
use std::sync::OnceLock;

pub const NAMELISTS: [&str; 4] = ["star_job", "eos", "kap", "controls"];
const EMBEDDED: &str = include_str!("../catalog/mesa-26.04.1.json");
const MAX_TEXT: usize = 64;
const MAX_NUMBER: usize = 40;

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Kind {
    Logical,
    Number,
    Text,
}

impl Kind {
    fn code(self) -> &'static str {
        match self {
            Kind::Logical => "l",
            Kind::Number => "n",
            Kind::Text => "s",
        }
    }
    fn describe(self) -> &'static str {
        match self {
            Kind::Logical => "a logical (.true. or .false.)",
            Kind::Number => "a number",
            Kind::Text => "a quoted string",
        }
    }
}

#[derive(Clone, Debug)]
pub struct Entry {
    pub kind: Kind,
    /// Why a requester may not set this control; `None` if they may.
    pub denied: Option<String>,
}

/// Controls the worker always writes itself, after the requester's.
pub const MANAGED: &[(&str, &str, &str)] = &[
    ("star_job", "pgstar_flag", ".false."),
    ("star_job", "pause_before_terminate", ".false."),
    ("star_job", "save_photo_when_terminate", ".false."),
    ("star_job", "save_model_when_terminate", ".true."),
    ("star_job", "save_model_filename", "'final.mod'"),
    ("star_job", "write_profile_when_terminate", ".true."),
    ("star_job", "filename_for_profile_when_terminate", "'LOGS/final_profile.data'"),
    ("controls", "photo_interval", "-1"),
    ("controls", "do_history_file", ".true."),
];

/// String controls that name a data table shipped inside MESA.
const TABLE_SELECTORS: &[&str] = &[
    "zams_filename",
    "aesopus_filename",
    "jina_reaclib_filename",
    "chem_isotopes_filename",
    "kap_file_prefix",
    "eosdt_file_prefix",
    "ionization_file_prefix",
];

/// Decide whether requesters may set a control. Returns the reason if not.
fn deny_reason(namelist: &str, name: &str, kind: Kind) -> Option<&'static str> {
    if MANAGED.iter().any(|(ns, n, _)| *ns == namelist && *n == name) {
        return Some("set by the worker so results always have the same layout");
    }
    if name.starts_with("read_extra_") || name.contains("inlist_name") || name.ends_with("_namelist_name") {
        return Some("an inlist cannot pull in other files; submit one flattened inlist");
    }
    if name.starts_with("use_other_") || name.starts_with("other_") {
        return Some("needs a run_star_extras hook, which is not supported");
    }
    let hook_only = ["x_ctrl", "x_integer_ctrl", "x_logical_ctrl", "x_character_ctrl"];
    let is_module_ctrl = (name.starts_with("eos_") || name.starts_with("kap_")) && name.ends_with("_ctrl")
        || name == "eos_ctrl"
        || name == "kap_ctrl";
    if hook_only.contains(&name) || is_module_ctrl || name.starts_with("extras_") {
        return Some("only read by run_star_extras or other hooks, which are not supported");
    }
    if name.contains("pgstar") {
        return Some("workers have no display");
    }
    if name.starts_with("photo_") || name.contains("save_photo") {
        return Some("photos are not kept; models cannot be restarted yet");
    }
    if kind == Kind::Text && !TABLE_SELECTORS.contains(&name) {
        let output_names = [
            "profiles_index_name",
            "star_history_name",
            "star_history_header_name",
            "fgong_header",
            "rate_cache_suffix",
            "stop_if_this_file_exists",
        ];
        let path_like = name.ends_with("_dir")
            || name.ends_with("_directory")
            || name.ends_with("_path")
            || name.ends_with("_file")
            || name.starts_with("file_")
            || name.contains("filename")
            || name.starts_with("format_")
            || (name.ends_with("_format") && name != "pulse_data_format")
            || (name.contains("_data_") && (name.ends_with("_prefix") || name.ends_with("_suffix")))
            || output_names.contains(&name);
        if path_like {
            return Some("file locations and output formats are fixed on workers");
        }
    }
    None
}

fn is_number(token: &str) -> bool {
    let bytes = token.as_bytes();
    let mut i = 0;
    if i < bytes.len() && (bytes[i] == b'+' || bytes[i] == b'-') {
        i += 1;
    }
    let digits = |i: &mut usize| {
        let start = *i;
        while *i < bytes.len() && bytes[*i].is_ascii_digit() {
            *i += 1;
        }
        *i - start
    };
    let whole = digits(&mut i);
    let mut frac = 0;
    if i < bytes.len() && bytes[i] == b'.' {
        i += 1;
        frac = digits(&mut i);
    }
    if whole + frac == 0 {
        return false;
    }
    if i < bytes.len() && matches!(bytes[i], b'd' | b'D' | b'e' | b'E') {
        i += 1;
        if i < bytes.len() && (bytes[i] == b'+' || bytes[i] == b'-') {
            i += 1;
        }
        if digits(&mut i) == 0 {
            return false;
        }
    }
    i == bytes.len()
}

/// Classify a value token, or `None` if it is not in one of the allowed forms.
pub fn token_kind(token: &str) -> Option<Kind> {
    if token.eq_ignore_ascii_case(".true.") || token.eq_ignore_ascii_case(".false.") {
        return Some(Kind::Logical);
    }
    if token.len() <= MAX_NUMBER && is_number(token) {
        return Some(Kind::Number);
    }
    let inner = token.strip_prefix('\'')?.strip_suffix('\'')?;
    let plain = inner.bytes().all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'.' | b'+' | b'-' | b' '));
    (token.len() >= 2 && inner.len() <= MAX_TEXT && plain && !inner.contains("..")).then_some(Kind::Text)
}

/// Split `name(3)` or `name(2,5)` into its base name; `None` if malformed.
pub fn base_name(name: &str) -> Option<&str> {
    let (base, index) = match name.find('(') {
        Some(at) => (&name[..at], Some(&name[at..])),
        None => (name, None),
    };
    let mut chars = base.bytes();
    let first_ok = chars.next().is_some_and(|b| b.is_ascii_lowercase());
    if !first_ok || !chars.all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_') {
        return None;
    }
    if let Some(index) = index {
        let inner = index.strip_prefix('(')?.strip_suffix(')')?;
        let parts: Vec<&str> = inner.split(',').collect();
        let ok = parts.len() <= 2
            && parts.iter().all(|p| !p.is_empty() && p.len() <= 6 && p.bytes().all(|b| b.is_ascii_digit()));
        if !ok {
            return None;
        }
    }
    Some(base)
}

pub struct Catalog {
    pub mesa: String,
    pub raw: String,
    lists: HashMap<String, HashMap<String, Entry>>,
}

impl Catalog {
    pub fn embedded() -> &'static Catalog {
        static CATALOG: OnceLock<Catalog> = OnceLock::new();
        CATALOG.get_or_init(|| Catalog::parse(EMBEDDED).expect("the embedded catalog is valid"))
    }

    pub fn parse(raw: &str) -> Result<Catalog> {
        let doc: Value = serde_json::from_str(raw).context("parsing the control catalog")?;
        let mesa = doc["mesa"].as_str().context("catalog has no MESA version")?.to_string();
        let mut lists = HashMap::new();
        for namelist in NAMELISTS {
            let table = doc["namelists"][namelist]
                .as_object()
                .with_context(|| format!("catalog has no {namelist} namelist"))?;
            let mut entries = HashMap::new();
            for (name, value) in table {
                let (code, denied) = match value {
                    Value::String(code) => (code.as_str(), None),
                    Value::Array(parts) if parts.len() == 2 => {
                        (parts[0].as_str().unwrap_or(""), Some(parts[1].as_str().unwrap_or("not allowed").to_string()))
                    }
                    _ => bail!("catalog entry {namelist}.{name} is malformed"),
                };
                let kind = match code {
                    "l" => Kind::Logical,
                    "n" => Kind::Number,
                    "s" => Kind::Text,
                    _ => bail!("catalog entry {namelist}.{name} has unknown kind {code:?}"),
                };
                entries.insert(name.clone(), Entry { kind, denied });
            }
            lists.insert(namelist.to_string(), entries);
        }
        Ok(Catalog { mesa, raw: raw.to_string(), lists })
    }

    pub fn entry(&self, namelist: &str, name: &str) -> Option<&Entry> {
        self.lists.get(namelist)?.get(base_name(name)?)
    }

    /// Check one `name = token` assignment a requester wants to make.
    pub fn check(&self, namelist: &str, name: &str, token: &str) -> Result<(), String> {
        let label = format!("{namelist}.{name}");
        if !NAMELISTS.contains(&namelist) {
            return Err(format!("{label}: unknown namelist (use star_job, eos, kap or controls)"));
        }
        if base_name(name).is_none() {
            return Err(format!("{label}: not a control name (lower case, optional (index))"));
        }
        let Some(entry) = self.entry(namelist, name) else {
            return Err(format!("{label}: MESA {} has no such control", self.mesa));
        };
        if let Some(reason) = &entry.denied {
            return Err(format!("{label}: cannot be set ({reason})"));
        }
        match token_kind(token) {
            None => Err(format!(
                "{label} = {token}: values must be .true./.false., a number, or a quoted string of \
                 letters, digits, spaces and _ . + - (no path separators)"
            )),
            Some(kind) if kind != entry.kind => Err(format!("{label} = {token}: expected {}", entry.kind.describe())),
            Some(_) => Ok(()),
        }
    }
}

fn strip_comment(text: &str) -> &str {
    let mut quote = None;
    for (at, ch) in text.char_indices() {
        match (quote, ch) {
            (None, '\'' | '"') => quote = Some(ch),
            (Some(q), c) if c == q => quote = None,
            (None, '!') => return &text[..at],
            _ => {}
        }
    }
    text
}

fn default_kind(value: &str) -> Option<Kind> {
    let value = value.trim();
    if value.eq_ignore_ascii_case(".true.") || value.eq_ignore_ascii_case(".false.") {
        Some(Kind::Logical)
    } else if value.starts_with('\'') || value.starts_with('"') {
        Some(Kind::Text)
    } else if is_number(value.strip_suffix("_dp").unwrap_or(value)) {
        Some(Kind::Number)
    } else {
        None
    }
}

/// Read one `*.defaults` file into `name -> kind`.
fn parse_defaults(text: &str, origin: &str) -> Result<Vec<(String, Kind)>> {
    let mut found: Vec<(String, Kind)> = Vec::new();
    for (number, line) in text.lines().enumerate() {
        let line = strip_comment(line).trim();
        let Some((left, right)) = line.split_once('=') else {
            if !line.is_empty() {
                bail!("{origin}:{}: cannot parse {line:?}", number + 1);
            }
            continue;
        };
        let name = left.trim().to_ascii_lowercase();
        let name = name.split('(').next().unwrap_or("").trim().to_string();
        let Some(kind) = default_kind(right) else {
            bail!("{origin}:{}: cannot classify default {right:?}", number + 1);
        };
        if base_name(&name).is_none() {
            bail!("{origin}:{}: unexpected control name {name:?}", number + 1);
        }
        if !found.iter().any(|(n, _)| *n == name) {
            found.push((name, kind));
        }
    }
    Ok(found)
}

/// Build the catalog document from a MESA source tree.
pub fn build_catalog(mesa_dir: &Path, version: &str) -> Result<Value> {
    let files = [
        ("star_job", "star/defaults/star_job.defaults"),
        ("eos", "eos/defaults/eos.defaults"),
        ("kap", "kap/defaults/kap.defaults"),
        ("controls", "star/defaults/controls.defaults"),
    ];
    let mut namelists = Map::new();
    for (namelist, relative) in files {
        let path = mesa_dir.join(relative);
        let text = std::fs::read_to_string(&path).with_context(|| format!("reading {}", path.display()))?;
        let mut table = Map::new();
        let mut entries = parse_defaults(&text, relative)?;
        entries.sort_by(|a, b| a.0.cmp(&b.0));
        for (name, kind) in entries {
            let value = match deny_reason(namelist, &name, kind) {
                Some(reason) => json!([kind.code(), reason]),
                None => json!(kind.code()),
            };
            table.insert(name, value);
        }
        namelists.insert(namelist.to_string(), Value::Object(table));
    }
    Ok(json!({ "mesa": version, "namelists": namelists }))
}

/// One entry per line, so catalog changes show up as readable diffs.
pub fn format_catalog(doc: &Value) -> String {
    let mut out = format!("{{\n\"mesa\": {},\n\"namelists\": {{\n", doc["mesa"]);
    let lists = doc["namelists"].as_object().expect("namelists");
    for (i, (namelist, table)) in lists.iter().enumerate() {
        out.push_str(&format!("\"{namelist}\": {{\n"));
        let table = table.as_object().expect("table");
        for (j, (name, value)) in table.iter().enumerate() {
            let comma = if j + 1 < table.len() { "," } else { "" };
            out.push_str(&format!("  \"{name}\": {value}{comma}\n"));
        }
        out.push_str(if i + 1 < lists.len() { "},\n" } else { "}\n" });
    }
    out.push_str("}\n}\n");
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn tokens_are_classified_strictly() {
        for ok in [".true.", ".FALSE.", "1", "-2.5", "1d-3", "+4.0E10", ".5", "3.", "1D99"] {
            assert!(matches!(token_kind(ok), Some(Kind::Logical | Kind::Number)), "{ok}");
        }
        for ok in ["'Dutch'", "''", "'de Jager'", "'pp_extras.net'", "'OP_a09_nans_removed_by_hand'"] {
            assert_eq!(token_kind(ok), Some(Kind::Text), "{ok}");
        }
        for bad in [
            "",
            "true",
            ".true",
            "1d",
            "1e+",
            "--1",
            "1.2.3",
            "0x10",
            "1,2",
            "3*0.0",
            "nan",
            "'a/b'",
            "'../x'",
            "'..'",
            "'a'b'",
            "\"x\"",
            "'x",
            "x'",
            "'$HOME'",
            "'a;b'",
            "'a\nb'",
            "'/etc/passwd'",
            "'a\\b'",
            "'caf\u{e9}'",
        ] {
            assert_eq!(token_kind(bad), None, "{bad:?}");
        }
        assert_eq!(token_kind(&format!("'{}'", "a".repeat(65))), None);
    }

    #[test]
    fn control_names_and_indexes() {
        assert_eq!(base_name("initial_mass"), Some("initial_mass"));
        assert_eq!(base_name("overshoot_f(1)"), Some("overshoot_f"));
        assert_eq!(base_name("x(2,3)"), Some("x"));
        for bad in ["", "Initial_mass", "1x", "a b", "x()", "x(1", "x(a)", "x(1,2,3)", "x(1)y", "a-b", "a=b"] {
            assert_eq!(base_name(bad), None, "{bad:?}");
        }
    }

    #[test]
    fn embedded_catalog_allows_physics_and_denies_escape_hatches() {
        let cat = Catalog::embedded();
        for (ns, name, token) in [
            ("controls", "initial_mass", "1.5d0"),
            ("controls", "mlt_option", "'Henyey'"),
            ("controls", "overshoot_scheme(1)", "'exponential'"),
            ("controls", "xa_central_lower_limit_species(1)", "'h1'"),
            ("controls", "use_ledoux_criterion", ".true."),
            ("star_job", "new_net_name", "'approx21.net'"),
            ("star_job", "create_pre_main_sequence_model", ".true."),
            ("kap", "kap_file_prefix", "'a09'"),
            ("kap", "zbase", "0.02"),
            ("eos", "use_skye", ".false."),
            ("controls", "zams_filename", "'zams_z2m2_y28.data'"),
            ("controls", "pulse_data_format", "'GYRE'"),
            ("controls", "photosphere_r_upper_limit", "1d3"),
            ("controls", "delta_lgl_power_photo_limit", "0.1"),
        ] {
            assert_eq!(cat.check(ns, name, token), Ok(()), "{ns}.{name}");
        }
        for (ns, name, token) in [
            ("star_job", "read_extra_star_job_inlist(1)", ".true."),
            ("star_job", "extra_star_job_inlist_name(1)", "'inlist_other'"),
            ("controls", "extra_controls_inlist_name(1)", "'x'"),
            ("star_job", "mesa_dir", "'x'"),
            ("star_job", "eosdt_cache_dir", "'x'"),
            ("star_job", "pgstar_flag", ".true."),
            ("star_job", "save_model_filename", "'x.mod'"),
            ("star_job", "load_model_filename", "'x.mod'"),
            ("star_job", "history_columns_file", "'cols'"),
            ("star_job", "file_for_uniform_xa", "'xa.txt'"),
            ("controls", "solver_save_photo_call_number", "3"),
            ("controls", "log_directory", "'LOGS2'"),
            ("controls", "photo_directory", "'p'"),
            ("controls", "photo_interval", "1"),
            ("controls", "use_other_wind", ".true."),
            ("controls", "x_ctrl(1)", "1d0"),
            ("controls", "x_character_ctrl(1)", "'a'"),
            ("controls", "star_history_dbl_format", "'x'"),
            ("controls", "star_history_name", "'h.data'"),
            ("controls", "profile_data_prefix", "'p'"),
            ("controls", "op_mono_data_path", "'x'"),
            ("star_job", "stop_if_this_file_exists", "'x'"),
            ("kap", "kap_ctrl(1)", "1"),
            ("eos", "eos_character_ctrl(1)", "'x'"),
        ] {
            let err = cat.check(ns, name, token).unwrap_err();
            assert!(err.contains("cannot be set"), "{ns}.{name}: {err}");
        }
        assert!(cat.check("controls", "initial_mas", "1").unwrap_err().contains("no such control"));
        assert!(cat.check("controls", "initial_mass", "'big'").unwrap_err().contains("expected a number"));
        assert!(cat.check("controls", "mlt_option", "'a/b'").unwrap_err().contains("values must be"));
        assert!(cat.check("pgstar", "grid1_win_flag", ".true.").unwrap_err().contains("unknown namelist"));
        assert!(cat.check("controls", "Initial_Mass", "1").unwrap_err().contains("not a control name"));
    }

    #[test]
    fn every_string_control_is_either_allowed_by_choice_or_denied() {
        // Guards the policy when MESA adds controls: anything that looks like
        // a location must be denied unless it is a known table selector.
        let cat = Catalog::embedded();
        for namelist in NAMELISTS {
            for (name, entry) in &cat.lists[namelist] {
                let suspicious = ["_dir", "_path", "file", "inlist"].iter().any(|s| name.contains(s));
                if entry.kind == Kind::Text && suspicious && !TABLE_SELECTORS.contains(&name.as_str()) {
                    assert!(entry.denied.is_some(), "{namelist}.{name} should be denied");
                }
            }
        }
    }

    #[test]
    fn managed_controls_exist_and_are_denied_to_requesters() {
        let cat = Catalog::embedded();
        for (ns, name, token) in MANAGED {
            let entry = cat.entry(ns, name).unwrap_or_else(|| panic!("{ns}.{name} missing"));
            assert!(entry.denied.is_some());
            let quoted_path = token.contains('/');
            assert!(quoted_path || token_kind(token) == Some(entry.kind), "{ns}.{name}");
        }
    }

    #[test]
    fn defaults_files_parse() {
        let text = "      ! comment = 1\n    initial_mass = 1 ! in Msun\n\n   name(:) = 'a ! b'\n flag = .false.\n";
        let got = parse_defaults(text, "t").unwrap();
        assert_eq!(
            got,
            vec![
                ("initial_mass".to_string(), Kind::Number),
                ("name".to_string(), Kind::Text),
                ("flag".to_string(), Kind::Logical),
            ]
        );
        assert!(parse_defaults("x = [1,2]\n", "t").is_err());
        assert!(parse_defaults("just words\n", "t").is_err());
    }
}
