//! A batch: one base inlist plus axes of values, expanded into models.
//!
//! The batch travels as a single event. Model `i` is never stored; it is
//! derived from the axes by treating `i` as a mixed-radix number, the last
//! axis varying fastest. An axis may set several controls at once (for
//! example `initial_z` and `Zbase`), which then vary together.

use crate::catalog::{Catalog, MANAGED, NAMELISTS};
use crate::genesis::{normalize_version, Genesis};
use crate::store::ObjectRef;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};

pub type Assignments = BTreeMap<String, BTreeMap<String, String>>;

#[derive(Serialize, Deserialize, Clone, Debug, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct AxisVar {
    pub ns: String,
    pub name: String,
    pub values: Vec<String>,
}

/// A file every model of the batch starts from, uploaded by the requester.
#[derive(Serialize, Deserialize, Clone, Debug, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct StartFile {
    /// "model" (a saved `.mod` file) or "photo" (a MESA restart photo).
    pub kind: String,
    pub object: ObjectRef,
}

/// What MESA is started from in one run.
#[derive(Clone, Copy, PartialEq, Debug)]
pub enum StartFrom {
    /// Whatever the inlist says: a pre-main-sequence model, a ZAMS model...
    Inlist,
    /// The saved model in `START_MODEL`.
    Model,
    /// The photo in `RESTART_PHOTO`: an uploaded one, or a checkpoint.
    Photo,
}

/// How the worker runs one segment of one model.
#[derive(Clone, Copy, PartialEq, Debug)]
pub struct RunPlan {
    pub start: StartFrom,
    /// Leave a photo behind so that another worker can carry on.
    pub checkpoint: bool,
    /// Model number at which this segment ends, if the batch is segmented.
    pub stop_at: Option<u64>,
}

pub const START_MODEL: &str = "start.mod";
/// MESA restarts from a photo if and only if a file of this name exists.
pub const RESTART_PHOTO: &str = "restart_photo";
pub const SEGMENT_PHOTO: &str = "segment.photo";

#[derive(Serialize, Deserialize, Clone, Debug, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct BatchSpec {
    pub name: String,
    #[serde(default)]
    pub description: String,
    pub mesa: String,
    pub max_wall_s: u32,
    #[serde(default = "one")]
    pub replication: u32,
    /// Hand each model on to another worker every this many steps; 0 runs
    /// every model in one go.
    #[serde(default)]
    pub checkpoint_every: u32,
    #[serde(default)]
    pub start: Option<StartFile>,
    /// Controls that are the same for every model: namelist -> name -> token.
    pub base: Assignments,
    /// Each axis is a list of controls that vary together.
    #[serde(default)]
    pub axes: Vec<Vec<AxisVar>>,
}

fn one() -> u32 {
    1
}

impl BatchSpec {
    fn axis_lengths(&self) -> Vec<u64> {
        self.axes.iter().map(|axis| axis.first().map_or(0, |v| v.values.len() as u64)).collect()
    }

    /// Number of models, saturating; only meaningful after `validate`.
    pub fn n_tasks(&self) -> u64 {
        self.axis_lengths().iter().fold(1u64, |n, len| n.saturating_mul(*len))
    }

    /// Check everything a node needs to know before accepting the batch.
    pub fn validate(&self, catalog: &Catalog, genesis: &Genesis) -> Result<u32, String> {
        if self.name.trim().is_empty() || self.name.len() > 100 || self.name.chars().any(char::is_control) {
            return Err("a batch needs a name of at most 100 printable characters".into());
        }
        if self.description.len() > 2000 || self.description.chars().any(|c| c.is_control() && c != '\n') {
            return Err("the description must be at most 2000 printable characters".into());
        }
        if normalize_version(&self.mesa) != normalize_version(&genesis.mesa_version) {
            return Err(format!("this network runs MESA {}, not {}", genesis.mesa_version, self.mesa));
        }
        if self.max_wall_s < 60 || self.max_wall_s > genesis.max_wall_s {
            return Err(format!("max_wall_s must be between 60 and {}", genesis.max_wall_s));
        }
        if self.replication == 0 || self.replication > genesis.max_replication {
            return Err(format!("replication must be between 1 and {}", genesis.max_replication));
        }
        if self.checkpoint_every > 10_000_000 {
            return Err("checkpoint_every must be at most 10000000".into());
        }
        if let Some(start) = &self.start {
            if !matches!(start.kind.as_str(), "model" | "photo") {
                return Err("a starting file is a saved model or a photo".into());
            }
            start.object.check(genesis.max_start_bytes).map_err(|e| format!("starting file: {e}"))?;
        }
        for (namelist, table) in &self.base {
            if !NAMELISTS.contains(&namelist.as_str()) {
                return Err(format!("{namelist}: unknown namelist (use star_job, eos, kap or controls)"));
            }
            for (name, token) in table {
                catalog.check(namelist, name, token)?;
            }
        }
        let mut seen = BTreeSet::new();
        for (i, axis) in self.axes.iter().enumerate() {
            let Some(first) = axis.first() else {
                return Err(format!("axis {i} sets no controls"));
            };
            if first.values.is_empty() {
                return Err(format!("axis {i} has no values"));
            }
            for var in axis {
                if var.values.len() != first.values.len() {
                    return Err(format!(
                        "axis {i}: {}.{} has {} values but {}.{} has {}; controls on one axis vary together",
                        var.ns,
                        var.name,
                        var.values.len(),
                        first.ns,
                        first.name,
                        first.values.len()
                    ));
                }
                if !seen.insert((var.ns.as_str(), var.name.as_str())) {
                    return Err(format!("{}.{} appears on more than one axis", var.ns, var.name));
                }
                for token in &var.values {
                    catalog.check(&var.ns, &var.name, token)?;
                }
            }
            let rows: BTreeSet<Vec<&str>> =
                (0..first.values.len()).map(|row| axis.iter().map(|v| v.values[row].as_str()).collect()).collect();
            if rows.len() != first.values.len() {
                return Err(format!("axis {i} repeats a value, which would run the same model twice"));
            }
        }
        if self.checkpoint_every > 0 {
            let fixed =
                self.base.iter().flat_map(|(ns, table)| table.iter().map(move |(name, token)| (ns, name, token)));
            let varied =
                self.axes.iter().flatten().flat_map(|v| v.values.iter().map(move |token| (&v.ns, &v.name, token)));
            for (ns, name, token) in fixed.chain(varied) {
                segment_conflict(catalog, ns, name, token)?;
            }
        }
        let n = self.n_tasks();
        if n < genesis.min_grid_size as u64 {
            return Err(format!(
                "this batch has {n} models; the minimum is {}. Stars@Home is for grids too large for \
                 your own machine; please run small sets of models locally",
                genesis.min_grid_size
            ));
        }
        if n > genesis.max_grid_size as u64 {
            return Err(format!("this batch has {n} models; the maximum is {}", genesis.max_grid_size));
        }
        Ok(n as u32)
    }

    /// The values each axis variable takes for model `idx`.
    pub fn varied(&self, idx: u32) -> Vec<(&AxisVar, &str)> {
        let lengths = self.axis_lengths();
        let mut rest = idx as u64;
        let mut rows = vec![0usize; lengths.len()];
        for (i, len) in lengths.iter().enumerate().rev() {
            rows[i] = (rest % len.max(&1)) as usize;
            rest /= len.max(&1);
        }
        let mut out = Vec::new();
        for (axis, row) in self.axes.iter().zip(rows) {
            for var in axis {
                out.push((var, var.values[row].as_str()));
            }
        }
        out
    }

    pub fn assignments(&self, idx: u32) -> Assignments {
        let mut all = self.base.clone();
        for (var, token) in self.varied(idx) {
            all.entry(var.ns.clone()).or_default().insert(var.name.clone(), token.to_string());
        }
        all
    }

    /// The model number the requester's own inlist stops at, if any.
    pub fn own_model_limit(&self, idx: u32) -> Option<u64> {
        let all = self.assignments(idx);
        let limit = all.get("controls")?.get("max_model_number")?.parse::<i64>().ok()?;
        (limit > 0).then_some(limit as u64)
    }

    /// How to run segment `seg` of model `idx`, which begins at model number
    /// `begins_at` (0 for a model that starts from the inlist or a saved model).
    pub fn plan(&self, idx: u32, seg: u32, begins_at: u64) -> RunPlan {
        let start = match self.start.as_ref().map(|s| s.kind.as_str()) {
            _ if seg > 0 => StartFrom::Photo,
            Some("photo") => StartFrom::Photo,
            Some(_) => StartFrom::Model,
            None => StartFrom::Inlist,
        };
        let checkpoint = self.checkpoint_every > 0;
        let stop_at = checkpoint.then(|| {
            let end = begins_at + self.checkpoint_every as u64;
            self.own_model_limit(idx).map_or(end, |limit| limit.min(end)).max(begins_at + 1)
        });
        RunPlan { start, checkpoint, stop_at }
    }

    /// The plan for the first segment, as far as it can be known without
    /// the starting file.
    pub fn first_plan(&self, idx: u32) -> RunPlan {
        self.plan(idx, 0, 0)
    }

    /// Did a run that ended with `code` at model `reached` merely come to
    /// the end of its segment, rather than to the end of the model?
    pub fn is_segment_end(&self, idx: u32, code: &str, reached: u64) -> bool {
        self.checkpoint_every > 0
            && code == "max_model_number"
            && self.own_model_limit(idx).is_none_or(|limit| reached < limit)
    }

    /// The complete inlist for one run of model `idx`: the requester's
    /// controls, then the ones the worker always sets, which win.
    pub fn render_inlist(&self, idx: u32, plan: &RunPlan) -> String {
        let all = self.assignments(idx);
        let mut managed: Vec<(&str, &str, String)> =
            MANAGED.iter().map(|(ns, name, token)| (*ns, *name, token.to_string())).collect();
        // A control set here replaces the worker's usual value for it.
        let mut set = |ns: &'static str, name: &'static str, token: &str| {
            managed.retain(|(have_ns, have_name, _)| (*have_ns, *have_name) != (ns, name));
            managed.push((ns, name, token.to_string()));
        };
        if plan.start == StartFrom::Model {
            set("star_job", "load_saved_model", ".true.");
            set("star_job", "load_model_filename", &format!("'{START_MODEL}'"));
            for other in ["create_pre_main_sequence_model", "create_initial_model", "create_merger_model"] {
                set("star_job", other, ".false.");
            }
            // Segments are counted from model 0 whatever the file says.
            set("star_job", "set_initial_model_number", ".true.");
            set("star_job", "initial_model_number", "0");
        }
        if plan.checkpoint {
            set("star_job", "save_photo_when_terminate", ".true.");
            set("star_job", "save_photo_filename", &format!("'{SEGMENT_PHOTO}'"));
            set("star_job", "steps_to_take_before_terminate", "-1");
            set("star_job", "required_termination_code_string(:)", "''");
            set("controls", "photo_interval", "0");
        }
        if let Some(stop_at) = plan.stop_at {
            set("controls", "max_model_number", &stop_at.to_string());
        }
        let mut out = String::from("! Generated by Stars@Home from validated tokens. Do not edit.\n");
        for namelist in NAMELISTS {
            out.push_str(&format!("\n&{namelist}\n"));
            for (name, token) in all.get(namelist).into_iter().flatten() {
                out.push_str(&format!("   {name} = {token}\n"));
            }
            let mine: Vec<_> = managed.iter().filter(|(ns, _, _)| *ns == namelist).collect();
            if !mine.is_empty() {
                out.push_str("   ! set by the worker\n");
                for (_, name, token) in mine {
                    out.push_str(&format!("   {name} = {token}\n"));
                }
            }
            out.push_str(&format!("/ ! end of {namelist} namelist\n"));
        }
        out.push_str("\n&pgstar\n/ ! end of pgstar namelist\n");
        out
    }
}

/// Controls that cannot be combined with handing models on between workers.
///
/// A model that is handed on is restarted from a photo, and on a restart
/// MESA carries out every one-off `star_job` action again, except those
/// named `..._initial_...`. A requester must therefore use the `initial`
/// form (`relax_initial_mass`, not `relax_mass`), which MESA provides for
/// exactly this reason. Two controls would also hide the end of a segment.
fn segment_conflict(catalog: &Catalog, ns: &str, name: &str, token: &str) -> Result<(), String> {
    let base = crate::catalog::base_name(name).unwrap_or(name);
    if ns != "star_job" {
        return Ok(());
    }
    if matches!(base, "steps_to_take_before_terminate" | "required_termination_code_string") {
        return Err(format!("star_job.{base} cannot be used together with checkpoint_every"));
    }
    if !token.eq_ignore_ascii_case(".true.") || base.contains("initial") {
        return Ok(());
    }
    let Some((verb, rest)) = base.split_once('_') else {
        return Ok(());
    };
    let twin = format!("{verb}_initial_{rest}");
    if catalog.entry("star_job", &twin).is_some() {
        return Err(format!(
            "star_job.{base} would be carried out again every time a model is handed on; \
             with checkpoint_every use star_job.{twin}, which MESA applies once"
        ));
    }
    Ok(())
}

#[cfg(test)]
pub fn test_spec(n: usize) -> BatchSpec {
    let masses = (0..n).map(|i| format!("{}.{}d0", 1 + i / 10, i % 10)).collect();
    BatchSpec {
        name: "grid".into(),
        description: String::new(),
        mesa: "26.04.1".into(),
        max_wall_s: 7200,
        replication: 1,
        checkpoint_every: 0,
        start: None,
        base: BTreeMap::from([(
            "star_job".to_string(),
            BTreeMap::from([("create_pre_main_sequence_model".to_string(), ".true.".to_string())]),
        )]),
        axes: vec![vec![AxisVar { ns: "controls".into(), name: "initial_mass".into(), values: masses }]],
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::genesis::test_network;

    fn var(ns: &str, name: &str, values: &[&str]) -> AxisVar {
        AxisVar { ns: ns.into(), name: name.into(), values: values.iter().map(|s| s.to_string()).collect() }
    }

    fn check(spec: &BatchSpec) -> Result<u32, String> {
        spec.validate(Catalog::embedded(), &test_network(4).genesis)
    }

    #[test]
    fn grid_is_a_product_of_axes_and_linked_controls_move_together() {
        let mut spec = test_spec(3);
        spec.axes.push(vec![var("controls", "initial_z", &["0.01", "0.02"]), var("kap", "zbase", &["0.01", "0.02"])]);
        assert_eq!(check(&spec), Ok(6));
        let pick = |idx| -> Vec<String> { spec.varied(idx).iter().map(|(_, t)| t.to_string()).collect() };
        assert_eq!(pick(0), ["1.0d0", "0.01", "0.01"]);
        assert_eq!(pick(1), ["1.0d0", "0.02", "0.02"]);
        assert_eq!(pick(2), ["1.1d0", "0.01", "0.01"]);
        assert_eq!(pick(5), ["1.2d0", "0.02", "0.02"]);
        let all = spec.assignments(5);
        assert_eq!(all["kap"]["zbase"], "0.02");
        assert_eq!(all["star_job"]["create_pre_main_sequence_model"], ".true.");
    }

    #[test]
    fn inlist_has_requester_controls_then_worker_controls() {
        let mut spec = test_spec(4);
        spec.base.entry("controls".into()).or_default().insert("mlt_option".into(), "'Henyey'".into());
        let text = spec.render_inlist(2, &spec.first_plan(2));
        let controls = text.split("&controls").nth(1).unwrap();
        assert!(controls.contains("   initial_mass = 1.2d0\n"));
        assert!(controls.contains("   mlt_option = 'Henyey'\n"));
        assert!(controls.find("initial_mass").unwrap() < controls.find("photo_interval = -1").unwrap());
        assert!(text.contains("   save_model_filename = 'final.mod'\n"));
        assert!(text.contains("   pgstar_flag = .false.\n"));
        for namelist in ["&star_job", "&eos", "&kap", "&controls", "&pgstar"] {
            assert_eq!(text.matches(namelist).count(), 1, "{namelist}");
        }
    }

    #[test]
    fn segments_end_at_model_numbers_and_respect_the_requesters_own_limit() {
        let mut spec = test_spec(4);
        assert_eq!(spec.first_plan(0), RunPlan { start: StartFrom::Inlist, checkpoint: false, stop_at: None });
        assert!(!spec.is_segment_end(0, "max_model_number", 100));

        spec.checkpoint_every = 100;
        assert_eq!(spec.plan(0, 0, 0).stop_at, Some(100));
        assert_eq!(spec.plan(0, 3, 300), RunPlan { start: StartFrom::Photo, checkpoint: true, stop_at: Some(400) });
        assert!(spec.is_segment_end(0, "max_model_number", 100));
        assert!(!spec.is_segment_end(0, "xa_central_lower_limit", 100));
        let text = spec.render_inlist(0, &spec.plan(0, 3, 300));
        assert!(text.contains("   max_model_number = 400\n") && text.contains("   photo_interval = 0\n"));
        let job = text.split("&eos").next().unwrap();
        let last =
            |name: &str| job.lines().rev().find(|l| l.trim_start().starts_with(name)).unwrap().trim().to_string();
        assert_eq!(last("save_photo_when_terminate"), "save_photo_when_terminate = .true.");
        assert_eq!(job.matches("save_photo_when_terminate").count(), 1);
        assert_eq!(last("save_photo_filename"), "save_photo_filename = 'segment.photo'");

        // The requester's own limit ends the model, in whichever segment it falls.
        spec.base.entry("controls".into()).or_default().insert("max_model_number".into(), "250".into());
        assert_eq!(spec.plan(0, 2, 200).stop_at, Some(250));
        assert!(spec.is_segment_end(0, "max_model_number", 200));
        assert!(!spec.is_segment_end(0, "max_model_number", 250));
        let text = spec.render_inlist(0, &spec.plan(0, 2, 200));
        let controls = text.split("&controls").nth(1).unwrap();
        assert!(controls.find("max_model_number = 250").unwrap() < controls.rfind("max_model_number = 250").unwrap());
    }

    #[test]
    fn a_starting_model_replaces_whatever_the_inlist_would_build() {
        let mut spec = test_spec(4);
        let object = ObjectRef { size: 10, piece: 4096, pieces: vec!["ab".repeat(32)] };
        spec.start = Some(StartFile { kind: "model".into(), object: object.clone() });
        assert_eq!(check(&spec), Ok(4));
        let plan = spec.first_plan(1);
        assert_eq!(plan.start, StartFrom::Model);
        let job = spec.render_inlist(1, &plan);
        let job = job.split("&eos").next().unwrap();
        let after = job.split("! set by the worker").nth(1).unwrap();
        assert!(after.contains("load_model_filename = 'start.mod'"));
        assert!(after.contains("create_pre_main_sequence_model = .false."));
        assert!(after.contains("initial_model_number = 0"));

        spec.start = Some(StartFile { kind: "photo".into(), object: object.clone() });
        assert_eq!(spec.first_plan(1).start, StartFrom::Photo);
        assert!(!spec.render_inlist(1, &spec.first_plan(1)).contains("load_saved_model"));
        spec.start = Some(StartFile { kind: "script".into(), object: object.clone() });
        assert!(check(&spec).unwrap_err().contains("saved model or a photo"));
        spec.start = Some(StartFile { kind: "model".into(), object: ObjectRef { size: 1 << 40, ..object } });
        assert!(check(&spec).unwrap_err().contains("starting file"));
    }

    #[test]
    fn handing_models_on_rules_out_actions_mesa_would_repeat() {
        let mut spec = test_spec(4);
        let job = |spec: &mut BatchSpec, name: &str, token: &str| {
            spec.base.get_mut("star_job").unwrap().insert(name.into(), token.into());
        };
        job(&mut spec, "relax_mass", ".true.");
        job(&mut spec, "new_mass", "0.9d0");
        assert_eq!(check(&spec), Ok(4), "fine when every model runs in one go");
        spec.checkpoint_every = 500;
        let err = check(&spec).unwrap_err();
        assert!(err.contains("relax_mass") && err.contains("relax_initial_mass"), "{err}");

        let mut spec = test_spec(4);
        spec.checkpoint_every = 500;
        job(&mut spec, "relax_initial_mass", ".true.");
        job(&mut spec, "relax_mass", ".false.");
        job(&mut spec, "new_mass", "0.9d0");
        assert_eq!(check(&spec), Ok(4));
        job(&mut spec, "steps_to_take_before_terminate", "10");
        assert!(check(&spec).unwrap_err().contains("checkpoint_every"));
        spec.base.get_mut("star_job").unwrap().remove("steps_to_take_before_terminate");
        spec.axes.push(vec![var("star_job", "change_net", &[".false.", ".true."])]);
        assert!(check(&spec).unwrap_err().contains("change_initial_net"));
    }

    #[test]
    fn bad_batches_are_rejected_with_a_reason() {
        type Change = Box<dyn Fn(&mut BatchSpec)>;
        let cases: Vec<(Change, &str)> = vec![
            (Box::new(|s| s.axes[0][0].values.truncate(3)), "minimum is 4"),
            (Box::new(|s| s.name = String::new()), "needs a name"),
            (Box::new(|s| s.mesa = "25.12.1".into()), "this network runs MESA 26.04.1"),
            (Box::new(|s| s.max_wall_s = 5), "max_wall_s"),
            (Box::new(|s| s.replication = 9), "replication"),
            (Box::new(|s| s.axes[0][0].values[1] = "'x/y'".into()), "values must be"),
            (Box::new(|s| s.axes[0][0].values[1] = "1.0d0".into()), "repeats a value"),
            (Box::new(|s| s.axes[0][0].name = "initial_mas".into()), "no such control"),
            (Box::new(|s| s.axes.push(vec![])), "sets no controls"),
            (Box::new(|s| s.axes.push(vec![var("controls", "initial_mass", &["1", "2"])])), "more than one axis"),
            (
                Box::new(|s| {
                    s.axes.push(vec![var("controls", "initial_z", &["0.01", "0.02"]), var("kap", "zbase", &["0.01"])])
                }),
                "vary together",
            ),
            (
                Box::new(|s| {
                    s.base.insert("pgstar".into(), BTreeMap::new());
                }),
                "unknown namelist",
            ),
            (
                Box::new(|s| {
                    s.base.get_mut("star_job").unwrap().insert("read_extra_star_job_inlist(1)".into(), ".true.".into());
                }),
                "cannot be set",
            ),
            (
                Box::new(|s| {
                    s.base.entry("controls".into()).or_default().insert("log_directory".into(), "'x'".into());
                }),
                "cannot be set",
            ),
        ];
        for (change, fragment) in cases {
            let mut spec = test_spec(6);
            change(&mut spec);
            let err = check(&spec).unwrap_err();
            assert!(err.contains(fragment), "{err:?} should mention {fragment:?}");
        }
        assert_eq!(check(&test_spec(6)), Ok(6));
    }

    #[test]
    fn enormous_grids_do_not_overflow() {
        let mut spec = test_spec(6);
        let many: Vec<String> = (0..70_000).map(|i| i.to_string()).collect();
        let refs: Vec<&str> = many.iter().map(String::as_str).collect();
        for name in ["max_model_number", "history_interval", "profile_interval", "terminal_interval"] {
            spec.axes.push(vec![var("controls", name, &refs)]);
        }
        assert!(check(&spec).unwrap_err().contains("maximum is 100000"));
    }

    #[test]
    fn wire_format_rejects_unknown_fields() {
        let good = serde_json::to_value(test_spec(4)).unwrap();
        assert_eq!(serde_json::from_value::<BatchSpec>(good.clone()).unwrap(), test_spec(4));
        let mut bad = good;
        bad["run_star_extras"] = "subroutine".into();
        assert!(serde_json::from_value::<BatchSpec>(bad).is_err());
    }
}
