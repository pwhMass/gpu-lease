use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};
use std::time::SystemTime;

use anyhow::{anyhow, bail, Context, Result};
use chrono::{DateTime, Utc};
use serde::{Deserialize, Deserializer, Serialize};
use tracing::warn;

use crate::model::Priority;
use crate::store::{
    SchedulerPolicy, DEFAULT_HIGH_SELF_SERVICE_MAX_HOURS, DEFAULT_HIGH_SELF_SERVICE_WEEKLY_QUOTA,
    IDLE_LEASE_THRESHOLD_SECS, MAX_CONTESTED_RENEW_SECS, MAX_QUEUE_TTL_SECS,
};

pub const DEFAULT_GRACE_PERIOD_SECS: i64 = 10 * 60;
pub const DEFAULT_SPOT_GRACE_PERIOD_SECS: i64 = 5;
pub const DEFAULT_CONTESTED_RENEW_RATIO: f64 = 0.25;

/// Resolved concrete policy for a specific user after applying:
/// `Built-in defaults` < `[defaults]` < `[templates.<parent>...]` < `[templates.<name>]` < `[users.<user>]`.
///
/// Precedence for `max_concurrent`:
/// - If any TOML layer (`[defaults]`, template chain, or `[users.<user>]`) explicitly specifies
///   `max_concurrent`, that value wins (including `0` = unlimited).
/// - Otherwise, falls back to the user's SQLite `users.max_concurrent` column (`0` = unlimited).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct EffectiveUserPolicy {
    pub allowed_priorities: Vec<Priority>,
    /// Maximum single-request lease duration in hours (`0.0` = unlimited, bounded only by global hard cap).
    pub max_lease_hours: f64,
    /// Minimum floor (in hours) for contested finishing renewal budget.
    pub max_contested_renew_hours: f64,
    /// Fraction of initial lease duration for contested finishing renewal budget (`0.0` = fixed floor only).
    pub contested_renew_ratio: f64,
    /// Continuous idle threshold (seconds) before a contested auto-renewal is blocked (`0` = disabled).
    #[serde(default)]
    pub contested_renew_block_idle_secs: i64,
    /// Grace period in seconds for NORMAL / HIGH leases.
    pub grace_period_secs: i64,
    /// Grace period in seconds for SPOT leases (expiry & preemption).
    pub spot_grace_period_secs: i64,
    /// Whether uncontested non-Spot leases may enter soft overrun instead of hard expiry.
    pub allow_soft_overrun: bool,
    /// Continuous idle threshold (seconds) before a soft-overrun lease is auto-released (`0` = disabled).
    pub soft_overrun_idle_secs: i64,
    /// Continuous idle threshold (seconds) after reservation activation before no-show auto-release (`0` = disabled).
    pub reservation_noshow_secs: i64,
    /// Whether the user is allowed to create L2 reservations.
    pub allow_reserve: bool,
    /// Maximum single reservation duration in hours (`0.0` = unlimited, bounded only by global hard cap).
    pub max_reserve_hours: f64,
    /// Weekly self-service HIGH priority quota for non-admin users (`0` = admin-only).
    pub high_weekly_quota: usize,
    /// Maximum duration (hours) per self-service HIGH priority request for non-admin users.
    pub high_max_hours: f64,
    /// Maximum concurrent active + queued leases (`0` = unlimited).
    pub max_concurrent: usize,
    /// Maximum queue TTL in hours.
    pub max_queue_ttl_hours: f64,
    /// Whether a `[users.<name>.temp]` temporary override is currently active.
    #[serde(default)]
    pub temp_active: bool,
    /// Expiration timestamp of the active temporary override (UTC).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub temp_until: Option<DateTime<Utc>>,
    /// Optional human-readable audit reason for the active temporary override.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub temp_reason: Option<String>,
}

impl Default for EffectiveUserPolicy {
    fn default() -> Self {
        Self {
            allowed_priorities: vec![Priority::Spot, Priority::Normal, Priority::High],
            max_lease_hours: 0.0,
            max_contested_renew_hours: (MAX_CONTESTED_RENEW_SECS as f64) / 3600.0,
            contested_renew_ratio: DEFAULT_CONTESTED_RENEW_RATIO,
            contested_renew_block_idle_secs: 0,
            grace_period_secs: DEFAULT_GRACE_PERIOD_SECS,
            spot_grace_period_secs: DEFAULT_SPOT_GRACE_PERIOD_SECS,
            allow_soft_overrun: true,
            soft_overrun_idle_secs: IDLE_LEASE_THRESHOLD_SECS,
            reservation_noshow_secs: IDLE_LEASE_THRESHOLD_SECS,
            allow_reserve: true,
            max_reserve_hours: 0.0,
            high_weekly_quota: DEFAULT_HIGH_SELF_SERVICE_WEEKLY_QUOTA,
            high_max_hours: DEFAULT_HIGH_SELF_SERVICE_MAX_HOURS,
            max_concurrent: 0,
            max_queue_ttl_hours: (MAX_QUEUE_TTL_SECS as f64) / 3600.0,
            temp_active: false,
            temp_until: None,
            temp_reason: None,
        }
    }
}

impl EffectiveUserPolicy {
    /// Build built-in defaults aligned with the store's `SchedulerPolicy` so that
    /// existing runtime & test behavior is 100% preserved when no TOML policy is loaded.
    pub fn from_scheduler_policy(sp: &SchedulerPolicy) -> Self {
        Self {
            allow_soft_overrun: sp.soft_overrun_when_uncontested,
            high_weekly_quota: sp.high_self_service_weekly_quota,
            high_max_hours: sp.high_self_service_max_hours,
            ..Self::default()
        }
    }

    pub fn grace_secs_for(&self, priority: Priority) -> i64 {
        if priority == Priority::Spot {
            self.spot_grace_period_secs
        } else {
            self.grace_period_secs
        }
    }

    pub fn contested_renew_budget_secs(&self, initial_duration_secs: i64) -> i64 {
        let base_secs = (self.max_contested_renew_hours * 3600.0).round() as i64;
        let ratio_secs = if self.contested_renew_ratio > 0.0 {
            ((initial_duration_secs.max(0) as f64) * self.contested_renew_ratio).floor() as i64
        } else {
            0
        };
        base_secs.max(ratio_secs).max(0)
    }

    pub fn max_lease_secs(&self) -> Option<i64> {
        if self.max_lease_hours > 0.0 {
            Some((self.max_lease_hours * 3600.0).round() as i64)
        } else {
            None
        }
    }

    pub fn max_reserve_secs(&self) -> Option<i64> {
        if self.max_reserve_hours > 0.0 {
            Some((self.max_reserve_hours * 3600.0).round() as i64)
        } else {
            None
        }
    }

    pub fn max_queue_ttl_secs(&self) -> i64 {
        ((self.max_queue_ttl_hours * 3600.0).round() as i64).max(60)
    }

    fn apply_patch(&mut self, patch: &PolicyPatch, explicit_max_concurrent: &mut bool) {
        if let Some(ref v) = patch.allowed_priorities {
            self.allowed_priorities = v.clone();
        }
        if let Some(v) = patch.max_lease_hours {
            self.max_lease_hours = v;
        }
        if let Some(v) = patch.max_contested_renew_hours {
            self.max_contested_renew_hours = v;
        }
        if let Some(v) = patch.contested_renew_ratio {
            self.contested_renew_ratio = v;
        }
        if let Some(v) = patch.contested_renew_block_idle_secs {
            self.contested_renew_block_idle_secs = v;
        }
        if let Some(v) = patch.grace_period_secs {
            self.grace_period_secs = v;
        }
        if let Some(v) = patch.spot_grace_period_secs {
            self.spot_grace_period_secs = v;
        }
        if let Some(v) = patch.allow_soft_overrun {
            self.allow_soft_overrun = v;
        }
        if let Some(v) = patch.soft_overrun_idle_secs {
            self.soft_overrun_idle_secs = v;
        }
        if let Some(v) = patch.reservation_noshow_secs {
            self.reservation_noshow_secs = v;
        }
        if let Some(v) = patch.allow_reserve {
            self.allow_reserve = v;
        }
        if let Some(v) = patch.max_reserve_hours {
            self.max_reserve_hours = v;
        }
        if let Some(v) = patch.high_weekly_quota {
            self.high_weekly_quota = v;
        }
        if let Some(v) = patch.high_max_hours {
            self.high_max_hours = v;
        }
        if let Some(v) = patch.max_concurrent {
            self.max_concurrent = v;
            *explicit_max_concurrent = true;
        }
        if let Some(v) = patch.max_queue_ttl_hours {
            self.max_queue_ttl_hours = v;
        }
    }
}

fn deserialize_opt_priorities<'de, D>(deserializer: D) -> std::result::Result<Option<Vec<Priority>>, D::Error>
where
    D: Deserializer<'de>,
{
    let raw: Option<Vec<String>> = Option::deserialize(deserializer)?;
    match raw {
        None => Ok(None),
        Some(items) => {
            let mut out = Vec::with_capacity(items.len());
            for s in items {
                let p = Priority::parse_strict(&s).ok_or_else(|| {
                    serde::de::Error::custom(format!(
                        "invalid priority '{s}'; expected one of: spot, normal, high"
                    ))
                })?;
                if !out.contains(&p) {
                    out.push(p);
                }
            }
            Ok(Some(out))
        }
    }
}

/// Partial policy overlay used in `[defaults]`, `[templates.<name>]`, and `[users.<user>]`.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct PolicyPatch {
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "deserialize_opt_priorities"
    )]
    pub allowed_priorities: Option<Vec<Priority>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_lease_hours: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_contested_renew_hours: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub contested_renew_ratio: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub contested_renew_block_idle_secs: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub grace_period_secs: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub spot_grace_period_secs: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub allow_soft_overrun: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub soft_overrun_idle_secs: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reservation_noshow_secs: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub allow_reserve: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_reserve_hours: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub high_weekly_quota: Option<usize>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub high_max_hours: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_concurrent: Option<usize>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_queue_ttl_hours: Option<f64>,
}

const MAX_POLICY_HOURS: f64 = 8760.0; // 1 year
const MIN_POSITIVE_POLICY_HOURS: f64 = 1.0 / 60.0; // 1 minute
const MAX_POLICY_SECS: i64 = 30 * 86_400; // 30 days
const MAX_CONTESTED_RENEW_RATIO: f64 = 10.0;

const PATCH_ALLOWED_KEYS: &[&str] = &[
    "allowed_priorities",
    "max_lease_hours",
    "max_contested_renew_hours",
    "contested_renew_ratio",
    "contested_renew_block_idle_secs",
    "grace_period_secs",
    "spot_grace_period_secs",
    "allow_soft_overrun",
    "soft_overrun_idle_secs",
    "reservation_noshow_secs",
    "allow_reserve",
    "max_reserve_hours",
    "high_weekly_quota",
    "high_max_hours",
    "max_concurrent",
    "max_queue_ttl_hours",
];

fn validate_unknown_toml_keys(content: &str) -> Result<()> {
    let val: toml::Value = toml::from_str(content).context("parse TOML policy config")?;
    let Some(root) = val.as_table() else {
        bail!("policy config root must be a TOML table");
    };
    if let Some(defaults) = root.get("defaults") {
        let tbl = defaults
            .as_table()
            .ok_or_else(|| anyhow!("[defaults] must be a TOML table"))?;
        check_table_keys(tbl, "[defaults]", PATCH_ALLOWED_KEYS, &[])?;
    }
    if let Some(templates) = root.get("templates") {
        let tbl = templates
            .as_table()
            .ok_or_else(|| anyhow!("[templates] must be a TOML table"))?;
        for (name, v) in tbl {
            let scope = format!("[templates.{name}]");
            let t = v
                .as_table()
                .ok_or_else(|| anyhow!("{scope} must be a TOML table"))?;
            check_table_keys(t, &scope, PATCH_ALLOWED_KEYS, &["extends"])?;
        }
    }
    if let Some(users) = root.get("users") {
        let tbl = users
            .as_table()
            .ok_or_else(|| anyhow!("[users] must be a TOML table"))?;
        for (user, v) in tbl {
            let scope = format!("[users.{user}]");
            let u = v
                .as_table()
                .ok_or_else(|| anyhow!("{scope} must be a TOML table"))?;
            check_table_keys(u, &scope, PATCH_ALLOWED_KEYS, &["template", "temp"])?;
            if let Some(temp) = u.get("temp") {
                let temp_scope = format!("[users.{user}.temp]");
                let tt = temp
                    .as_table()
                    .ok_or_else(|| anyhow!("{temp_scope} must be a TOML table"))?;
                check_table_keys(
                    tt,
                    &temp_scope,
                    PATCH_ALLOWED_KEYS,
                    &["until", "reason", "template"],
                )?;
            }
        }
    }
    Ok(())
}

fn check_table_keys(
    tbl: &toml::map::Map<String, toml::Value>,
    scope: &str,
    patch_keys: &[&str],
    extra_keys: &[&str],
) -> Result<()> {
    for key in tbl.keys() {
        if !patch_keys.contains(&key.as_str()) && !extra_keys.contains(&key.as_str()) {
            bail!("{scope}: unknown field '{key}'");
        }
    }
    Ok(())
}

impl PolicyPatch {
    pub fn validate(&self, scope: &str) -> Result<()> {
        if let Some(ref priorities) = self.allowed_priorities {
            if priorities.is_empty() {
                bail!("{scope}: allowed_priorities must not be empty");
            }
        }
        validate_hours_opt_zero(self.max_lease_hours, scope, "max_lease_hours")?;
        validate_bounded_f64(
            self.max_contested_renew_hours,
            scope,
            "max_contested_renew_hours",
            0.0,
            MAX_POLICY_HOURS,
        )?;
        validate_bounded_f64(
            self.contested_renew_ratio,
            scope,
            "contested_renew_ratio",
            0.0,
            MAX_CONTESTED_RENEW_RATIO,
        )?;
        validate_bounded_i64(
            self.contested_renew_block_idle_secs,
            scope,
            "contested_renew_block_idle_secs",
            0,
            MAX_POLICY_SECS,
        )?;
        validate_bounded_i64(
            self.grace_period_secs,
            scope,
            "grace_period_secs",
            0,
            MAX_POLICY_SECS,
        )?;
        validate_bounded_i64(
            self.spot_grace_period_secs,
            scope,
            "spot_grace_period_secs",
            0,
            MAX_POLICY_SECS,
        )?;
        validate_bounded_i64(
            self.soft_overrun_idle_secs,
            scope,
            "soft_overrun_idle_secs",
            0,
            MAX_POLICY_SECS,
        )?;
        validate_bounded_i64(
            self.reservation_noshow_secs,
            scope,
            "reservation_noshow_secs",
            0,
            MAX_POLICY_SECS,
        )?;
        validate_hours_opt_zero(self.max_reserve_hours, scope, "max_reserve_hours")?;
        validate_hours_opt_zero(self.high_max_hours, scope, "high_max_hours")?;
        if let Some(v) = self.max_queue_ttl_hours {
            if !v.is_finite() || v < MIN_POSITIVE_POLICY_HOURS || v > MAX_POLICY_HOURS {
                bail!(
                    "{scope}: max_queue_ttl_hours must be between {MIN_POSITIVE_POLICY_HOURS:.4} and {MAX_POLICY_HOURS} (got {v})"
                );
            }
        }
        Ok(())
    }
}

fn validate_hours_opt_zero(val: Option<f64>, scope: &str, field: &str) -> Result<()> {
    if let Some(v) = val {
        if !v.is_finite() || v < 0.0 || v > MAX_POLICY_HOURS {
            bail!("{scope}: {field} must be between 0 and {MAX_POLICY_HOURS} (got {v})");
        }
        if v > 0.0 && v < MIN_POSITIVE_POLICY_HOURS {
            bail!(
                "{scope}: {field} when > 0 must be at least 1 minute ({MIN_POSITIVE_POLICY_HOURS:.4} hours, got {v})"
            );
        }
    }
    Ok(())
}

fn validate_bounded_f64(
    val: Option<f64>,
    scope: &str,
    field: &str,
    min: f64,
    max: f64,
) -> Result<()> {
    if let Some(v) = val {
        if !v.is_finite() || v < min || v > max {
            bail!("{scope}: {field} must be between {min} and {max} (got {v})");
        }
    }
    Ok(())
}

fn validate_bounded_i64(
    val: Option<i64>,
    scope: &str,
    field: &str,
    min: i64,
    max: i64,
) -> Result<()> {
    if let Some(v) = val {
        if v < min || v > max {
            bail!("{scope}: {field} must be between {min} and {max} (got {v})");
        }
    }
    Ok(())
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct TemplateSpec {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub extends: Option<String>,
    #[serde(flatten)]
    pub patch: PolicyPatch,
}

/// Parse `[users.<name>.temp].until`: accepts full RFC3339 timestamps (e.g.
/// `"2026-12-28T23:59:59+08:00"`) or date-only `"YYYY-MM-DD"` interpreted as
/// end-of-day `23:59:59+08:00` (UTC+8).
pub fn parse_temp_until(raw: &str) -> Result<DateTime<Utc>> {
    let s = raw.trim();
    if s.is_empty() {
        bail!("temp.until must not be empty");
    }
    if let Ok(dt) = DateTime::parse_from_rfc3339(s) {
        return Ok(dt.with_timezone(&Utc));
    }
    if s.len() == 10 {
        let rfc = format!("{s}T23:59:59+08:00");
        if let Ok(dt) = DateTime::parse_from_rfc3339(&rfc) {
            return Ok(dt.with_timezone(&Utc));
        }
    }
    bail!(
        "invalid temp.until '{s}'; expected RFC3339 timestamp (e.g. '2026-12-28T23:59:59+08:00') or date 'YYYY-MM-DD'"
    )
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct TempUserPolicySpec {
    pub until: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub template: Option<String>,
    #[serde(flatten)]
    pub patch: PolicyPatch,
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct UserPolicySpec {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub template: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub temp: Option<TempUserPolicySpec>,
    #[serde(flatten)]
    pub patch: PolicyPatch,
}

/// Parsed and validated TOML policy configuration.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PolicyConfig {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub default_template: Option<String>,
    #[serde(default)]
    pub defaults: PolicyPatch,
    #[serde(default)]
    pub templates: BTreeMap<String, TemplateSpec>,
    #[serde(default)]
    pub users: BTreeMap<String, UserPolicySpec>,
}

impl PolicyConfig {
    pub fn from_toml_str(content: &str) -> Result<Self> {
        validate_unknown_toml_keys(content)?;
        let mut cfg: Self = toml::from_str(content).context("parse TOML policy config")?;
        cfg.normalize();
        cfg.validate()?;
        Ok(cfg)
    }

    fn normalize(&mut self) {
        if let Some(ref mut d) = self.default_template {
            *d = d.trim().to_string();
        }
        for spec in self.templates.values_mut() {
            if let Some(ref mut ext) = spec.extends {
                *ext = ext.trim().to_string();
            }
        }
        for spec in self.users.values_mut() {
            if let Some(ref mut t) = spec.template {
                *t = t.trim().to_string();
            }
            if let Some(ref mut temp) = spec.temp {
                if let Some(ref mut t) = temp.template {
                    *t = t.trim().to_string();
                }
            }
        }
    }

    pub fn from_file(path: impl AsRef<Path>) -> Result<Self> {
        let path_ref = path.as_ref();
        let (_, raw) = read_regular_policy_file(path_ref)?;
        Self::from_toml_str(&raw)
    }

    pub fn is_empty(&self) -> bool {
        self.default_template.is_none()
            && self.defaults == PolicyPatch::default()
            && self.templates.is_empty()
            && self.users.is_empty()
    }

    pub fn validate(&self) -> Result<()> {
        self.defaults.validate("[defaults]")?;

        if let Some(ref default_tpl) = self.default_template {
            let trimmed = default_tpl.trim();
            if trimmed.is_empty() {
                bail!("default_template must not be empty");
            }
            if !self.templates.contains_key(trimmed) {
                bail!("unknown default_template '{trimmed}' (not defined in [templates])");
            }
        }

        for (name, spec) in &self.templates {
            let scope = format!("[templates.{name}]");
            spec.patch.validate(&scope)?;
            if let Some(ref parent) = spec.extends {
                if !self.templates.contains_key(parent) {
                    bail!("{scope}: unknown extends parent template '{parent}'");
                }
            }
        }

        // Cycle detection for every template inheritance chain
        for name in self.templates.keys() {
            let _ = self.template_chain(name)?;
        }

        for (user, spec) in &self.users {
            let scope = format!("[users.{user}]");
            spec.patch.validate(&scope)?;
            if let Some(ref tpl) = spec.template {
                if !self.templates.contains_key(tpl) {
                    bail!("{scope}: unknown template '{tpl}'");
                }
            }
            if let Some(ref temp) = spec.temp {
                let temp_scope = format!("[users.{user}.temp]");
                parse_temp_until(&temp.until)
                    .with_context(|| format!("{temp_scope}: invalid until"))?;
                temp.patch.validate(&temp_scope)?;
                if let Some(ref tpl) = temp.template {
                    if !self.templates.contains_key(tpl) {
                        bail!("{temp_scope}: unknown template '{tpl}'");
                    }
                }
            }
        }

        Ok(())
    }

    /// Return inheritance chain ordered from root ancestor to `name`.
    fn template_chain<'a>(&'a self, name: &'a str) -> Result<Vec<&'a str>> {
        let mut chain = Vec::new();
        let mut visited = BTreeSet::new();
        let mut cur = Some(name);
        while let Some(tpl_name) = cur {
            if !visited.insert(tpl_name) {
                bail!("cyclic template inheritance detected involving '{tpl_name}'");
            }
            let spec = self
                .templates
                .get(tpl_name)
                .ok_or_else(|| anyhow!("unknown template '{tpl_name}'"))?;
            chain.push(tpl_name);
            cur = spec.extends.as_deref();
        }
        chain.reverse();
        Ok(chain)
    }

    /// Resolve the effective policy for `platform_user` at timestamp `now`.
    ///
    /// Inheritance order:
    /// 1. Built-in defaults (aligned with `scheduler_policy`)
    /// 2. `[defaults]`
    /// 3. Permanent template chain (`extends` ancestors -> selected template)
    ///    - Explicit `[users.<user>].template`, else
    ///    - `[templates.admin]` when `is_admin` and defined, else
    ///    - `default_template` when defined
    /// 4. Permanent `[users.<user>]` per-field overrides
    /// 5. Active `[users.<user>.temp]` override when `now <= temp.until`:
    ///    - Optional `temp.template` chain, then `temp` per-field overrides
    ///
    /// If no TOML layer explicitly sets `max_concurrent`, `db_max_concurrent` is used.
    pub fn resolve_user_at(
        &self,
        platform_user: &str,
        is_admin: bool,
        now: DateTime<Utc>,
        db_max_concurrent: usize,
        scheduler_policy: &SchedulerPolicy,
    ) -> EffectiveUserPolicy {
        let mut effective = EffectiveUserPolicy::from_scheduler_policy(scheduler_policy);
        let mut explicit_max_concurrent = false;

        // Layer 1: [defaults]
        effective.apply_patch(&self.defaults, &mut explicit_max_concurrent);

        let user_spec = self.users.get(platform_user);

        // Layer 2: permanent template chain
        let selected_template: Option<&str> = user_spec
            .and_then(|u| u.template.as_deref())
            .or_else(|| {
                if is_admin && self.templates.contains_key("admin") {
                    Some("admin")
                } else {
                    None
                }
            })
            .or(self.default_template.as_deref());

        if let Some(tpl_name) = selected_template {
            if let Ok(chain) = self.template_chain(tpl_name) {
                for name in chain {
                    if let Some(spec) = self.templates.get(name) {
                        effective.apply_patch(&spec.patch, &mut explicit_max_concurrent);
                    }
                }
            }
        }

        // Layer 3: permanent [users.<platform_user>] per-field overrides
        if let Some(spec) = user_spec {
            effective.apply_patch(&spec.patch, &mut explicit_max_concurrent);

            // Layer 4: temporary [users.<platform_user>.temp] override when now <= until
            if let Some(ref temp) = spec.temp {
                if let Ok(until_dt) = parse_temp_until(&temp.until) {
                    if now <= until_dt {
                        if let Some(ref temp_tpl) = temp.template {
                            if let Ok(chain) = self.template_chain(temp_tpl) {
                                for name in chain {
                                    if let Some(tpl_spec) = self.templates.get(name) {
                                        effective.apply_patch(
                                            &tpl_spec.patch,
                                            &mut explicit_max_concurrent,
                                        );
                                    }
                                }
                            }
                        }
                        effective.apply_patch(&temp.patch, &mut explicit_max_concurrent);
                        effective.temp_active = true;
                        effective.temp_until = Some(until_dt);
                        effective.temp_reason = temp.reason.clone();
                    }
                }
            }
        }

        // Compatibility fallback to SQLite users.max_concurrent when not overridden by TOML
        if !explicit_max_concurrent && db_max_concurrent > 0 {
            effective.max_concurrent = db_max_concurrent;
        }

        effective
    }

    pub fn resolve_with_db_quota(
        &self,
        platform_user: &str,
        is_admin: bool,
        db_max_concurrent: usize,
        scheduler_policy: &SchedulerPolicy,
    ) -> EffectiveUserPolicy {
        self.resolve_user_at(
            platform_user,
            is_admin,
            Utc::now(),
            db_max_concurrent,
            scheduler_policy,
        )
    }

    pub fn resolve(
        &self,
        platform_user: &str,
        is_admin: bool,
        scheduler_policy: &SchedulerPolicy,
    ) -> EffectiveUserPolicy {
        self.resolve_user_at(platform_user, is_admin, Utc::now(), 0, scheduler_policy)
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PolicyStatus {
    pub source_path: Option<String>,
    pub loaded_at: Option<DateTime<Utc>>,
    pub last_error: Option<String>,
    pub default_template: Option<String>,
    pub defaults: PolicyPatch,
    pub templates: BTreeMap<String, TemplateSpec>,
    pub users: BTreeMap<String, UserPolicySpec>,
}

/// Manages active `PolicyConfig`, optional backing file, and safe hot-reload.
#[derive(Debug, Clone)]
pub struct PolicyManager {
    config: PolicyConfig,
    source_path: Option<PathBuf>,
    last_mtime: Option<SystemTime>,
    last_len: Option<u64>,
    last_content: Option<String>,
    loaded_at: Option<DateTime<Utc>>,
    last_error: Option<String>,
}

fn read_regular_policy_file(path: &Path) -> Result<(std::fs::Metadata, String)> {
    use std::io::Read;
    let mut file = std::fs::File::open(path)
        .with_context(|| format!("open policy file '{}'", path.display()))?;
    let meta = file
        .metadata()
        .with_context(|| format!("stat policy file '{}'", path.display()))?;
    if !meta.is_file() {
        bail!("policy path '{}' is not a regular file", path.display());
    }
    const MAX_POLICY_FILE_BYTES: u64 = 4 * 1024 * 1024;
    if meta.len() > MAX_POLICY_FILE_BYTES {
        bail!(
            "policy file '{}' exceeds maximum allowed size ({} bytes)",
            path.display(),
            MAX_POLICY_FILE_BYTES
        );
    }
    let mut raw = String::new();
    file.read_to_string(&mut raw)
        .with_context(|| format!("read policy file '{}'", path.display()))?;
    Ok((meta, raw))
}

impl Default for PolicyManager {
    fn default() -> Self {
        Self::empty()
    }
}

impl PolicyManager {
    pub fn empty() -> Self {
        Self {
            config: PolicyConfig::default(),
            source_path: None,
            last_mtime: None,
            last_len: None,
            last_content: None,
            loaded_at: None,
            last_error: None,
        }
    }

    pub fn from_config(config: PolicyConfig) -> Self {
        Self {
            config,
            source_path: None,
            last_mtime: None,
            last_len: None,
            last_content: None,
            loaded_at: Some(Utc::now()),
            last_error: None,
        }
    }

    pub fn from_file(path: PathBuf) -> Result<Self> {
        let (meta, raw) = read_regular_policy_file(&path)?;
        let mtime = meta.modified().ok();
        let len = meta.len();
        let config = PolicyConfig::from_toml_str(&raw)?;
        Ok(Self {
            config,
            source_path: Some(path),
            last_mtime: mtime,
            last_len: Some(len),
            last_content: Some(raw),
            loaded_at: Some(Utc::now()),
            last_error: None,
        })
    }

    pub fn config(&self) -> &PolicyConfig {
        &self.config
    }

    pub fn set_config(&mut self, config: PolicyConfig) {
        self.config = config;
        self.loaded_at = Some(Utc::now());
        self.last_error = None;
    }

    pub fn source_path(&self) -> Option<&Path> {
        self.source_path.as_deref()
    }

    pub fn loaded_at(&self) -> Option<DateTime<Utc>> {
        self.loaded_at
    }

    pub fn last_error(&self) -> Option<&str> {
        self.last_error.as_deref()
    }

    /// Force reload from `source_path`.
    /// On failure, logs `warn!`, records `last_error`, and keeps the previous valid policy intact.
    pub fn reload(&mut self) -> Result<bool> {
        let Some(ref path) = self.source_path else {
            return Ok(false);
        };
        let (meta, raw) = match read_regular_policy_file(path) {
            Ok(v) => v,
            Err(e) => {
                let msg = format!("{e:#}");
                warn!(error = %msg, "policy reload failed; keeping previous policy");
                // Do not update last_content on I/O failure so chmod/restore retries cleanly
                self.last_error = Some(msg);
                return Err(e);
            }
        };
        let mtime = meta.modified().ok();
        let len = meta.len();
        match PolicyConfig::from_toml_str(&raw) {
            Ok(new_cfg) => {
                self.config = new_cfg;
                self.last_mtime = mtime;
                self.last_len = Some(len);
                self.last_content = Some(raw);
                self.loaded_at = Some(Utc::now());
                self.last_error = None;
                Ok(true)
            }
            Err(e) => {
                let msg = format!("{e:#}");
                warn!(
                    path = %path.display(),
                    error = %msg,
                    "policy reload failed; keeping previous valid policy"
                );
                // Record failed content so tick loop doesn't spam logs until file content changes again
                self.last_mtime = mtime;
                self.last_len = Some(len);
                self.last_content = Some(raw);
                self.last_error = Some(msg);
                Err(e)
            }
        }
    }

    /// Check file content/metadata and hot-reload if changed (or recover from a prior I/O error).
    /// Returns `true` if a new valid policy was loaded; never panics or disrupts active policy.
    pub fn reload_if_changed(&mut self) -> bool {
        let Some(ref path) = self.source_path else {
            return false;
        };
        let (meta, raw) = match read_regular_policy_file(path) {
            Ok(v) => v,
            Err(e) => {
                let msg = format!("{e:#}");
                if self.last_error.as_deref() != Some(msg.as_str()) {
                    warn!(error = %msg, "policy file check failed; keeping previous policy");
                    self.last_error = Some(msg);
                }
                return false;
            }
        };
        let mtime = meta.modified().ok();
        let len = Some(meta.len());
        if self.last_content.as_deref() == Some(raw.as_str()) {
            // Content is unchanged; if we previously had an I/O error (e.g. file temporarily deleted/unreadable)
            // and the file is back with the last valid content, clear the stale error.
            if self.last_error.is_some() && PolicyConfig::from_toml_str(&raw).is_ok() {
                self.last_error = None;
                self.last_mtime = mtime;
                self.last_len = len;
            }
            return false;
        }
        match PolicyConfig::from_toml_str(&raw) {
            Ok(new_cfg) => {
                self.config = new_cfg;
                self.last_mtime = mtime;
                self.last_len = len;
                self.last_content = Some(raw);
                self.loaded_at = Some(Utc::now());
                self.last_error = None;
                true
            }
            Err(e) => {
                let msg = format!("{e:#}");
                warn!(
                    path = %path.display(),
                    error = %msg,
                    "policy hot-reload failed; keeping previous valid policy"
                );
                self.last_mtime = mtime;
                self.last_len = len;
                self.last_content = Some(raw);
                self.last_error = Some(msg);
                false
            }
        }
    }

    pub fn status(&self) -> PolicyStatus {
        PolicyStatus {
            source_path: self
                .source_path
                .as_ref()
                .map(|p| p.display().to_string()),
            loaded_at: self.loaded_at,
            last_error: self.last_error.clone(),
            default_template: self.config.default_template.clone(),
            defaults: self.config.defaults.clone(),
            templates: self.config.templates.clone(),
            users: self.config.users.clone(),
        }
    }
}
