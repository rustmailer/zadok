#![allow(dead_code)]
//! # `pipeline` module
//!
//! Feeds raw email JSON data into the VRL script engine for filtering and transformation.
//!
//! ## Flow
//!
//! ```text
//! raw JSON  →  Value  →  compile(script)  →  resolve(target, program, tz)  →  Option<Value>
//! ```

use std::collections::BTreeMap;

use serde_json::Value as JsonValue;
use vrl::{
    compiler::{
        compile,
        runtime::Runtime,
        state::RuntimeState,
        Program, TargetValueRef, TimeZone,
    },
    stdlib,
    value::Value as VrlValue,
};

use crate::error::{VrlSnafu, AppError};

// ─── Compiled script (cached in ScriptCache) ─────────────────────────────────────

/// A VRL program that has passed compilation.
/// Compilation is expensive; do it at startup / config update, then call [`CompiledScript::run`] at runtime.
pub struct CompiledScript {
    program: Program,
}

impl CompiledScript {
    /// Compile VRL source, returning [`AppError`] with diagnostics on failure.
    pub fn compile(source: &str) -> Result<Self, AppError> {
        let fns = stdlib::all();
        let result = compile(source, &fns).map_err(|diags| {
            let msg = diags
                .iter()
                .map(|d| format!("E{:03}: {}", d.code, d.message))
                .collect::<Vec<_>>()
                .join("; ");
            VrlSnafu { message: format!("compile error: {msg}") }.build()
        })?;

        Ok(Self {
            program: result.program,
        })
    }

    /// Run the compiled VRL program against a single mail Payload.
    ///
    /// - Returns `Ok(Some(value))`: script completed normally, with the (possibly modified) value.
    /// - Returns `Ok(None)`: script called `abort` or set root to null, meaning drop this mail.
    /// - Returns `Err(...)`: script runtime error.
    pub fn run(&self, payload: &mut VrlValue) -> Result<Option<VrlValue>, AppError> {
        let mut metadata = VrlValue::Object(BTreeMap::new());

        let timezone = TimeZone::default();
        let mut runtime = Runtime::new(RuntimeState::default());

        let result = {
            let mut target = TargetValueRef {
                value: payload,
                metadata: &mut metadata,
                secrets: &mut Default::default(),
            };
            runtime.resolve(&mut target, &self.program, &timezone)
        }; // target dropped — mutable borrow of payload released.

        match result {
            Ok(value) => {
                if matches!(value, VrlValue::Null) {
                    Ok(None)
                } else {
                    Ok(Some(payload.clone()))
                }
            }
            Err(terminate) => Err(VrlSnafu { message: terminate.to_string() }.build()),
        }
    }
}

// ─── Pipeline entry functions ──────────────────────────────────────────────────

/// Convert [`serde_json::Value`] to VRL [`Value`].
pub fn json_to_vrl(value: JsonValue) -> Result<VrlValue, AppError> {
    Ok(VrlValue::from(value))
}

/// Convert VRL [`Value`] back to [`serde_json::Value`] for the Dispatcher.
pub fn vrl_to_json(value: VrlValue) -> Result<JsonValue, AppError> {
    serde_json::to_value(&value)
        .map_err(|e| VrlSnafu { message: e.to_string() }.build())
}

/// Full Pipeline: run format script then user script against raw email data.
///
/// # Parameters
/// - `raw_payload`: raw JSON received from the mail provider
/// - `format_script`: optional built-in format transformation (e.g. Discord, Slack)
/// - `user_script`: optional user-provided VRL script
///
/// # Returns
/// - `Ok(Some(json))`: processed final Payload, should be forwarded
/// - `Ok(None)`: script decided to drop this email, should not be forwarded
pub async fn run_pipeline(
    raw_payload: JsonValue,
    format_script: Option<&CompiledScript>,
    user_script: Option<&CompiledScript>,
) -> Result<Option<JsonValue>, AppError> {
    // Step 1: run built-in format transformation if present
    let after_format = match format_script {
        Some(script) => {
            let mut vrl_value = json_to_vrl(raw_payload)?;
            match script.run(&mut vrl_value)? {
                None => return Ok(None),
                Some(v) => vrl_to_json(v)?,
            }
        }
        None => raw_payload,
    };

    // Step 2: run user script if present
    let Some(script) = user_script else {
        return Ok(Some(after_format));
    };

    let mut vrl_value = json_to_vrl(after_format)?;
    match script.run(&mut vrl_value)? {
        None => Ok(None),
        Some(vrl_value) => Ok(Some(vrl_to_json(vrl_value)?)),
    }
}

// ─── Tests ─────────────────────────────────────────────────────────────────────

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    /// Demo: VRL script reads and mutates JSON fields
    #[test]
    fn test_vrl_field_mutation() {
        let source = r#"
            .subject = upcase(string!(.subject))
            .processed = true
        "#;

        let script = CompiledScript::compile(source).expect("should compile");

        let raw = json!({
            "from": "alice@example.com",
            "subject": "hello world",
            "body": "test email body"
        });

        let mut vrl_val = json_to_vrl(raw).unwrap();
        let result = script.run(&mut vrl_val).unwrap();

        let output = vrl_to_json(result.unwrap()).unwrap();
        assert_eq!(output["subject"], "HELLO WORLD");
        assert_eq!(output["processed"], true);
    }

    /// Demo: VRL script drops email by returning null (filtering)
    #[test]
    fn test_vrl_drop_email() {
        let source = r#"
            if starts_with(string!(.from), "noreply") {
                null  # returning null means drop
            } else {
                .
            }
        "#;

        let script = CompiledScript::compile(source).expect("should compile");

        let raw = json!({ "from": "noreply@github.com", "subject": "CI passed" });
        let mut vrl_val = json_to_vrl(raw).unwrap();
        let result = script.run(&mut vrl_val).unwrap();

        assert!(result.is_none(), "noreply email should be dropped");
    }

    /// Verify the built-in format scripts compile
    #[test]
    fn test_builtin_format_scripts_compile() {
        let discord = include_str!("../format/discord.vrl");
        assert!(
            CompiledScript::compile(discord).is_ok(),
            "discord.vrl: {:?}",
            CompiledScript::compile(discord).err()
        );

        let slack = include_str!("../format/slack.vrl");
        assert!(
            CompiledScript::compile(slack).is_ok(),
            "slack.vrl: {:?}",
            CompiledScript::compile(slack).err()
        );

        let telegram = include_str!("../format/telegram.vrl");
        assert!(
            CompiledScript::compile(telegram).is_ok(),
            "telegram.vrl: {:?}",
            CompiledScript::compile(telegram).err()
        );
    }
}
