//! What `@actions/core` does: inputs, outputs, state and log commands.

use std::env;
use std::fs::OpenOptions;
use std::io::Write;
use std::time::{SystemTime, UNIX_EPOCH};

use anyhow::{Context, Result, bail};

pub fn env_var(name: &str) -> Option<String> {
    env::var(name).ok().filter(|it| !it.is_empty())
}

pub fn input(name: &str) -> String {
    let name = format!("INPUT_{}", name.replace(' ', "_").to_uppercase());
    env::var(name).unwrap_or_default().trim().to_owned()
}

pub fn required_input(name: &str) -> Result<String> {
    let value = input(name);
    if value.is_empty() {
        bail!("Input required and not supplied: {name}");
    }
    Ok(value)
}

pub fn input_lines(name: &str) -> Vec<String> {
    input(name)
        .lines()
        .map(|line| match line.strip_prefix('!') {
            Some(rest) => format!("!{}", rest.trim()),
            None => line.trim().to_owned(),
        })
        .filter(|line| !line.is_empty())
        .collect()
}

pub fn input_bool(name: &str) -> bool {
    input(name).eq_ignore_ascii_case("true")
}

fn escape(message: &str) -> String {
    message
        .replace('%', "%25")
        .replace('\r', "%0D")
        .replace('\n', "%0A")
}

pub fn info(message: &str) {
    println!("{message}");
}

pub fn is_debug() -> bool {
    env::var("RUNNER_DEBUG").is_ok_and(|it| it == "1")
}

pub fn debug(message: impl FnOnce() -> String) {
    if is_debug() {
        println!("::debug::{}", escape(&message()));
    }
}

pub fn warning(message: &str) {
    println!("::warning::{}", escape(message));
}

pub fn error(message: &str) {
    println!("::error::{}", escape(message));
}

pub fn mask(secret: &str) {
    println!("::add-mask::{}", escape(secret));
}

pub fn set_output(name: &str, value: &str) -> Result<()> {
    file_command("GITHUB_OUTPUT", name, value)
}

pub fn export_env(name: &str, value: &str) -> Result<()> {
    file_command("GITHUB_ENV", name, value)
}

pub fn save_state(name: &str, value: &str) -> Result<()> {
    file_command("GITHUB_STATE", name, value)
}

pub fn state(name: &str) -> String {
    env::var(format!("STATE_{name}")).unwrap_or_default()
}

fn file_command(file: &str, name: &str, value: &str) -> Result<()> {
    let path = env_var(file).with_context(|| format!("{file} is not set"))?;
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |it| it.as_nanos());
    // Nobody can write a value ahead of time that ends early.
    let mut delimiter = format!("ghadelimiter_{nanos:x}_{}", std::process::id());
    while value.contains(&delimiter) {
        delimiter.push('_');
    }
    let message = format!("{name}<<{delimiter}\n{value}\n{delimiter}\n");
    OpenOptions::new()
        .append(true)
        .open(&path)
        .and_then(|mut it| it.write_all(message.as_bytes()))
        .with_context(|| format!("cannot write to {path}"))
}
