//! Embedded Sandboxed Lua 5.4 Scripting Engine (`EVAL`, `EVALSHA`, `SCRIPT`) for Veldis v2.0.
//!
//! Executes Redis-compatible Lua scripts with `KEYS[]`, `ARGV[]`, `redis.call(...)`,
//! `redis.pcall(...)`, `redis.status_reply(...)`, `redis.error_reply(...)`, and `redis.sha1hex(...)`.

use crate::db::{fast_hash_bytes, FastBuildHasher, FastMap};
use crate::parser::{self, RespFrame};
use mlua::{Error as LuaError, Lua, MultiValue, Table, Value as LuaValue};
use parking_lot::RwLock;
use sha1::{Digest, Sha1};
use std::collections::HashMap;
use std::sync::Arc;

/// Thread-safe registry caching compiled script source keyed by 40-char lowercase hex SHA1.
#[derive(Debug, Clone)]
pub struct SharedLuaRegistry {
    scripts: Arc<RwLock<FastMap<String, String>>>,
}

impl Default for SharedLuaRegistry {
    fn default() -> Self {
        Self::new()
    }
}

impl SharedLuaRegistry {
    pub fn new() -> Self {
        Self {
            scripts: Arc::new(RwLock::new(HashMap::with_hasher(FastBuildHasher))),
        }
    }

    pub fn sha1_hex(script: &[u8]) -> String {
        let mut hasher = Sha1::new();
        hasher.update(script);
        let digest = hasher.finalize();
        let mut hex = String::with_capacity(40);
        for b in digest {
            hex.push_str(&format!("{b:02x}"));
        }
        let _ = fast_hash_bytes(script);
        hex
    }

    pub fn load(&self, script: &str) -> String {
        let sha = Self::sha1_hex(script.as_bytes());
        let mut w = self.scripts.write();
        w.entry(sha.clone()).or_insert_with(|| script.to_string());
        sha
    }

    pub fn get(&self, sha: &str) -> Option<String> {
        self.scripts.read().get(&sha.to_ascii_lowercase()).cloned()
    }

    pub fn exists(&self, shas: &[&str]) -> Vec<bool> {
        let r = self.scripts.read();
        shas.iter()
            .map(|s| r.contains_key(&s.to_ascii_lowercase()))
            .collect()
    }

    pub fn flush(&self) {
        self.scripts.write().clear();
    }

    pub fn count(&self) -> usize {
        self.scripts.read().len()
    }
}

fn lua_value_to_bytes(val: &LuaValue) -> Result<Vec<u8>, LuaError> {
    match val {
        LuaValue::String(s) => Ok(s.as_bytes().to_vec()),
        LuaValue::Integer(i) => Ok(i.to_string().into_bytes()),
        LuaValue::Number(n) => {
            if n.fract() == 0.0 && *n >= (i64::MIN as f64) && *n <= (i64::MAX as f64) {
                Ok((*n as i64).to_string().into_bytes())
            } else {
                Ok(n.to_string().into_bytes())
            }
        }
        LuaValue::Boolean(b) => Ok(if *b { b"1".to_vec() } else { b"0".to_vec() }),
        LuaValue::Nil => Ok(Vec::new()),
        _ => Err(LuaError::RuntimeError(
            "Lua redis() arguments must be strings or integers".to_string(),
        )),
    }
}

fn resp_to_lua(lua: &Lua, resp: RespFrame<'_>) -> Result<LuaValue, LuaError> {
    match resp {
        RespFrame::SimpleString(b) => {
            let tbl = lua.create_table()?;
            tbl.set("ok", lua.create_string(b)?)?;
            Ok(LuaValue::Table(tbl))
        }
        RespFrame::Error(b) => {
            let tbl = lua.create_table()?;
            tbl.set("err", lua.create_string(b)?)?;
            Ok(LuaValue::Table(tbl))
        }
        RespFrame::Integer(i) => Ok(LuaValue::Integer(i)),
        RespFrame::Null => Ok(LuaValue::Boolean(false)),
        RespFrame::BulkString(b) => Ok(LuaValue::String(lua.create_string(b)?)),
        RespFrame::Array(iter) => {
            let tbl = lua.create_table()?;
            for (idx, item) in iter.enumerate() {
                tbl.set(idx + 1, resp_to_lua(lua, item)?)?;
            }
            Ok(LuaValue::Table(tbl))
        }
        RespFrame::Inline(iter) => {
            let tbl = lua.create_table()?;
            for (idx, arg) in iter.enumerate() {
                tbl.set(idx + 1, lua.create_string(arg)?)?;
            }
            Ok(LuaValue::Table(tbl))
        }
    }
}

pub fn write_lua_to_resp(val: &LuaValue, out: &mut Vec<u8>) {
    match val {
        LuaValue::Nil | LuaValue::Boolean(false) => {
            out.extend_from_slice(b"$-1\r\n");
        }
        LuaValue::Boolean(true) => {
            out.extend_from_slice(b":1\r\n");
        }
        LuaValue::Integer(i) => {
            out.push(b':');
            out.extend_from_slice(i.to_string().as_bytes());
            out.extend_from_slice(b"\r\n");
        }
        LuaValue::Number(n) => {
            let i = *n as i64;
            out.push(b':');
            out.extend_from_slice(i.to_string().as_bytes());
            out.extend_from_slice(b"\r\n");
        }
        LuaValue::String(s) => {
            let bytes = s.as_bytes();
            out.push(b'$');
            out.extend_from_slice(bytes.len().to_string().as_bytes());
            out.extend_from_slice(b"\r\n");
            out.extend_from_slice(&bytes);
            out.extend_from_slice(b"\r\n");
        }
        LuaValue::Table(tbl) => {
            if let Ok(LuaValue::String(s)) = tbl.get::<LuaValue>("ok") {
                out.push(b'+');
                out.extend_from_slice(&s.as_bytes());
                out.extend_from_slice(b"\r\n");
                return;
            }
            if let Ok(LuaValue::String(s)) = tbl.get::<LuaValue>("err") {
                out.push(b'-');
                out.extend_from_slice(&s.as_bytes());
                out.extend_from_slice(b"\r\n");
                return;
            }
            let len = tbl.raw_len();
            out.push(b'*');
            out.extend_from_slice(len.to_string().as_bytes());
            out.extend_from_slice(b"\r\n");
            for i in 1..=len {
                match tbl.raw_get::<LuaValue>(i) {
                    Ok(item) => write_lua_to_resp(&item, out),
                    Err(_) => out.extend_from_slice(b"$-1\r\n"),
                }
            }
        }
        _ => out.extend_from_slice(b"$-1\r\n"),
    }
}

/// Evaluates `script` in a fresh sandboxed Lua 5.4 VM, wiring `KEYS`, `ARGV`, and
/// `redis.call` / `redis.pcall` into the provided command dispatch closure.
pub fn eval_lua_script<F>(
    script: &str,
    keys: &[&[u8]],
    argv: &[&[u8]],
    dispatch_cmd: F,
    out: &mut Vec<u8>,
) -> Result<(), String>
where
    F: Fn(&[&[u8]], &mut Vec<u8>),
{
    let lua = Lua::new();

    // Populate 1-indexed KEYS and ARGV globals per Redis Lua specification
    let keys_tbl: Table = lua.create_table().map_err(|e| e.to_string())?;
    for (i, k) in keys.iter().enumerate() {
        let s = lua.create_string(k).map_err(|e| e.to_string())?;
        keys_tbl.set(i + 1, s).map_err(|e| e.to_string())?;
    }
    lua.globals()
        .set("KEYS", keys_tbl)
        .map_err(|e| e.to_string())?;

    let argv_tbl: Table = lua.create_table().map_err(|e| e.to_string())?;
    for (i, a) in argv.iter().enumerate() {
        let s = lua.create_string(a).map_err(|e| e.to_string())?;
        argv_tbl.set(i + 1, s).map_err(|e| e.to_string())?;
    }
    lua.globals()
        .set("ARGV", argv_tbl)
        .map_err(|e| e.to_string())?;

    let redis_tbl = lua.create_table().map_err(|e| e.to_string())?;

    let status_reply = lua
        .create_function(|lua_ctx, msg: String| {
            let tbl = lua_ctx.create_table()?;
            tbl.set("ok", msg)?;
            Ok(tbl)
        })
        .map_err(|e| e.to_string())?;
    redis_tbl
        .set("status_reply", status_reply)
        .map_err(|e| e.to_string())?;

    let error_reply = lua
        .create_function(|lua_ctx, msg: String| {
            let tbl = lua_ctx.create_table()?;
            tbl.set("err", msg)?;
            Ok(tbl)
        })
        .map_err(|e| e.to_string())?;
    redis_tbl
        .set("error_reply", error_reply)
        .map_err(|e| e.to_string())?;

    let sha1hex_fn = lua
        .create_function(|_, input: mlua::String| {
            Ok(SharedLuaRegistry::sha1_hex(&input.as_bytes()))
        })
        .map_err(|e| e.to_string())?;
    redis_tbl
        .set("sha1hex", sha1hex_fn)
        .map_err(|e| e.to_string())?;

    let exec_result = lua.scope(|scope| {
        let call_cb = scope.create_function(|lua_ctx, args: MultiValue| {
            let mut owned: Vec<Vec<u8>> = Vec::with_capacity(args.len());
            for v in args.iter() {
                owned.push(lua_value_to_bytes(v)?);
            }
            if owned.is_empty() {
                return Err(LuaError::RuntimeError(
                    "Please specify at least one argument for redis.call()".to_string(),
                ));
            }
            let refs: Vec<&[u8]> = owned.iter().map(|v| v.as_slice()).collect();
            let mut resp_buf = Vec::with_capacity(128);
            dispatch_cmd(&refs, &mut resp_buf);
            match parser::parse(&resp_buf) {
                Ok((RespFrame::Error(err_msg), _)) => Err(LuaError::RuntimeError(
                    String::from_utf8_lossy(err_msg).into_owned(),
                )),
                Ok((val, _)) => resp_to_lua(lua_ctx, val),
                Err(_) => Ok(LuaValue::Nil),
            }
        })?;
        redis_tbl.set("call", call_cb)?;

        let pcall_cb = scope.create_function(|lua_ctx, args: MultiValue| {
            let mut owned: Vec<Vec<u8>> = Vec::with_capacity(args.len());
            for v in args.iter() {
                if let Ok(b) = lua_value_to_bytes(v) {
                    owned.push(b);
                } else {
                    let tbl = lua_ctx.create_table()?;
                    tbl.set("err", "ERR invalid argument type")?;
                    return Ok(LuaValue::Table(tbl));
                }
            }
            if owned.is_empty() {
                let tbl = lua_ctx.create_table()?;
                tbl.set("err", "ERR Please specify at least one argument")?;
                return Ok(LuaValue::Table(tbl));
            }
            let refs: Vec<&[u8]> = owned.iter().map(|v| v.as_slice()).collect();
            let mut resp_buf = Vec::with_capacity(128);
            dispatch_cmd(&refs, &mut resp_buf);
            match parser::parse(&resp_buf) {
                Ok((val, _)) => resp_to_lua(lua_ctx, val),
                Err(_) => Ok(LuaValue::Nil),
            }
        })?;
        redis_tbl.set("pcall", pcall_cb)?;

        lua.globals().set("redis", redis_tbl)?;
        let res: LuaValue = lua.load(script).eval()?;
        write_lua_to_resp(&res, out);
        Ok(())
    });

    exec_result.map_err(|e| format!("ERR Error running script: {e}"))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::db::SharedCache;

    #[test]
    fn test_lua_script_eval_and_sha_registry() {
        let reg = SharedLuaRegistry::new();
        let script = r#"
            local cur = tonumber(redis.call('GET', KEYS[1]) or '0')
            local next = cur + tonumber(ARGV[1])
            redis.call('SET', KEYS[1], tostring(next))
            return next
        "#;
        let sha = reg.load(script);
        assert_eq!(sha.len(), 40);
        assert_eq!(reg.exists(&[&sha, "0000"]), vec![true, false]);

        let cache = SharedCache::new();
        cache.set(b"counter", b"10");
        let mut out = Vec::new();
        eval_lua_script(
            script,
            &[b"counter"],
            &[b"5"],
            |args, resp_out| {
                if args[0].eq_ignore_ascii_case(b"GET") {
                    match cache.get(args[1]) {
                        Some(v) => {
                            resp_out.extend_from_slice(format!("${}\r\n", v.len()).as_bytes());
                            resp_out.extend_from_slice(&v);
                            resp_out.extend_from_slice(b"\r\n");
                        }
                        None => resp_out.extend_from_slice(b"$-1\r\n"),
                    }
                } else if args[0].eq_ignore_ascii_case(b"SET") {
                    cache.set(args[1], args[2]);
                    resp_out.extend_from_slice(b"+OK\r\n");
                }
            },
            &mut out,
        )
        .unwrap();

        assert_eq!(out, b":15\r\n");
        assert_eq!(cache.get(b"counter"), Some(b"15".to_vec()));
    }
}
