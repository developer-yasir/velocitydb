#![deny(warnings)]

use mimalloc::MiMalloc;
use veldis::aof::AofSyncMode;
use veldis::network::{
    parse_eviction_policy, parse_memory_limit, ServerContext, ServerRuntimeConfig,
};
use veldis::{network, security, studio_api};

#[global_allocator]
static GLOBAL: MiMalloc = MiMalloc;

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let args: Vec<String> = std::env::args().collect();

    let mut bind_override: Option<String> = None;
    let mut port_override: Option<u16> = None;
    let mut studio_bind_override: Option<String> = None;
    let mut studio_enabled = std::env::var("STUDIO_ENABLED")
        .map(|v| !v.trim().eq_ignore_ascii_case("false") && v.trim() != "0")
        .unwrap_or(true);
    let mut appendonly_override: Option<bool> = None;
    let mut appendfsync_override: Option<AofSyncMode> = None;
    let mut io_engine_override: Option<String> = None;
    let mut data_dir_override: Option<String> = None;
    let mut requirepass_override: Option<String> = None;
    let mut maxmemory_override: Option<usize> = None;
    let mut policy_override: Option<veldis::db::EvictionPolicy> = None;
    let mut tls_cert_override: Option<String> = None;
    let mut tls_key_override: Option<String> = None;
    let mut tls_ca_override: Option<String> = None;

    let mut i = 1usize;
    while i < args.len() {
        match args[i].as_str() {
            "-h" | "--help" => {
                println!(
                    "Veldis v{} — High-Performance Multi-Core Cache & Store\n\n\
                     USAGE:\n  veldis [OPTIONS]\n\n\
                     OPTIONS:\n  \
                       -p, --port <PORT>                Client RESP listen port (default: 6379)\n  \
                       --bind <IP_OR_ADDR>              Bind IP or IP:PORT (default: 0.0.0.0:6379)\n  \
                       --studio-bind <ADDR>             Studio HTTP/WS bind address (default: 0.0.0.0:8080)\n  \
                       --no-studio                      Disable embedded Studio HTTP/WS API\n  \
                       --io-engine <epoll|io_uring>     Network I/O backend (default: epoll)\n  \
                       --appendonly <yes|no>            Enable or disable AOF persistence (default: yes)\n  \
                       --appendfsync <mode>             AOF fsync mode: always | everysec | no\n  \
                       --dir, --data-dir <PATH>         Data directory for AOF files (default: .)\n  \
                       --requirepass <PASS>             Require AUTH password for default user\n  \
                       --maxmemory <SIZE>               Memory limit (e.g. 512mb, 2gb, 0=unlimited)\n  \
                       --maxmemory-policy <POLICY>      allkeys-lru | allkeys-lfu | volatile-lru | volatile-lfu | noeviction\n  \
                       --tls-cert <PATH>                PEM TLS server certificate chain\n  \
                       --tls-key <PATH>                 PEM TLS private key\n  \
                       --tls-ca <PATH>                  Optional client CA for mutual TLS (mTLS)\n  \
                       -v, --version                    Print version and exit",
                    env!("CARGO_PKG_VERSION")
                );
                return Ok(());
            }
            "-v" | "--version" => {
                println!("veldis {}", env!("CARGO_PKG_VERSION"));
                return Ok(());
            }
            "-p" | "--port" if i + 1 < args.len() => {
                i += 1;
                port_override = args[i].parse::<u16>().ok();
            }
            "--bind" if i + 1 < args.len() => {
                i += 1;
                bind_override = Some(args[i].clone());
            }
            "--studio-bind" if i + 1 < args.len() => {
                i += 1;
                studio_bind_override = Some(args[i].clone());
            }
            "--studio-port" if i + 1 < args.len() => {
                i += 1;
                if let Ok(p) = args[i].parse::<u16>() {
                    studio_bind_override = Some(format!("0.0.0.0:{p}"));
                }
            }
            "--no-studio" => {
                studio_enabled = false;
            }
            "--io-engine" if i + 1 < args.len() => {
                i += 1;
                io_engine_override = Some(args[i].trim().to_ascii_lowercase());
            }
            "--appendonly" if i + 1 < args.len() => {
                i += 1;
                let v = args[i].trim().to_ascii_lowercase();
                appendonly_override = Some(v != "no" && v != "false" && v != "0" && v != "off");
            }
            "--appendfsync" if i + 1 < args.len() => {
                i += 1;
                appendfsync_override = Some(match args[i].trim().to_ascii_lowercase().as_str() {
                    "always" => AofSyncMode::Always,
                    "no" => AofSyncMode::No,
                    _ => AofSyncMode::EverySec,
                });
            }
            "--dir" | "--data-dir" if i + 1 < args.len() => {
                i += 1;
                data_dir_override = Some(args[i].clone());
            }
            "--requirepass" if i + 1 < args.len() => {
                i += 1;
                requirepass_override = Some(args[i].clone());
            }
            "--maxmemory" if i + 1 < args.len() => {
                i += 1;
                maxmemory_override = parse_memory_limit(&args[i]);
            }
            "--maxmemory-policy" if i + 1 < args.len() => {
                i += 1;
                policy_override = Some(parse_eviction_policy(&args[i]));
            }
            "--tls-cert" if i + 1 < args.len() => {
                i += 1;
                tls_cert_override = Some(args[i].clone());
            }
            "--tls-key" if i + 1 < args.len() => {
                i += 1;
                tls_key_override = Some(args[i].clone());
            }
            "--tls-ca" if i + 1 < args.len() => {
                i += 1;
                tls_ca_override = Some(args[i].clone());
            }
            _ => {}
        }
        i += 1;
    }

    let mut bind_addr = bind_override.unwrap_or_else(resolve_bind_addr);
    if !bind_addr.contains(':') {
        bind_addr = format!("{bind_addr}:{}", port_override.unwrap_or(network::DEFAULT_PORT));
    } else if let Some(p) = port_override {
        let host = bind_addr.rsplit_once(':').map(|(h, _)| h).unwrap_or("0.0.0.0");
        bind_addr = format!("{host}:{p}");
    }

    let mut config = ServerRuntimeConfig::from_env(&bind_addr);
    if let Some(eng) = io_engine_override {
        config.io_engine = eng;
    }
    if let Some(sb) = studio_bind_override {
        config.studio_addr = sb;
    }
    if let Some(dir) = data_dir_override {
        let _ = std::fs::create_dir_all(&dir);
        let dir_clean = dir.trim_end_matches('/');
        config.aof_path = format!("{dir_clean}/veldis.aof");
        config.snapshot_path = format!("{dir_clean}/veldis.vdb");
    }
    if let Some(ao) = appendonly_override {
        config.aof_enabled = ao;
        if !ao {
            config.aof_sync_mode = AofSyncMode::No;
        }
    }
    if let Some(fsync) = appendfsync_override {
        config.aof_sync_mode = fsync;
    }
    if let Some(mm) = maxmemory_override {
        config.max_memory_bytes = mm;
    }
    if let Some(pol) = policy_override {
        config.eviction_policy = pol;
    }
    if let (Some(cert), Some(key)) = (tls_cert_override, tls_key_override) {
        config.tls_config = Some(security::load_tls_config_from_files(
            &cert,
            &key,
            tls_ca_override.as_deref(),
        )?);
    }

    let ctx = ServerContext::new(config)?;
    if let Some(pass) = requirepass_override {
        if !pass.is_empty() {
            ctx.acl.set_user(
                "default",
                Some(&pass),
                security::acl::CAT_READ
                    | security::acl::CAT_WRITE
                    | security::acl::CAT_ADMIN
                    | security::acl::CAT_CONNECTION
                    | security::acl::CAT_DANGEROUS,
            );
        }
    }

    if !ctx.acl.is_auth_required() {
        eprintln!(
            "[SECURITY NOTICE] Running without authentication (set VELDIS_REQUIRE_PASS or --requirepass in production)."
        );
    }

    if studio_enabled {
        let _studio_handle = studio_api::spawn_studio_http_server_with_context(
            &ctx.config.studio_addr,
            ctx.clone(),
        );
    }

    network::run_server_with_context(ctx)
}

fn resolve_bind_addr() -> String {
    if let Ok(addr) = std::env::var("VELDIS_BIND_ADDR") {
        if !addr.is_empty() {
            return addr;
        }
    }

    if let Ok(port_str) = std::env::var("VELDIS_PORT") {
        if let Ok(port) = port_str.parse::<u16>() {
            return format!("0.0.0.0:{port}");
        }
    }

    let args: Vec<String> = std::env::args().collect();
    if args.len() > 1 && !args[1].starts_with('-') {
        let arg = &args[1];
        if arg.contains(':') {
            return arg.clone();
        }
        if let Ok(port) = arg.parse::<u16>() {
            return format!("0.0.0.0:{port}");
        }
    }

    network::DEFAULT_BIND_ADDR.to_string()
}
