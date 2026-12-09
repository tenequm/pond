//! The storage substrate (spec.md#substrate): pond's one seam to Lance,
//! generic over consumers.

use crate::{
    RetryPolicy,
    config::{self, CredsSet},
    handlers::NamespaceIdent,
    sessions::{self},
};
use anyhow::{Context, Result, anyhow, bail};
use lance::Dataset;
use lance::dataset::builder::DatasetBuilder;
use lance::dataset::index::DatasetIndexRemapperOptions;
use lance::dataset::optimize::{
    CompactionMode, CompactionOptions, CompactionTask, TaskData, commit_compaction, plan_compaction,
};
pub use lance::dataset::write::merge_insert::MergeStats;
use lance::dataset::write::merge_insert::SourceDedupeBehavior;
use lance::dataset::{InsertBuilder, MergeInsertBuilder, WhenMatched, WhenNotMatched, WriteMode};
pub use lance::dataset::{WriteParams, WriteStats};
use lance::deps::arrow_array::{Array, RecordBatch, RecordBatchIterator, StringArray};
use lance::deps::datafusion::physical_plan::SendableRecordBatchStream;
use lance::index::DatasetIndexExt;
use lance::index::DatasetIndexInternalExt;
use lance::index::vector::VectorIndexParams;
use lance::session::Session;
use lance::table::format::IndexMetadata;
use lance_index::IndexType;
use lance_index::metrics::NoOpMetricsCollector;
use lance_index::optimize::OptimizeOptions;
use lance_index::scalar::{BuiltinIndexType, InvertedIndexParams, ScalarIndexParams};
use lance_index::vector::ivf::IvfBuildParams;
use lance_index::vector::sq::builder::SQBuildParams;
use lance_io::object_store::{
    ChainedWrappingObjectStore, ObjectStore, ObjectStoreParams, ObjectStoreRegistry,
    StorageOptionsAccessor, WrappingObjectStore, uri_to_url,
};
use lance_linalg::distance::MetricType;
use lance_namespace::LanceNamespace;
use lance_namespace::error::{ErrorCode, NamespaceError};
use lance_namespace::models::DescribeTableRequest;
use lance_namespace_impls::ConnectBuilder;
use lance_tokenizer::TokenStream;
use roaring::RoaringBitmap;
use std::{
    collections::{BTreeMap, HashMap},
    path::PathBuf,
    sync::Arc,
    time::{Duration, Instant},
};
use tokio::sync::{Mutex, OnceCell};
use tokio_stream::StreamExt;
use url::Url;
/// Embedded-row count at which pond builds the IVF_SQ vector index on
/// `messages.vector` (spec.md#search). Below it, vector search runs a
/// brute-force flat scan - exact and fast at small and medium scale, and
/// IVF_SQ cannot train well on fewer vectors anyway.
pub const VECTOR_INDEX_ACTIVATION_ROWS: usize = 100_000;

/// Segment count at which an incremental index fold consolidates instead of
/// appending. Each `optimize_indices(append)` writes a new same-name segment
/// (lance `num_indices_to_merge=0`), and every vector/FTS query reads the
/// probed partition or token postings from *every* segment - so unbounded
/// delta growth multiplies per-query object-store round-trips. At this many
/// segments pond folds with `merge` to collapse them back into one.
pub const DELTA_MERGE_THRESHOLD: usize = 4;

// ---------------------------------------------------------------------------
// Storage addresses (spec.md#storage-url-grammar)
// ---------------------------------------------------------------------------

/// A parsed pond storage address. The fat-URL grammar
/// (`s3+https://host/bucket/prefix`) folds the endpoint into the address so
/// it can never desync from the bucket (the litestream out-of-band-endpoint
/// failure class); parsing splits it back into the URL Lance opens plus the
/// `object_store` options the endpoint implies.
#[derive(Debug, Clone, PartialEq)]
pub struct StorageUrl {
    /// The address as written, canonicalized (scheme/host lowercased by
    /// `url`, default port stripped, recognized query params removed). Scope
    /// matching (spec.md#creds-scope-match) and display use this form.
    canonical: Url,
    /// The URL handed to Lance.
    lance: Url,
    /// Options implied by the scheme - lowest precedence in assembly.
    scheme_options: Vec<(&'static str, String)>,
    /// Recognized `?key=value` params - highest precedence.
    query_options: Vec<(&'static str, String)>,
    /// `?creds=<name>`: explicit set binding, beats scope matching.
    creds_pointer: Option<String>,
    /// Endpoint pieces for the `s3+` schemes. The final endpoint URL depends
    /// on the resolved `virtual_hosted_style_request` value (object_store
    /// wants the bucket inside the endpoint host under virtual-hosted
    /// addressing), so it is assembled at resolve time, not parse time.
    endpoint: Option<S3Endpoint>,
}

#[derive(Debug, Clone, PartialEq)]
struct S3Endpoint {
    scheme: &'static str,
    /// host[:port]
    authority: String,
    bucket: String,
}

/// Query params pond recognizes (and strips before the URL reaches Lance).
/// Anything else is a hard error - a typoed param must not silently reach
/// the object store as part of the path.
const RECOGNIZED_QUERY_PARAMS: [&str; 3] = ["creds", "region", "virtual_hosted_style_request"];

/// Refused at the seam rather than left to fail deep inside Lance:
/// `object_store::Path::from_absolute_path` drops the UNC host
/// ([arrow-rs-object-store#715](https://github.com/apache/arrow-rs-object-store/issues/715))
/// and Lance fails end to end on shares
/// ([lance#6616](https://github.com/lance-format/lance/issues/6616)), so an
/// ungated network store opens somewhere else entirely. Lift when both land.
fn network_store_rejected(input: &str) -> anyhow::Error {
    anyhow!(
        "storage path {input:?} is a Windows network path; the storage stack drops the host, so \
         the store would silently open elsewhere. Use a path on a local drive, or a remote scheme \
         (s3://, s3+https://, gs://, az://). Mapped network drives have the same fault and cannot \
         be detected here."
    )
}

impl StorageUrl {
    /// Parse a storage address (spec.md#storage-url-grammar): bare/`~` paths,
    /// `file://`, `s3://`, `s3+https://` / `s3+http://`, `gs://`, `az://`,
    /// and the test-only `memory://` / `shared-memory://`.
    pub fn parse(input: &str) -> Result<Self> {
        let trimmed = input.trim();
        if trimmed.is_empty() {
            bail!("storage path is empty");
        }
        // Bare paths, `~/...`, and `file://` go through Lance's own
        // `uri_to_url` so pond accepts exactly what Lance accepts.
        if !trimmed.contains("://") || trimmed.starts_with("file://") {
            // Before Lance sees it. Order matters: an extended-length prefix
            // can wrap either a share or a local drive, and only the first is
            // a network path.
            if trimmed
                .get(..8)
                .is_some_and(|prefix| prefix.eq_ignore_ascii_case(r"\\?\UNC\"))
            {
                return Err(network_store_rejected(trimmed));
            }
            if trimmed.starts_with(r"\\?\") {
                bail!(
                    "storage path {trimmed:?} uses the extended-length `\\\\?\\` prefix, which \
                     pond does not accept: it is not understood consistently below pond, and it \
                     leaks into every path handed to another program. Use the ordinary form \
                     (`C:\\srv\\pond`)."
                );
            }
            // `\\host\share` and `//host/share` are both UNC on Windows.
            if trimmed.starts_with(r"\\") || (cfg!(windows) && trimmed.starts_with("//")) {
                return Err(network_store_rejected(trimmed));
            }
            let url =
                uri_to_url(trimmed).with_context(|| format!("invalid storage path {trimmed:?}"))?;
            // A `file://` URL with a host is the URL spelling of the same UNC
            // path, on every platform - except `localhost`, which RFC 8089
            // defines as equivalent to an empty host.
            if url
                .host_str()
                .is_some_and(|host| !host.is_empty() && !host.eq_ignore_ascii_case("localhost"))
            {
                return Err(network_store_rejected(trimmed));
            }
            // Bare paths percent-encode `?` (a legal filename character), so
            // only an explicit `file://...?x=y` parses a query here. No local
            // scheme takes one; reject like the remote schemes do instead of
            // silently carrying it into the path Lance opens.
            if url.query().is_some() {
                bail!("storage URL {trimmed:?} carries query params; local URLs take none");
            }
            return Ok(Self::plain(url));
        }
        let url =
            Url::parse(trimmed).with_context(|| format!("invalid storage URL {trimmed:?}"))?;
        // RFC 3986 deprecates userinfo; argv/history/ps/logs leak it. Never.
        if !url.username().is_empty() || url.password().is_some() {
            bail!(
                "storage URL {trimmed:?} embeds credentials; put them in [creds.*] (or POND_CREDS_*) instead"
            );
        }
        match url.scheme() {
            "memory" | "shared-memory" => {
                if url.query().is_some() {
                    bail!(
                        "storage URL {trimmed:?} carries query params; {}:// URLs take none",
                        url.scheme(),
                    );
                }
                Ok(Self::plain(url))
            }
            "s3" | "gs" => {
                let (canonical, query_options, creds_pointer) = strip_query(url)?;
                let mut lance = canonical.clone();
                lance.set_query(None);
                Ok(Self {
                    canonical,
                    lance,
                    scheme_options: Vec::new(),
                    query_options,
                    creds_pointer,
                    endpoint: None,
                })
            }
            "s3+https" | "s3+http" => {
                let (mut canonical, query_options, creds_pointer) = strip_query(url)?;
                let tls = canonical.scheme() == "s3+https";
                // `url` treats non-special schemes' default ports as
                // explicit; strip them so scope matching can't split on
                // `:443` vs nothing.
                if canonical.port() == Some(if tls { 443 } else { 80 }) {
                    let _ = canonical.set_port(None);
                }
                let host = canonical
                    .host_str()
                    .ok_or_else(|| anyhow!("storage URL {trimmed:?} has no endpoint host"))?;
                let endpoint_authority = match canonical.port() {
                    Some(port) => format!("{host}:{port}"),
                    None => host.to_owned(),
                };
                let mut segments = canonical.path().trim_start_matches('/').splitn(2, '/');
                let bucket = segments.next().unwrap_or_default().to_owned();
                let prefix = segments.next().unwrap_or_default().to_owned();
                if bucket.is_empty() {
                    bail!(
                        "storage URL {trimmed:?} is missing the bucket: the form is {}://host/bucket/prefix",
                        canonical.scheme(),
                    );
                }
                let lance = Url::parse(&format!("s3://{bucket}/{prefix}")).with_context(|| {
                    format!("storage URL {trimmed:?}: bucket/prefix do not form a valid s3:// URL")
                })?;
                let scheme = if tls { "https" } else { "http" };
                // Virtual-hosted is the Hetzner / R2 / B2 default, but an IP
                // host can't carry a bucket subdomain (`bucket.127.0.0.1`
                // does not resolve), so MinIO-style IP endpoints flip to
                // path-style. Override either way via the creds-set field or
                // `?virtual_hosted_style_request=`. Note: `url` keeps IPv4
                // hosts as `Host::Domain` on non-special schemes, hence the
                // explicit IpAddr parse; IPv6 brackets still need the Host
                // match.
                let virtual_hosted = host.parse::<std::net::IpAddr>().is_err()
                    && !matches!(canonical.host(), Some(url::Host::Ipv6(_)));
                let scheme_options = vec![
                    ("allow_http", (!tls).to_string()),
                    ("virtual_hosted_style_request", virtual_hosted.to_string()),
                    // S3-compatible stores ignore the SigV4 region, so a
                    // deterministic default (the DuckDB / litestream
                    // convention) beats Lance's env-chain fallback, where a
                    // stray AWS_REGION changes behavior. Real AWS (`s3://`,
                    // no endpoint) auto-resolves the bucket region inside
                    // Lance instead. Override: creds-set field or ?region=.
                    ("region", "us-east-1".to_owned()),
                ];
                Ok(Self {
                    canonical,
                    lance,
                    scheme_options,
                    query_options,
                    creds_pointer,
                    endpoint: Some(S3Endpoint {
                        scheme,
                        authority: endpoint_authority,
                        bucket,
                    }),
                })
            }
            "az" => {
                let (canonical, query_options, creds_pointer) = strip_query(url)?;
                let account = canonical
                    .host_str()
                    .ok_or_else(|| anyhow!("storage URL {trimmed:?} has no account: the form is az://account/container/prefix"))?
                    .to_owned();
                let mut segments = canonical.path().trim_start_matches('/').splitn(2, '/');
                let container = segments.next().unwrap_or_default();
                if container.is_empty() {
                    bail!(
                        "storage URL {trimmed:?} is missing the container: the form is az://account/container/prefix"
                    );
                }
                let prefix = segments.next().unwrap_or_default();
                let lance = Url::parse(&format!("az://{container}/{prefix}"))
                    .with_context(|| format!("storage URL {trimmed:?}: container/prefix do not form a valid az:// URL"))?;
                Ok(Self {
                    canonical,
                    lance,
                    scheme_options: vec![("account_name", account)],
                    query_options,
                    creds_pointer,
                    endpoint: None,
                })
            }
            other => bail!(
                "storage URL scheme {other:?} not recognized; use a local path, s3://, s3+https://, s3+http://, gs://, or az://"
            ),
        }
    }

    /// A scheme with no creds machinery: canonical == lance, no options.
    fn plain(url: Url) -> Self {
        Self {
            canonical: url.clone(),
            lance: url,
            scheme_options: Vec::new(),
            query_options: Vec::new(),
            creds_pointer: None,
            endpoint: None,
        }
    }

    /// The URL Lance opens (endpoint folded into options, not the URL).
    pub fn lance_url(&self) -> &Url {
        &self.lance
    }

    /// The canonical as-written address - what scope matching compares
    /// against and what display surfaces show (it carries the endpoint).
    pub fn canonical(&self) -> &Url {
        &self.canonical
    }

    /// Resolved address for a child pond process, including explicit credential and endpoint options.
    pub fn connection_url(&self) -> Url {
        let mut url = self.canonical.clone();
        if !self.query_options.is_empty() || self.creds_pointer.is_some() {
            let mut query = url.query_pairs_mut();
            query.extend_pairs(&self.query_options);
            if let Some(name) = &self.creds_pointer {
                query.append_pair("creds", name);
            }
        }
        url
    }

    pub fn is_local(&self) -> bool {
        config::is_local(&self.canonical)
    }

    /// Render for human output: local URLs as plain paths, remote verbatim.
    pub fn display(&self) -> String {
        config::display(&self.canonical)
    }

    /// Whether this scheme authenticates at all. `file`, `memory`, and
    /// `shared-memory` take no credentials; resolution skips them entirely.
    fn takes_credentials(&self) -> bool {
        !matches!(
            self.canonical.scheme(),
            "file" | "file+uring" | "memory" | "shared-memory"
        )
    }

    /// Resolve this address against the configured creds sets
    /// (spec.md#creds-scope-match): `?creds=` pointer > longest scoped
    /// prefix match > the scope-less catch-all > none (object_store's
    /// ambient SDK chain). Option assembly, later wins: scheme-derived ->
    /// matched set (non-secret fields + `extra`, then materialized secrets)
    /// -> URL query params.
    pub fn resolve(&self, creds: &BTreeMap<String, CredsSet>) -> Result<ResolvedStorage> {
        if !self.takes_credentials() {
            return Ok(ResolvedStorage {
                storage: self.clone(),
                options: HashMap::new(),
                binding: CredsBinding::NotApplicable,
            });
        }
        let matched: Option<(&String, &CredsSet, BindVia)> = match &self.creds_pointer {
            Some(name) => {
                let set = creds.get(name).ok_or_else(|| {
                    anyhow!(
                        "URL names ?creds={name} but no [creds.{name}] set is configured; define it or drop the pointer"
                    )
                })?;
                Some((name, set, BindVia::Pointer))
            }
            None => {
                let mut best: Option<(&String, &CredsSet, String)> = None;
                for (name, set) in creds {
                    let Some(scope) = &set.scope else { continue };
                    let scope_url = parse_scope(scope).with_context(|| {
                        format!("[creds.{name}] scope {scope:?} is not a valid URL prefix")
                    })?;
                    if scope_matches(&scope_url, &self.canonical)
                        && best
                            .as_ref()
                            .is_none_or(|(_, _, len)| scope_url.as_str().len() > len.len())
                    {
                        best = Some((name, set, scope_url.as_str().to_owned()));
                    }
                }
                match best {
                    Some((name, set, _)) => Some((name, set, BindVia::Scope)),
                    None => creds
                        .iter()
                        .find(|(_, set)| set.scope.is_none())
                        .map(|(name, set)| (name, set, BindVia::CatchAll)),
                }
            }
        };
        let mut options: HashMap<String, String> = self
            .scheme_options
            .iter()
            .map(|(key, value)| ((*key).to_owned(), value.clone()))
            .collect();
        let binding = match matched {
            None => CredsBinding::Ambient,
            Some((name, set, via)) => {
                if let Some(region) = &set.region {
                    options.insert("region".to_owned(), region.clone());
                }
                if let Some(virtual_hosted) = set.virtual_hosted_style_request {
                    options.insert(
                        "virtual_hosted_style_request".to_owned(),
                        virtual_hosted.to_string(),
                    );
                }
                for (key, value) in &set.extra {
                    options.insert(key.clone(), value.clone());
                }
                if let Some(value) = materialize_secret(
                    name,
                    "access_key_id",
                    set.access_key_id.as_deref(),
                    set.access_key_id_file.as_deref(),
                    None,
                )? {
                    options.insert("access_key_id".to_owned(), value);
                }
                if let Some(value) = materialize_secret(
                    name,
                    "secret_access_key",
                    set.secret_access_key.as_deref(),
                    set.secret_access_key_file.as_deref(),
                    set.secret_access_key_command.as_deref(),
                )? {
                    options.insert("secret_access_key".to_owned(), value);
                }
                CredsBinding::Set {
                    name: name.clone(),
                    via,
                }
            }
        };
        for (key, value) in &self.query_options {
            options.insert((*key).to_owned(), value.clone());
        }
        // The endpoint is assembled last: under virtual-hosted addressing
        // object_store expects the bucket inside the endpoint host, so the
        // URL depends on the final virtual_hosted_style_request value. An
        // explicit endpoint in `extra` wins (the escape hatch).
        if let Some(endpoint) = &self.endpoint
            && !options.keys().any(|key| {
                key.eq_ignore_ascii_case("endpoint") || key.eq_ignore_ascii_case("aws_endpoint")
            })
        {
            let virtual_hosted = options
                .get("virtual_hosted_style_request")
                .is_some_and(|value| value == "true");
            let url = if virtual_hosted {
                format!(
                    "{}://{}.{}",
                    endpoint.scheme, endpoint.bucket, endpoint.authority
                )
            } else {
                format!("{}://{}", endpoint.scheme, endpoint.authority)
            };
            options.insert("endpoint".to_owned(), url);
        }
        Ok(ResolvedStorage {
            storage: self.clone(),
            options,
            binding,
        })
    }
}

/// (canonical URL, recognized query options, `?creds=` pointer).
type StrippedQuery = (Url, Vec<(&'static str, String)>, Option<String>);

/// Pull recognized query params off the URL; reject unrecognized ones.
fn strip_query(url: Url) -> Result<StrippedQuery> {
    let mut query_options = Vec::new();
    let mut creds_pointer = None;
    for (key, value) in url.query_pairs() {
        match RECOGNIZED_QUERY_PARAMS
            .iter()
            .find(|known| **known == key.as_ref())
        {
            Some(&"creds") => creds_pointer = Some(value.into_owned()),
            Some(known) => query_options.push((*known, value.into_owned())),
            None => bail!(
                "storage URL query param {key:?} not recognized (known: {})",
                RECOGNIZED_QUERY_PARAMS.join(", "),
            ),
        }
    }
    let mut canonical = url;
    canonical.set_query(None);
    Ok((canonical, query_options, creds_pointer))
}

/// Parse a `[creds.*] scope` URL prefix into the same canonical form
/// `StorageUrl::parse` produces, so comparison is exact.
pub(crate) fn parse_scope(scope: &str) -> Result<Url> {
    let mut url = Url::parse(scope.trim())?;
    if !url.username().is_empty() || url.password().is_some() {
        bail!("scope embeds credentials");
    }
    if url.query().is_some() {
        bail!("scope carries query params; scopes are plain URL prefixes");
    }
    match (url.scheme(), url.port()) {
        ("s3+https", Some(443)) | ("s3+http", Some(80)) => {
            let _ = url.set_port(None);
        }
        _ => {}
    }
    Ok(url)
}

/// spec.md#creds-scope-match: scheme, host, and port equal; path matches at
/// `/` segment boundaries only (`.../pond` does not match `.../pond-2`). No
/// cross-scheme normalization: a `s3+https://host/bucket/` scope does not
/// match a `s3://bucket/` URL.
fn scope_matches(scope: &Url, address: &Url) -> bool {
    if scope.scheme() != address.scheme()
        || scope.host_str() != address.host_str()
        || scope.port() != address.port()
    {
        return false;
    }
    let scope_path = scope.path().trim_end_matches('/');
    let address_path = address.path().trim_end_matches('/');
    address_path == scope_path
        || address_path
            .strip_prefix(scope_path)
            .is_some_and(|rest| rest.starts_with('/'))
}

/// How a creds set got bound to a URL - surfaced in binding lines so a wrong
/// match is visible before any auth error.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BindVia {
    /// `?creds=<name>` pointer on the URL.
    Pointer,
    /// Longest-prefix `scope` match.
    Scope,
    /// The scope-less catch-all set.
    CatchAll,
}

#[derive(Debug, Clone, PartialEq)]
pub enum CredsBinding {
    /// A `[creds.<name>]` set bound to this URL.
    Set { name: String, via: BindVia },
    /// No set matched; object_store's ambient SDK chain applies (AWS_* env,
    /// shared credentials file, IMDS/container metadata). A documented
    /// invariant, not an accident - instance profiles and OIDC work with
    /// zero pond config.
    Ambient,
    /// Local / in-memory scheme; credentials don't apply.
    NotApplicable,
}

impl CredsBinding {
    /// One-line human rendering for binding lines and `pond config show`.
    pub fn describe(&self) -> String {
        match self {
            Self::Set { name, via } => {
                let via = match via {
                    BindVia::Pointer => "?creds",
                    BindVia::Scope => "scope match",
                    BindVia::CatchAll => "catch-all",
                };
                format!("creds {name} ({via})")
            }
            Self::Ambient => "ambient chain".to_owned(),
            Self::NotApplicable => "local (no credentials)".to_owned(),
        }
    }
}

/// A storage address with its options assembled and secrets materialized -
/// everything `Store::open_with_options` needs, plus the binding for
/// display.
#[derive(Debug, Clone)]
pub struct ResolvedStorage {
    storage: StorageUrl,
    pub options: HashMap<String, String>,
    pub binding: CredsBinding,
}

impl ResolvedStorage {
    pub fn lance_url(&self) -> &Url {
        self.storage.lance_url()
    }

    pub fn display(&self) -> String {
        self.storage.display()
    }
}

/// Names of defined creds sets that bound to none of this invocation's URLs
/// (spec.md#creds-scope-match: misbinding must never be silent). Empty when
/// the invocation touched no credential-taking URL - a local-only command
/// must not nag about sets kept for remote work.
pub fn unmatched_creds_sets<'c>(
    resolved: &[&ResolvedStorage],
    creds: &'c BTreeMap<String, CredsSet>,
) -> Vec<&'c str> {
    if resolved
        .iter()
        .all(|entry| matches!(entry.binding, CredsBinding::NotApplicable))
    {
        return Vec::new();
    }
    creds
        .keys()
        .filter(|name| {
            !resolved.iter().any(|entry| {
                matches!(&entry.binding, CredsBinding::Set { name: bound, .. } if bound == *name)
            })
        })
        .map(String::as_str)
        .collect()
}

/// Materialize one logical secret from its inline / `_file` / `_command`
/// variant (validation guarantees at most one is set).
fn materialize_secret(
    set: &str,
    field: &str,
    inline: Option<&str>,
    file: Option<&std::path::Path>,
    command: Option<&str>,
) -> Result<Option<String>> {
    if let Some(value) = inline {
        return Ok(Some(value.to_owned()));
    }
    if let Some(path) = file {
        let text = std::fs::read_to_string(path).with_context(|| {
            format!(
                "[creds.{set}] {field}_file: failed to read {}",
                path.display()
            )
        })?;
        return Ok(Some(strip_one_newline(text)));
    }
    if let Some(command) = command {
        return Ok(Some(run_secret_command(set, field, command)?));
    }
    Ok(None)
}

/// Run a `*_command` secret source. Output is cached per command text per
/// process, so N URLs resolving through one set cost one subprocess.
fn run_secret_command(set: &str, field: &str, command: &str) -> Result<String> {
    static CACHE: std::sync::OnceLock<std::sync::Mutex<HashMap<String, String>>> =
        std::sync::OnceLock::new();
    let cache = CACHE.get_or_init(Default::default);
    if let Some(hit) = cache
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .get(command)
    {
        return Ok(hit.clone());
    }
    // On Windows, pass the command string verbatim with `raw_arg` so cmd.exe
    // receives it without MSVCRT-style re-quoting (`arg` would quote/escape the
    // string, and cmd does not parse that escaping scheme). `COMSPEC` is the
    // canonical way to locate cmd.exe; `sh -c` handles all other platforms.
    #[cfg(windows)]
    let output = {
        use std::os::windows::process::CommandExt as _;
        let shell = std::env::var_os("COMSPEC").unwrap_or_else(|| "cmd".into());
        std::process::Command::new(shell)
            .raw_arg(format!("/C {command}"))
            .output()
            .with_context(|| format!("[creds.{set}] {field}_command failed to spawn: {command}"))?
    };
    #[cfg(not(windows))]
    let output = std::process::Command::new("sh")
        .args(["-c", command])
        .output()
        .with_context(|| format!("[creds.{set}] {field}_command failed to spawn: {command}"))?;
    if !output.status.success() {
        bail!(
            "[creds.{set}] {field}_command exited {}: {command}\n{}",
            output.status,
            String::from_utf8_lossy(&output.stderr).trim_end(),
        );
    }
    let value = strip_one_newline(
        String::from_utf8(output.stdout)
            .with_context(|| format!("[creds.{set}] {field}_command output is not UTF-8"))?,
    );
    cache
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .insert(command.to_owned(), value.clone());
    Ok(value)
}

/// Strip exactly one trailing newline (the one `echo` / `op read` append);
/// anything beyond that is part of the secret.
fn strip_one_newline(mut text: String) -> String {
    if text.ends_with('\n') {
        text.pop();
        if text.ends_with('\r') {
            text.pop();
        }
    }
    text
}

/// `pond storage check` failure classes, each with a documented exit code at
/// the CLI so cron and CI can branch on them (a missing conditional put and a
/// rejected create-only copy share one: each is a write primitive Lance needs
/// from the backend). Display carries only the fix-naming lead; the
/// underlying error is exposed separately through
/// [`CheckFailure::concise_cause`] so surfaces stay one readable line
/// instead of trailing the upstream chain (Lance flattens its inner errors
/// into each level's Display, so the raw chain prints the same failure
/// several times over).
#[derive(Debug, thiserror::Error)]
pub enum CheckFailure {
    #[error(
        "authentication failed and no creds set matched this URL; add one with `pond creds add` (or set POND_CREDS_*), or provide ambient AWS_* credentials"
    )]
    NoCreds { source: anyhow::Error },
    #[error("authentication failed using creds set {set:?}; check its keys and scope")]
    Auth { set: String, source: anyhow::Error },
    #[error(
        "backend does not enforce conditional writes (If-None-Match); concurrent pond writers would corrupt each other - {detail}"
    )]
    OccUnsupported { detail: String },
    #[error("{lead}")]
    CopyRejected {
        lead: &'static str,
        source: anyhow::Error,
    },
    #[error("storage probe failed")]
    Io { source: anyhow::Error },
}

impl CheckFailure {
    /// The root cause, condensed to one operator-readable line: the deepest
    /// error in the chain with upstream noise stripped - Lance's bug-report
    /// boilerplate, internal `<WORKSPACE>` source locations, and the repeated
    /// wrapper text that follows them. `None` for `OccUnsupported`, whose
    /// `detail` is already curated into its Display.
    pub fn concise_cause(&self) -> Option<String> {
        let source = match self {
            Self::NoCreds { source }
            | Self::Auth { source, .. }
            | Self::CopyRejected { source, .. }
            | Self::Io { source } => source,
            Self::OccUnsupported { .. } => return None,
        };
        Some(condense_error_chain(source))
    }
}

/// One-line root cause for a probe error. Takes the deepest chain entry
/// (each outer Lance/object_store layer re-prints its inner error, so the
/// deepest is the least redundant), cuts at the first internal source
/// location (everything after it is upstream re-printing), strips Lance's
/// bug-report boilerplate, and middle-truncates - the tail is kept because
/// wrapped transport errors put the root (DNS, connect) at the end.
fn condense_error_chain(error: &anyhow::Error) -> String {
    let mut text = error
        .chain()
        .last()
        .map(ToString::to_string)
        .unwrap_or_else(|| format!("{error:#}"));
    if let Some(pos) = text.find(", <WORKSPACE>") {
        text.truncate(pos);
    }
    text = text.replace(
        "Encountered internal error. Please file a bug report at https://github.com/lance-format/lance/issues. ",
        "",
    );
    let line = text.split_whitespace().collect::<Vec<_>>().join(" ");
    const HEAD: usize = 120;
    const TAIL: usize = 120;
    let chars: Vec<char> = line.chars().collect();
    if chars.len() > HEAD + TAIL + 5 {
        let head: String = chars[..HEAD].iter().collect();
        let tail: String = chars[chars.len() - TAIL..].iter().collect();
        format!("{head} ... {tail}")
    } else {
        line
    }
}

/// An advisory a passing [`storage_check`] reports without failing.
#[derive(Debug, PartialEq, Eq)]
pub enum CheckNote {
    /// A create-only copy overwrote an existing key: the backend enforces
    /// `If-None-Match` on PUT but not on copies (Hetzner). Lance 14+ publishes
    /// its namespace table-creation markers through that copy on S3, so two
    /// hosts creating the same table at once are not refused there; commits
    /// go through the conditional put and are unaffected.
    CopyOverwritesExisting,
    /// The backend rejects Lance's default create-only copy, so pond creates
    /// tables there with [`PLAIN_CONDITIONAL_COPY`] instead.
    PlainCopyFallback,
}

impl std::fmt::Display for CheckNote {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::CopyOverwritesExisting => f.write_str(
                "this backend ignores If-None-Match on copies, so Lance's table-creation \
                 markers are not atomic here - create a new store from one host at a time; \
                 commits are unaffected",
            ),
            Self::PlainCopyFallback => f.write_str(
                "this backend rejects the multipart copy Lance creates tables with by default, \
                 so pond creates tables here with a plain conditional copy",
            ),
        }
    }
}

/// Probe a resolved storage destination end-to-end (spec.md#substrate): a
/// conditional `PutMode::Create` pair proving the `If-None-Match` -> 412 OCC
/// primitive Lance's commit handler relies on, read-back, a create-only copy
/// pair with the plain-copy fallback table creation uses (a copy the backend
/// refuses fails the check; the fallback and an overwriting copy are
/// [`CheckNote`] advisories), then delete of the synthetic keys.
pub async fn storage_check(
    resolved: &ResolvedStorage,
) -> std::result::Result<Vec<CheckNote>, CheckFailure> {
    use object_store::{Error as OsError, ObjectStoreExt, PutMode, PutOptions, PutPayload};

    let classify =
        |error: OsError, step: &str| classify_check_error(error, &resolved.binding, step);

    let probe_uri = config_check_uri(resolved.lance_url());
    // Probe with the options a real open uses, defaults included.
    let mut options = resolved.options.clone();
    if config::local_path(resolved.lance_url()).is_none() {
        apply_remote_storage_defaults(&mut options);
    }
    let params = static_store_params(&options);
    let registry = Arc::new(ObjectStoreRegistry::default());
    let (store, path) = ObjectStore::from_uri_and_params(registry, &probe_uri, &params)
        .await
        .map_err(|error| CheckFailure::Io {
            source: anyhow!(error).context(format!("failed to open object store for {probe_uri}")),
        })?;

    let body: &[u8] = b"pond storage check";
    let create = PutOptions::from(PutMode::Create);
    store
        .inner
        .put_opts(&path, PutPayload::from_static(body), create.clone())
        .await
        .map_err(|error| classify(error, "initial conditional put"))?;
    // The probe key exists from here on: run the remaining steps, then
    // best-effort delete it whatever they returned - a failed probe must
    // not leave litter behind.
    let outcome = async {
        // The second create MUST lose: this is the `If-None-Match: *` -> 412
        // primitive multi-writer OCC stands on. A backend that lets it
        // through (or rejects the header) silently overwrites concurrent
        // commits.
        match store
            .inner
            .put_opts(&path, PutPayload::from_static(body), create)
            .await
        {
            Err(OsError::AlreadyExists { .. }) => {}
            Ok(_) => {
                return Err(CheckFailure::OccUnsupported {
                    detail: "a second create over an existing key succeeded".to_owned(),
                });
            }
            Err(OsError::NotImplemented { .. }) => {
                return Err(CheckFailure::OccUnsupported {
                    detail: "the backend rejects conditional puts as unimplemented".to_owned(),
                });
            }
            Err(error) => return Err(classify(error, "conditional-put probe")),
        }
        let read_back = store
            .inner
            .get(&path)
            .await
            .map_err(|error| classify(error, "read-back"))?
            .bytes()
            .await
            .map_err(|error| classify(error, "read-back body"))?;
        if read_back.as_ref() != body {
            return Err(CheckFailure::Io {
                source: anyhow!("read-back returned different bytes than written"),
            });
        }
        // Lance creates every table's namespace marker through this copy.
        let (mut first_copy, mut copy_overwrites) = probe_copy(&store, &path).await;
        let pond_picks_mode = copy_mode_is_ours(resolved.lance_url(), &options);
        let (mut plain_tried, mut plain_copy) = (false, false);
        if copy_rejected(&first_copy) && pond_picks_mode {
            // The fallback that table creation takes (`plain_copy_namespace`).
            let registry = Arc::new(ObjectStoreRegistry::default());
            let plain_params = static_store_params(&with_plain_copy(&options));
            if let Ok((plain_store, _)) =
                ObjectStore::from_uri_and_params(registry, &probe_uri, &plain_params).await
            {
                (first_copy, copy_overwrites) = probe_copy(&plain_store, &path).await;
                plain_tried = true;
                plain_copy = first_copy.is_ok();
            }
        }
        let rejected = copy_rejected(&first_copy);
        // Without a conditional copy at all, Lance's marker falls back to the
        // conditional put proven above.
        if let Err(error) = first_copy
            && !matches!(
                error,
                OsError::NotSupported { .. } | OsError::NotImplemented { .. }
            )
        {
            let lead = if plain_tried {
                "backend rejects both Lance's default create-only copy and pond's plain fallback, so no table can be created here"
            } else if resolved.lance_url().scheme() == "s3" && !pond_picks_mode {
                "backend rejects the create-only copy mode set for this store (`aws_copy_if_not_exists` in the creds set's `extra`, or in the environment); remove it to let pond pick one"
            } else {
                "backend rejects the create-only copy Lance creates tables with, so no table can be created here"
            };
            // Only a refusal is a capability verdict; a fault reports as I/O, as on the put probe.
            return Err(match classify(error, "create-only copy probe") {
                CheckFailure::Io { source } if rejected => CheckFailure::CopyRejected { lead, source },
                other => other,
            });
        }
        let mut notes = Vec::new();
        if plain_copy {
            notes.push(CheckNote::PlainCopyFallback);
        }
        if copy_overwrites {
            notes.push(CheckNote::CopyOverwritesExisting);
        }
        Ok(notes)
    }
    .await;
    let cleanup = store.inner.delete(&path).await;
    let notes = outcome?;
    cleanup.map_err(|error| classify(error, "cleanup delete"))?;
    Ok(notes)
}

/// Map an `object_store` error onto the check's failure classes: an auth
/// error is attributed to the bound creds set when one matched, and to the
/// (empty) ambient chain when none did; everything else is I/O.
fn classify_check_error(
    error: object_store::Error,
    binding: &CredsBinding,
    step: &str,
) -> CheckFailure {
    use object_store::Error as OsError;
    // Lance erases a missing-credentials failure into a `Generic` error - the
    // typed `Unauthenticated` never surfaces for an empty provider chain - so
    // also match the AWS SDK's rendered `CredentialsNotLoaded` signal. Both
    // are auth-class: attributed to the bound set, else the empty ambient chain.
    let auth_class = matches!(
        error,
        OsError::Unauthenticated { .. } | OsError::PermissionDenied { .. }
    ) || {
        let rendered = error.to_string();
        rendered.contains("CredentialsNotLoaded")
            || rendered.contains("no providers in chain provided credentials")
    };
    match (auth_class, binding) {
        (true, CredsBinding::Set { name, .. }) => CheckFailure::Auth {
            set: name.clone(),
            source: anyhow!(error).context(step.to_owned()),
        },
        (true, _) => CheckFailure::NoCreds {
            source: anyhow!(error).context(step.to_owned()),
        },
        (false, _) => CheckFailure::Io {
            source: anyhow!(error).context(step.to_owned()),
        },
    }
}

/// Per-task fragment-count backstop: tasks this wide bypass the width and
/// amplification checks once the merge can shrink the fragment count, bounding
/// manifest growth. As policy cap, 0 disables all task filtering (tests).
pub const DEFAULT_COMPACTION_FRAGMENT_CAP: usize = 64;

/// Fragments are sized by bytes, not Lance's 1M-row default: kilobyte-average
/// rows make a row target tolerate multi-GiB fragments that compaction
/// re-rewrites wholesale to absorb tiny appends (~190 GiB/day of churn).
pub const TARGET_FRAGMENT_BYTES: u64 = 256 * 1024 * 1024;

/// Ceiling = Lance's own default.
const MAX_TARGET_ROWS_PER_FRAGMENT: u64 = 1024 * 1024;

/// Keep a task only when the volume it absorbs earns the mass it merely copies,
/// on both scaled measures: the unsettled remainder must reach the settled sum
/// divided by this, and total-minus-largest must reach the largest divided by
/// this. Size-tiered amortization, O(log n) lifetime rewrites per row.
pub const COMPACTION_ABSORB_FACTOR: u64 = 4;

/// Default manifest-retention window for the safe cleanup pass. Matches
/// LanceDB's recommended OSS-operator practice (lancedb docs: performance.mdx,
/// tables/update.mdx). With `delete_unverified=false`, Lance's 7-day
/// in-progress guard still protects unverified files regardless of this value
/// (`UNVERIFIED_THRESHOLD_DAYS` in lance/dataset/cleanup.rs).
pub fn default_cleanup_older_than() -> chrono::Duration {
    // Toward Lance's 1 h floor: fewer retained manifest versions = cheaper
    // remote open (spec.md#search). The append fast-path already curbs the
    // version churn that earlier forced a wider window.
    chrono::Duration::hours(1)
}

/// `pond sync` runs every few minutes, and the per-table version-log walk costs
/// ~9 s over S3 to reclaim roughly one version, so it fires only on manifest
/// versions that are an EXACT multiple of this. That PACES cleanup, it does not
/// bound the gap (see [`cleanup_due`]); 16 left the pending set at 26 GiB on the
/// real store against a 1 h [`default_cleanup_older_than`] window, 8 halves it.
/// `pond optimize` and the one-shot `pond copy` keep interval 1, cleaning always.
pub const DEFAULT_SYNC_CLEANUP_INTERVAL: u64 = 8;

/// `pond sync` defers a scalar (BTree/bitmap) index fold until its unindexed
/// tail reaches this many rows. Lance 7.0.0 ignores `OptimizeOptions::append()`
/// for scalar indexes and rewrites the whole index file on every fold
/// (O(index size), not O(delta)), so folding on every tiny sync pays a full
/// rewrite for a handful of new rows. Batching amortizes that rewrite; the
/// deferred tail stays correct for get/count/sql (they scan it) with scan cost
/// bounded by this cap, and vector/FTS still fold every run so search recall is
/// unaffected. `pond optimize`/`pond copy` fold every run (threshold `0`).
pub const DEFAULT_SYNC_SCALAR_FOLD_ROWS: usize = 50_000;

/// Defer the FTS + vector (IVF) index fold until the unindexed tail reaches this
/// many rows; `0` folds every run. Unlike the scalar fold (deferred because Lance
/// rewrites the whole index file), FTS/vector fold via a cheap delta append - the
/// reason to batch them is the per-sync S3 round-trip + commit storm, not a
/// rewrite. Between folds the tail stays fully searchable: the retrievers drop
/// `fast_search` whenever an unindexed tail exists, so Lance index-probes the
/// folded rows and flat-scans the (threshold-bounded) tail (fts.md "Index
/// Maintenance"). The cap bounds that tail-scan cost. `pond optimize`/`pond copy`
/// fold every run (threshold `0`).
pub const DEFAULT_SYNC_INDEX_FOLD_ROWS: usize = 5_000;

/// Resolved per-call inputs to the storage-maintenance pass. Built from
/// `[maintenance]` (and any per-invocation CLI override) at the entry point;
/// threaded down to `optimize_table_compact` so the substrate never re-reads
/// `Config` itself.
#[derive(Debug, Clone, Copy)]
pub struct MaintenancePolicy {
    /// See [`DEFAULT_COMPACTION_FRAGMENT_CAP`]; `0` disables the veto.
    pub compaction_fragment_cap: usize,
    /// Manifest-retention window handed to `cleanup_old_versions`.
    pub cleanup_older_than: chrono::Duration,
    /// Run `cleanup_old_versions` for a table only when its manifest version is
    /// a multiple of this (`1` = every optimize). The frequent `pond sync` path
    /// raises it so most syncs skip the version-log walk; see
    /// [`DEFAULT_SYNC_CLEANUP_INTERVAL`].
    pub cleanup_interval: u64,
    /// Defer a scalar (BTree/bitmap) index fold until its unindexed tail reaches
    /// this many rows; `0` folds every run. The frequent `pond sync` path raises
    /// it so most syncs skip the full scalar-index rewrite Lance 7.0.0 does on
    /// every fold; see [`DEFAULT_SYNC_SCALAR_FOLD_ROWS`].
    pub scalar_fold_row_threshold: usize,
    /// Defer the FTS + vector (IVF) index fold until its unindexed tail reaches
    /// this many rows; `0` folds every run. The frequent `pond sync` path raises
    /// it so most syncs skip the per-fold S3 round-trip storm; recall stays
    /// complete because the retrievers flat-scan the deferred tail. See
    /// [`DEFAULT_SYNC_INDEX_FOLD_ROWS`].
    pub index_fold_row_threshold: usize,
}

impl MaintenancePolicy {
    /// Veto off: run every task Lance plans (the optimize tests assume this).
    pub fn always_compact() -> Self {
        Self {
            compaction_fragment_cap: 0,
            cleanup_older_than: default_cleanup_older_than(),
            cleanup_interval: 1,
            scalar_fold_row_threshold: 0,
            index_fold_row_threshold: 0,
        }
    }

    /// Amortize version cleanup over `interval` commits - the frequent
    /// `pond sync` path uses this so most syncs skip the version-log walk.
    #[must_use]
    pub fn with_cleanup_interval(mut self, interval: u64) -> Self {
        self.cleanup_interval = interval.max(1);
        self
    }

    /// Amortize the scalar-index fold over its unindexed tail - the frequent
    /// `pond sync` path uses this so most syncs skip the full scalar-index
    /// rewrite Lance 7.0.0 does on every fold.
    #[must_use]
    pub fn with_scalar_fold_row_threshold(mut self, threshold: usize) -> Self {
        self.scalar_fold_row_threshold = threshold;
        self
    }

    /// Amortize the FTS + vector fold over its unindexed tail - the frequent
    /// `pond sync` path uses this so most syncs skip the per-fold S3 round-trip
    /// storm; recall stays complete via the retrievers' tail flat-scan.
    #[must_use]
    pub fn with_index_fold_row_threshold(mut self, threshold: usize) -> Self {
        self.index_fold_row_threshold = threshold;
        self
    }

    /// The two per-family fold thresholds bundled for the indices phase, so the
    /// two same-typed `usize`s can't be swapped at a call site.
    fn fold_thresholds(&self) -> FoldThresholds {
        FoldThresholds {
            scalar: self.scalar_fold_row_threshold,
            index: self.index_fold_row_threshold,
        }
    }
}

/// Per-index-family fold-deferral thresholds (rows); `0` folds that family every
/// run. Bundled so the indices phase takes one param, not two swappable `usize`s.
#[derive(Debug, Clone, Copy)]
struct FoldThresholds {
    scalar: usize,
    index: usize,
}

struct FragmentStat {
    /// `None` when the manifest lacks any file's size.
    bytes: Option<u64>,
    /// Physical rows, tombstones included.
    rows: u64,
    deleted_rows: u64,
}

impl FragmentStat {
    /// Rows a rewrite would actually write out.
    fn live_rows(&self) -> u64 {
        self.rows.saturating_sub(self.deleted_rows)
    }
}

/// Data-file bytes of one fragment; `None` (poisoning) when any size is
/// missing from the manifest.
fn fragment_bytes(fragment: &lance::table::format::Fragment) -> Option<u64> {
    fragment.files.iter().try_fold(0u64, |total, file| {
        Some(total + file.file_size_bytes.get()?.get())
    })
}

fn fragment_stat(fragment: &lance::table::format::Fragment) -> FragmentStat {
    FragmentStat {
        bytes: fragment_bytes(fragment),
        rows: fragment.physical_rows.unwrap_or(0) as u64,
        deleted_rows: fragment
            .deletion_file
            .as_ref()
            .and_then(|deletions| deletions.num_deleted_rows)
            .unwrap_or(0) as u64,
    }
}

/// Candidacy/merge target: HALF the rows the [`TARGET_FRAGMENT_BYTES`] output
/// budget holds at the table's average row size. Deriving the target at the
/// FULL byte budget made `target == the largest fragment re-encoding could
/// reliably produce`: no output could ever satisfy `physical_rows >= target`,
/// so the table was re-compacted every sync for a net-zero fragment change
/// (measured ~100-120s/sync on the remote store, 30->30 fragments).
/// Halving leaves 2x headroom so a byte-capped fragment lands comfortably above
/// the target and FREEZES, making compaction productive (merge small -> freeze
/// -> stop) instead of perpetual churn. A row floor would make the target
/// unreachable again for sufficiently wide rows.
fn derived_target_rows(stats: &[FragmentStat]) -> usize {
    let (mut bytes, mut rows) = (0u64, 0u64);
    for stat in stats {
        if let Some(fragment_bytes) = stat.bytes
            && stat.rows > 0
        {
            bytes += fragment_bytes;
            rows += stat.rows;
        }
    }
    if bytes == 0 || rows == 0 {
        return MAX_TARGET_ROWS_PER_FRAGMENT as usize;
    }
    ((u128::from(TARGET_FRAGMENT_BYTES / 2) * u128::from(rows) / u128::from(bytes))
        .clamp(1, u128::from(MAX_TARGET_ROWS_PER_FRAGMENT))) as usize
}

/// Name the first reason an optional compaction task cannot make progress.
/// Deletion materialization always passes because removing tombstones is useful.
fn task_veto_reason(
    stats: &[FragmentStat],
    cap: usize,
    deletion_threshold: f32,
    target_rows_per_fragment: usize,
    max_bytes_per_file: u64,
) -> Option<&'static str> {
    if stats.iter().any(|stat| {
        stat.rows > 0 && (stat.deleted_rows as f32 / stat.rows as f32) > deletion_threshold
    }) {
        return None;
    }

    let budget = u128::from(max_bytes_per_file);
    if budget == 0 {
        return Some("invalid_byte_budget");
    }

    let (mut total_bytes, mut largest, mut live_rows) = (0u128, 0u128, 0u128);
    let (mut settled, mut unsettled) = (0u128, 0u128);
    for stat in stats {
        let Some(bytes) = stat.bytes.map(u128::from) else {
            return Some("missing_sizes");
        };
        let live = u128::from(stat.live_rows());
        total_bytes += bytes;
        largest = largest.max(bytes);
        live_rows += live;
        if bytes * 2 >= budget || live * 2 >= target_rows_per_fragment as u128 {
            settled += bytes;
        } else {
            unsettled += bytes;
        }
    }

    // Match the writer's own count: lance 12+ picks `max(1, floor(surviving_rows
    // / target))` outputs and spreads rows EVENLY across them, so each reaches
    // the target (lance-14.0.2 optimize.rs:2776-2805). Lance 11's fixed
    // `max_rows_per_file = target` stranded a tail instead - one output per
    // input, a shrink the byte prediction had promised, and the same task
    // re-planned every sync (#288, ~80 GiB/day for a 4.5 GiB table). The floor
    // still guards: even spreading assumes near-uniform row width, so a task
    // mixing very wide and narrow rows can still emit an under-target output.
    let outputs_by_rows = if target_rows_per_fragment == 0 {
        0
    } else {
        (live_rows / target_rows_per_fragment as u128).max(1)
    };
    let minimum_outputs = total_bytes.div_ceil(budget).max(outputs_by_rows).max(1);
    if u128::try_from(stats.len()).unwrap_or(u128::MAX) <= minimum_outputs {
        return Some("cannot_shrink");
    }
    if stats.len() >= cap {
        return None;
    }

    if total_bytes > budget {
        for stat in stats {
            let bytes = u128::from(stat.bytes.unwrap_or(0));
            let rows = u128::from(stat.rows);
            if rows == 0 || bytes * target_rows_per_fragment as u128 * 2 > rows * budget {
                return Some("row_target_unattainable");
            }
        }
    }

    // Amplification guard, one veto over two measures of the mass a rewrite
    // only copies. `largest` alone (the second measure) let a task of several
    // settled peers plus a small appended tail through: the peers counted as
    // the remainder being merged in, hiding that the only new data was a few MB
    // of appends. So peers are summed too - merging fragments that each already
    // hold half an output at best halves the fragment count for a full copy of
    // their bytes, so what that copy costs has to be earned. A task with no
    // settled peer has nothing to amortize against, and
    // one that is all peers has nothing to absorb; the output floor above and
    // the largest-fragment measure are what judge those. In between, a small
    // rider defers even a merge the settled members could make on their own
    // until the unsettled volume pays for the copy - deliberate: the task is
    // re-planned every sync, so it runs once appends accrue.
    let absorb_factor = u128::from(COMPACTION_ABSORB_FACTOR);
    if (unsettled > 0 && unsettled * absorb_factor < settled)
        || (total_bytes - largest) * absorb_factor < largest
    {
        return Some("absorb_veto");
    }
    None
}

/// Declarative description of one index pond keeps on a table. Created when
/// its trigger fires; folded forward by `pond optimize`.
#[derive(Debug, Clone)]
pub struct IndexIntent {
    /// Stable on-disk name. Must match across runs so existence checks
    /// resolve.
    pub name: &'static str,
    /// Column the index covers.
    pub column: &'static str,
    /// Condition evaluated against the live dataset before each cycle.
    pub trigger: IndexTrigger,
    /// How the params are built at create time. Some intents have static
    /// params (FTS, scalars); IVF_SQ needs the row count to size partitions.
    pub params: IndexParamsKind,
}

impl IndexIntent {
    /// Column the all-null guards probe: the trigger's count column when one
    /// is named (a narrow co-set proxy - a wide indexed column makes the probe
    /// a data-page storm exactly when it matters, since an all-null tail never
    /// early-stops), else the indexed column itself.
    fn presence_column(&self) -> &'static str {
        match self.trigger {
            IndexTrigger::OnNonNullCount { column, .. } => column,
            IndexTrigger::OnAnyRows => self.column,
        }
    }
}

/// When an [`IndexIntent`] should exist on disk.
#[derive(Debug, Clone)]
pub enum IndexTrigger {
    /// Build whenever the table has any rows. Used for FTS and scalar
    /// indices: there is no training cost worth delaying.
    OnAnyRows,
    /// Build when `count(<column> IS NOT NULL) >= threshold`. Used for the
    /// IVF_SQ vector index, which trains poorly on too few vectors.
    OnNonNullCount {
        column: &'static str,
        threshold: usize,
    },
}

/// The lance-native shape of an [`IndexIntent`]'s params, dispatched to the
/// right `IndexParams` at create time.
#[derive(Debug, Clone)]
pub enum IndexParamsKind {
    /// `BuiltinIndexType::BTree` -> [`IndexType::BTree`];
    /// `BuiltinIndexType::Bitmap` -> [`IndexType::Bitmap`]; etc.
    Scalar(BuiltinIndexType),
    /// `InvertedIndexParams` with the word-level `simple` tokenizer plus
    /// English stemming, stop-words off (spec.md#search-language-neutral-index).
    /// Word retrieval beats character ngram ~2x on the real corpus at ~4x less
    /// index weight; substring/symbol lookup stays on the SQL `LIKE` /
    /// `contains_tokens` path, not here.
    InvertedFtsWord,
    /// `VectorIndexParams::with_ivf_sq_params` with cosine metric (e5 vectors
    /// are L2-normalized). 8-bit scalar quantization stores per-dimension codes
    /// in the index itself, so kNN computes distances from the prewarmed
    /// partition with no refine pass - PQ+refine instead re-reads ~k*factor
    /// exact vectors from the data files as scattered per-row GETs, the
    /// dominant per-query S3 request storm on a throttling remote store
    /// (spec.md#search). `max_iters` caps kmeans; partitions follow LanceDB's
    /// documented `num_rows // 4096` guidance, floored at one.
    IvfSqCosine { num_bits: u16, max_iters: usize },
}

/// Shared by the index build and the stemmer fingerprint so the two can
/// never disagree (spec.md#search-language-neutral-index).
fn fts_index_params() -> InvertedIndexParams {
    InvertedIndexParams::default()
        .base_tokenizer("simple".to_owned())
        .stem(true)
        .remove_stop_words(false)
}

/// Manifest config key on `messages`: the stemmer fingerprint the FTS index
/// was last built under.
pub const FTS_STEMMER_KEY: &str = "pond.fts.stems";

/// Words whose English stems differ between the stemmers Lance has shipped
/// (rust-stemmers through lance 10, frostem from lance 11: `added` -> `ad` vs
/// `add`, `internal` -> `intern` vs `internal`, ...), so any swap that touches
/// ordinary vocabulary changes the fingerprint. `The` and `Don't` pin the
/// stop-word, casing and splitting settings of `fts_index_params` too.
const FTS_STEMMER_CANARY: &str = "The added adding internal paste evening universal interval \
                                  organization emergency anthropologist Don't";

/// Stems of [`FTS_STEMMER_CANARY`] under this binary's FTS tokenizer. Lance
/// stems query terms with whatever stemmer the binary links while the index
/// holds the stems of the build that produced it; where the two differ,
/// whole-word FTS silently misses in both directions until the index is
/// rebuilt. Comparing this against [`FTS_STEMMER_KEY`] is how the indices
/// phase catches that. Process-constant, so computed once.
pub fn fts_stemmer_fingerprint() -> Result<&'static str> {
    static FINGERPRINT: std::sync::OnceLock<String> = std::sync::OnceLock::new();
    if let Some(fingerprint) = FINGERPRINT.get() {
        return Ok(fingerprint);
    }
    let mut tokenizer = fts_index_params()
        .build()
        .context("FTS tokenizer build failed")?;
    let mut stems = Vec::new();
    tokenizer
        .token_stream_for_doc(FTS_STEMMER_CANARY)
        .process(&mut |token| stems.push(token.text.clone()));
    Ok(FINGERPRINT.get_or_init(|| stems.join(" ")))
}

/// Whether `dataset`'s FTS index was built under another stemmer than this
/// binary's. A missing key (an index built before the stamp existed) is stale.
fn fts_stemmer_stale(dataset: &Dataset) -> Result<bool> {
    Ok(dataset.config().get(FTS_STEMMER_KEY).map(String::as_str)
        != Some(fts_stemmer_fingerprint()?))
}

/// Stamp the FTS index with this binary's stemmer fingerprint right after a
/// build or rebuild; a no-op for every other intent. A separate manifest
/// commit, so a crash or a failed commit in between leaves the index looking
/// stale - one redundant rebuild on a later run, never a wrong stamp. Failure
/// is logged, not returned: the indices phase runs under `retry_lance`, and
/// aborting it here would re-run the rebuild just paid for.
async fn record_fts_stemmer(dataset: &mut Dataset, intent: &IndexIntent) -> Result<()> {
    if !matches!(intent.params, IndexParamsKind::InvertedFtsWord) {
        return Ok(());
    }
    let fingerprint = fts_stemmer_fingerprint()?;
    if let Err(error) = dataset
        .update_config([(FTS_STEMMER_KEY, fingerprint)])
        .await
    {
        tracing::warn!(
            error = %error,
            "recording the FTS stemmer fingerprint failed; the next optimize rebuilds the index once more",
        );
    }
    Ok(())
}

impl IndexTrigger {
    async fn should_create(&self, dataset: &Dataset) -> Result<bool> {
        match self {
            Self::OnAnyRows => Ok(dataset.count_rows(None).await? > 0),
            Self::OnNonNullCount { column, threshold } => {
                let count = dataset
                    .count_rows(Some(format!("{column} IS NOT NULL")))
                    .await?;
                Ok(count >= *threshold)
            }
        }
    }
}

impl IndexParamsKind {
    /// True for families whose payload holds row *addresses*
    /// (`fragment_id << 32 | offset`) that compaction never remaps, so they go
    /// stale when covered fragments are rewritten and the indices phase probes
    /// them (`address_index_is_stale`). Lance 14 has three: ZoneMap,
    /// BloomFilter and FM-Index; pond ships only the ZoneMap. Lance 14 also
    /// builds BTree segments in the address domain on stable-row-id tables
    /// (lance#9481), but compaction remaps those eagerly
    /// (`IndexMetadata::supports_eager_remap`), so like the row-id-domain
    /// families they survive rewrites.
    fn compaction_orphans_payload(&self) -> bool {
        matches!(self, Self::Scalar(BuiltinIndexType::ZoneMap))
    }

    fn index_type(&self) -> IndexType {
        match self {
            Self::Scalar(BuiltinIndexType::Bitmap) => IndexType::Bitmap,
            Self::Scalar(BuiltinIndexType::ZoneMap) => IndexType::ZoneMap,
            Self::Scalar(_) => IndexType::BTree,
            Self::InvertedFtsWord => IndexType::Inverted,
            Self::IvfSqCosine { .. } => IndexType::Vector,
        }
    }

    async fn build(&self, dataset: &Dataset) -> Result<Box<dyn lance::index::IndexParams>> {
        match self {
            Self::Scalar(kind) => Ok(Box::new(ScalarIndexParams::for_builtin(kind.clone()))),
            Self::InvertedFtsWord => Ok(Box::new(fts_index_params())),
            Self::IvfSqCosine {
                num_bits,
                max_iters,
            } => {
                let count = dataset
                    .count_rows(Some("vector IS NOT NULL".to_owned()))
                    .await?;
                let partitions = count.checked_div(4096).unwrap_or(0).max(1);
                let mut ivf = IvfBuildParams::new(partitions);
                ivf.max_iters = *max_iters;
                let sq = SQBuildParams {
                    num_bits: *num_bits,
                    ..Default::default()
                };
                Ok(Box::new(VectorIndexParams::with_ivf_sq_params(
                    MetricType::Cosine,
                    ivf,
                    sq,
                )))
            }
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct IndexStatus {
    pub table: Table,
    pub intent_name: String,
    pub fragments_covered: usize,
    pub unindexed_fragments: usize,
    pub unindexed_rows: usize,
    pub exists: bool,
    /// `false` only for an FTS index built under another stemmer
    /// (`fts_stem_fingerprint`): searchable, but missing some word forms
    /// until the next indices phase recreates it.
    pub stemmer_current: bool,
}

/// Anyhow-chain sentinel pond attaches when `retry_lance` exhausts attempts
/// against an OCC commit-conflict failure (spec.md#protocol). The wire layer
/// downcasts to this type to classify the outcome as `conflict` rather than
/// the generic `storage_unavailable`.
#[derive(Debug, Clone, Copy)]
pub struct ConflictExhausted {
    pub attempts: u8,
}

impl std::fmt::Display for ConflictExhausted {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            formatter,
            "commit conflict exhausted after {} attempt(s)",
            self.attempts
        )
    }
}

impl std::error::Error for ConflictExhausted {}

/// Per-phase result for one table's pass through `Handle::optimize_table`.
/// spec.md#substrate 3.7 (`lance-index-maintenance`): the indices phase and the
/// compaction phase get independent retry budgets and independent commits,
/// so a hot writer that starves the Rewrite cannot abort the index Update.
#[derive(Debug)]
pub enum PhaseOutcome {
    /// Phase attempted and committed work.
    Ok,
    /// Phase attempted; no work was needed.
    Noop,
    /// Phase attempted; OCC retry budget exhausted on conflict (the operator
    /// can rerun later once the hot writer quiesces).
    SkippedConflict,
    /// Phase failed with a non-conflict error.
    Failed(anyhow::Error),
    /// Phase not requested by the caller (e.g. compaction skipped under
    /// `Store::build_indices_only`).
    NotAttempted,
}

impl PhaseOutcome {
    pub fn is_failed(&self) -> bool {
        matches!(self, Self::Failed(_))
    }
}

/// What `Handle::optimize_table` did for one table.
#[derive(Debug)]
pub struct TableOptimizeOutcome {
    pub table: Table,
    pub indices: PhaseOutcome,
    pub compaction: PhaseOutcome,
}

/// Boundary event during one `Handle::optimize_table` pass. The CLI binds a
/// progress callback to render a live spinner; library callers pass `None`.
#[derive(Debug, Clone)]
pub enum OptimizeEvent {
    PhaseStart {
        table: Table,
        phase: OptimizePhase,
        detail: Option<String>,
    },
    PhaseDone {
        table: Table,
        phase: OptimizePhase,
        elapsed_ms: u64,
    },
    /// Intra-index liveness, forwarded from Lance's `IndexBuildProgress`
    /// callbacks (FTS tokenize/copy, IVF train/shuffle/merge, BTree/Bitmap
    /// build stages). Fires many times per index between `PhaseStart` /
    /// `PhaseDone`; the spinner just overwrites its message each tick.
    IndexStage {
        table: Table,
        index: String,
        stage: String,
        completed: u64,
        total: Option<u64>,
        unit: String,
    },
}

#[derive(Debug, Clone, Copy)]
pub enum OptimizePhase {
    Compact,
    Cleanup,
    IndexCreate,
    IndexRebuild,
    IndexAppend,
}

impl OptimizePhase {
    pub fn label(self) -> &'static str {
        match self {
            Self::Compact => "compact",
            Self::Cleanup => "cleanup",
            Self::IndexCreate => "index-create",
            Self::IndexRebuild => "index-rebuild",
            Self::IndexAppend => "index-append",
        }
    }
}

/// `Arc` rather than `Box` so the same callback can be cloned into the
/// `PondIndexProgress` Arc that Lance's `IndexBuildProgress` builder demands -
/// otherwise intra-index stage events have no path back to the CLI spinner.
pub type OptimizeProgressFn = Arc<dyn Fn(OptimizeEvent) + Send + Sync>;

fn emit(progress: Option<&OptimizeProgressFn>, event: OptimizeEvent) {
    if let Some(callback) = progress {
        callback(event);
    }
}

/// Bridges Lance's `IndexBuildProgress` async callbacks (`stage_start`,
/// `stage_progress`, `stage_complete`) into pond's `OptimizeEvent::IndexStage`
/// stream so the CLI spinner can show "fts tokenize_docs 1.4M / 2M rows"
/// instead of going dark for 10-20 minutes during a single `create_index` or
/// `optimize_indices` call. Remembers the active stage's `total` / `unit` so
/// `stage_progress` (which only carries `completed`) can render a full
/// fraction. Emissions are throttled to one every 100ms; FTS's per-batch
/// `stage_progress` calls would otherwise contend the spinner mutex.
struct PondIndexProgress {
    callback: OptimizeProgressFn,
    table: Table,
    index: String,
    state: std::sync::Mutex<PondIndexStageState>,
}

// `IndexBuildProgress` requires `Debug`; the `callback` field is
// `Arc<dyn Fn...>` which has no `Debug` impl, so derive doesn't apply.
impl std::fmt::Debug for PondIndexProgress {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PondIndexProgress")
            .field("table", &self.table)
            .field("index", &self.index)
            .finish_non_exhaustive()
    }
}

#[derive(Debug, Default)]
struct PondIndexStageState {
    total: Option<u64>,
    unit: String,
    last_emit: Option<Instant>,
}

impl PondIndexProgress {
    fn new(callback: OptimizeProgressFn, table: Table, index: String) -> Arc<Self> {
        Arc::new(Self {
            callback,
            table,
            index,
            state: std::sync::Mutex::new(PondIndexStageState::default()),
        })
    }
}

#[async_trait::async_trait]
impl lance_index::progress::IndexBuildProgress for PondIndexProgress {
    async fn stage_start(&self, stage: &str, total: Option<u64>, unit: &str) -> lance::Result<()> {
        if let Ok(mut state) = self.state.lock() {
            state.total = total;
            state.unit = unit.to_owned();
            state.last_emit = Some(Instant::now());
        }
        (self.callback)(OptimizeEvent::IndexStage {
            table: self.table,
            index: self.index.clone(),
            stage: stage.to_owned(),
            completed: 0,
            total,
            unit: unit.to_owned(),
        });
        Ok(())
    }

    async fn stage_progress(&self, stage: &str, completed: u64) -> lance::Result<()> {
        let (total, unit) = {
            let Ok(mut state) = self.state.lock() else {
                return Ok(());
            };
            let now = Instant::now();
            if let Some(prev) = state.last_emit
                && now.duration_since(prev) < Duration::from_millis(100)
            {
                return Ok(());
            }
            state.last_emit = Some(now);
            (state.total, state.unit.clone())
        };
        (self.callback)(OptimizeEvent::IndexStage {
            table: self.table,
            index: self.index.clone(),
            stage: stage.to_owned(),
            completed,
            total,
            unit,
        });
        Ok(())
    }

    async fn stage_complete(&self, stage: &str) -> lance::Result<()> {
        let (total, unit) = {
            let Ok(state) = self.state.lock() else {
                return Ok(());
            };
            (state.total, state.unit.clone())
        };
        (self.callback)(OptimizeEvent::IndexStage {
            table: self.table,
            index: self.index.clone(),
            stage: stage.to_owned(),
            completed: total.unwrap_or(0),
            total,
            unit,
        });
        Ok(())
    }
}

fn lance_progress(
    progress: Option<&OptimizeProgressFn>,
    table: Table,
    index: &str,
) -> Arc<dyn lance_index::progress::IndexBuildProgress> {
    match progress {
        Some(callback) => PondIndexProgress::new(callback.clone(), table, index.to_owned()),
        None => Arc::new(lance_index::progress::NoopIndexBuildProgress),
    }
}

/// True when the chain root is one of Lance's commit-conflict variants
/// (`CommitConflict`, `RetryableCommitConflict`, `TooMuchWriteContention`).
/// Everything else (timeouts, IAM denials, disk errors) is not a conflict.
pub fn is_commit_conflict(error: &anyhow::Error) -> bool {
    #[cfg(windows)]
    if is_transient_sharing_violation(error) {
        return true;
    }
    error.downcast_ref::<lance::Error>().is_some_and(|err| {
        matches!(
            err,
            lance::Error::CommitConflict { .. }
                | lance::Error::RetryableCommitConflict { .. }
                | lance::Error::TooMuchWriteContention { .. }
        )
    })
}

pub(crate) fn is_index_not_found(error: &anyhow::Error) -> bool {
    error
        .downcast_ref::<lance::Error>()
        .is_some_and(|err| matches!(err, lance::Error::IndexNotFound { .. }))
}

/// A local commit on Windows is a hard-link-then-delete (`RenameCommitHandler`),
/// and either half fails while a scanner or sibling reader holds the staging
/// manifest - transient, and the retry converges. Narrow on purpose: a real
/// access-denied must fail rather than spin. `test` so it is exercised off
/// Windows too; only the call site is platform-gated.
#[cfg(any(windows, test))]
fn is_transient_sharing_violation(error: &anyhow::Error) -> bool {
    // ERROR_SHARING_VIOLATION, ERROR_LOCK_VIOLATION.
    const CONTENDED: [i32; 2] = [32, 33];
    error.chain().any(|cause| {
        cause
            .downcast_ref::<std::io::Error>()
            .and_then(std::io::Error::raw_os_error)
            .is_some_and(|code| CONTENDED.contains(&code))
    })
}

/// True when `retry_lance` exhausted retries against an OCC conflict and
/// attached `ConflictExhausted` to the chain head.
pub(crate) fn is_conflict_exhausted(error: &anyhow::Error) -> bool {
    error.chain().any(|cause| cause.is::<ConflictExhausted>())
}

/// True when the chain root is Lance's `Index` error class - a structural
/// index fault (e.g. delta segments with mismatched posting tail codecs) that
/// retry cannot clear and only a from-scratch rebuild repairs.
pub fn is_index_error(error: &anyhow::Error) -> bool {
    error
        .downcast_ref::<lance::Error>()
        .is_some_and(|err| matches!(err, lance::Error::Index { .. }))
}

/// On-disk byte totals for the three session datasets, plus everything else
/// under the data-dir root. Sized by listing through Lance's object-store
/// layer (spec.md#lance-chokepoints-storage) so `file://` and `s3://` behave alike.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct TableSizes {
    pub sessions: u64,
    pub messages: u64,
    pub parts: u64,
    pub other: u64,
    pub sessions_data: DataLiveness,
    pub messages_data: DataLiveness,
    pub parts_data: DataLiveness,
}

/// `data/` bytes on disk vs bytes the latest manifest references; the gap is
/// superseded versions awaiting the cleanup retention window.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct DataLiveness {
    pub on_disk: u64,
    /// `None` when the manifest lacks any referenced file's size.
    pub live: Option<u64>,
}

impl DataLiveness {
    pub fn dead(&self) -> Option<u64> {
        self.live.map(|live| self.on_disk.saturating_sub(live))
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ScalarValue {
    String(String),
    Int32(i32),
    Raw(String),
}
impl From<&str> for ScalarValue {
    fn from(value: &str) -> Self {
        Self::String(value.to_owned())
    }
}
impl From<String> for ScalarValue {
    fn from(value: String) -> Self {
        Self::String(value)
    }
}
impl From<i32> for ScalarValue {
    fn from(value: i32) -> Self {
        Self::Int32(value)
    }
}
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Predicate {
    Eq(&'static str, ScalarValue),
    Ne(&'static str, ScalarValue),
    IsNull(&'static str),
    IsNotNull(&'static str),
    In(&'static str, Vec<ScalarValue>),
    LikeContains(&'static str, String),
    /// Regex match. Emitted as `regexp_like(<col>, '<pat>')`. Never pushes
    /// down to BTREE indexes (Lance's scalar-index-expr parser ignores it),
    /// so the filter is a full-scan-with-predicate - acceptable for
    /// human-driven `--project re:...` queries, not for hot paths.
    Regex(&'static str, String),
    Gte(&'static str, ScalarValue),
    Lte(&'static str, ScalarValue),
    And(Vec<Predicate>),
    Or(Vec<Predicate>),
    Not(Box<Predicate>),
}
impl Predicate {
    pub fn to_lance(&self) -> String {
        match self {
            Self::Eq(column, value) => format!("{column} = {}", value.to_lance()),
            Self::Ne(column, value) => format!("{column} <> {}", value.to_lance()),
            Self::IsNull(column) => format!("{column} IS NULL"),
            Self::IsNotNull(column) => format!("{column} IS NOT NULL"),
            Self::In(column, values) => {
                let values = values
                    .iter()
                    .map(ScalarValue::to_lance)
                    .collect::<Vec<_>>()
                    .join(", ");
                format!("{column} IN ({values})")
            }
            Self::LikeContains(column, value) => {
                format!("{column} LIKE {} ESCAPE '\\'", like_contains(value))
            }
            Self::Regex(column, pattern) => {
                format!("regexp_like({column}, {})", quoted_string(pattern))
            }
            Self::Gte(column, value) => format!("{column} >= {}", value.to_lance()),
            Self::Lte(column, value) => format!("{column} <= {}", value.to_lance()),
            Self::And(predicates) => predicates
                .iter()
                .map(Self::to_lance)
                .filter(|predicate| !predicate.is_empty())
                .collect::<Vec<_>>()
                .join(" AND "),
            Self::Or(predicates) => {
                // Wrap in parens so the disjunction composes safely as a child
                // of an outer `And` (SQL `OR` binds looser than `AND`).
                let body = predicates
                    .iter()
                    .map(Self::to_lance)
                    .filter(|predicate| !predicate.is_empty())
                    .collect::<Vec<_>>()
                    .join(" OR ");
                if body.is_empty() {
                    String::new()
                } else {
                    format!("({body})")
                }
            }
            Self::Not(inner) => {
                let body = inner.to_lance();
                if body.is_empty() {
                    String::new()
                } else {
                    format!("NOT ({body})")
                }
            }
        }
    }
}
/// Read-side options for `Handle::scan`: optional prefilter predicate and
/// optional projection. Default = no filter, all columns.
#[derive(Default)]
pub struct ScanOpts<'a> {
    pub predicate: Option<&'a Predicate>,
    pub projection: Option<&'a [&'a str]>,
}

impl<'a> ScanOpts<'a> {
    pub fn project_only(projection: &'a [&'a str]) -> Self {
        Self {
            predicate: None,
            projection: Some(projection),
        }
    }
    pub fn with_predicate_and_projection(
        predicate: &'a Predicate,
        projection: &'a [&'a str],
    ) -> Self {
        Self {
            predicate: Some(predicate),
            projection: Some(projection),
        }
    }
}

impl ScalarValue {
    fn to_lance(&self) -> String {
        match self {
            Self::String(value) => quoted_string(value),
            Self::Int32(value) => value.to_string(),
            Self::Raw(value) => value.clone(),
        }
    }
}
/// Lance cache caps in bytes. `None` lets the substrate pick the backend-aware
/// default (local FS gets a tighter cap; object stores stay near Lance's
/// defaults). Wired through `Store::open_with_options` from `[runtime]`.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct RuntimeCaps {
    pub index_cache_bytes: Option<usize>,
    pub metadata_cache_bytes: Option<usize>,
}

impl RuntimeCaps {
    pub fn from_config(config: &crate::config::RuntimeConfig) -> Self {
        Self {
            index_cache_bytes: config.index_cache_bytes,
            metadata_cache_bytes: config.metadata_cache_bytes,
        }
    }
}

/// Local-FS default: tight enough that a long-lived `pond mcp` lands well
/// under the 500 MiB target without measurable latency cost vs Lance's 6 GiB
/// default (see `benches/serve_mem_bench.rs --cap-sweep`).
const LOCAL_INDEX_CACHE_BYTES: usize = 256 * 1024 * 1024;
const LOCAL_METADATA_CACHE_BYTES: usize = 128 * 1024 * 1024;
/// Object-store defaults: latency to refill is per-page, so keep more in cache
/// than local - but bounded above the warm working set, not Lance's 6 GiB.
/// Post word-tokenizer FTS that set is ~450 MB (simple invert + IVF_SQ aux), so
/// 1 GiB holds both indices warm with headroom while capping the RSS ceiling.
const REMOTE_INDEX_CACHE_BYTES: usize = 1024 * 1024 * 1024;
const REMOTE_METADATA_CACHE_BYTES: usize = 512 * 1024 * 1024;

fn resolve_cache_caps(location: &Url, caps: RuntimeCaps) -> (usize, usize) {
    let (index_default, metadata_default) = if config::is_local(location) {
        (LOCAL_INDEX_CACHE_BYTES, LOCAL_METADATA_CACHE_BYTES)
    } else {
        (REMOTE_INDEX_CACHE_BYTES, REMOTE_METADATA_CACHE_BYTES)
    };
    (
        caps.index_cache_bytes.unwrap_or(index_default),
        caps.metadata_cache_bytes.unwrap_or(metadata_default),
    )
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum OpenMode {
    ReadWrite,
    ReadOnly,
}

pub struct Handle {
    open_mode: OpenMode,
    datasets: DatasetSet,
    retry: RetryPolicy,
    /// One `lance::Session` shared across all three datasets. Carries the
    /// metadata + index caches and the `ObjectStoreRegistry` (which holds
    /// the underlying object_store / S3 client). Sharing the session means
    /// one cache pool covers all three tables and one S3 client serves all
    /// three datasets - load-bearing on object-store backends where a
    /// per-dataset client would mean 3x the connection pools and 3x the
    /// credential refreshes (lance `DatasetBuilder::with_session`).
    session: Arc<Session>,
    /// The `lance-namespace` catalog seam. v1 uses the Directory impl;
    /// future hosted pond swaps to "rest" without touching read/write paths
    /// (spec.md#lance-chokepoints-catalog).
    nm: Arc<dyn LanceNamespace>,
    /// Namespace identifier this handle binds to. v1 is always `root()`; the
    /// typed seam matches `resolve_namespace`'s return so multi-namespace
    /// routing can land without churning call sites (spec.md#wire-namespace-resolution).
    nm_ident: NamespaceIdent,
    /// Object-store options threaded through every `DatasetBuilder` and
    /// `Dataset::write` call so refresh / index-creation paths inherit the
    /// same credentials and region as the initial open. Empty on local-FS
    /// installs.
    storage_options: HashMap<String, String>,
    /// Data-dir URL the handle was opened against. `pond status` reads this
    /// to display where the bytes live and to decide whether to walk a local
    /// directory or issue a remote `LIST` for sizing.
    location: Url,
    /// Freshness window applied to the lazily-opened `sessions` and `parts`
    /// datasets when they first open, matching the eager `messages` open's
    /// scheme-keyed `refresh_after`.
    lazy_refresh_after: Duration,
    /// Object-store wrapper (fsync durability + index disk cache + io-trace)
    /// applied on every dataset open, including the lazy sessions/parts opens
    /// and any re-open.
    store_wrapper: Option<Arc<dyn WrappingObjectStore>>,
}

impl std::fmt::Debug for Handle {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("Handle")
            .field("datasets", &self.datasets)
            .field("retry", &self.retry)
            .field("nm_ident", &self.nm_ident)
            .field("storage_options", &self.storage_options)
            .field("location", &self.location)
            .finish()
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Table {
    Sessions,
    Messages,
    Parts,
}
impl Table {
    pub fn as_str(self) -> &'static str {
        self.label()
    }

    fn label(self) -> &'static str {
        match self {
            Self::Sessions => "sessions",
            Self::Messages => "messages",
            Self::Parts => "parts",
        }
    }
}
#[derive(Debug)]
struct DatasetSet {
    /// `sessions.lance` opens lazily, like `parts`: the search request path
    /// reads only `messages`. Writers (ingest), `pond status`, restore, and the
    /// daemon's background index-cache GC open it on first use.
    sessions: OnceCell<Mutex<CachedDataset>>,
    messages: Mutex<CachedDataset>,
    /// `parts.lance` opens lazily on the first read or write that needs it:
    /// any get read (every mode reads parts to build summaries), grouped
    /// search hydrating user-hit summaries, or ingest with Part events. A
    /// process that does none of those skips the file, saving its metadata
    /// pages and file handle at cold-open. The OnceCell makes init
    /// single-flight; the inner `Mutex<CachedDataset>` then behaves identically
    /// to the other two.
    parts: OnceCell<Mutex<CachedDataset>>,
}
#[derive(Debug)]
struct CachedDataset {
    dataset: Dataset,
    /// `None` forces a refresh on the next [`Self::latest`].
    last_refresh: Option<Instant>,
    refresh_after: Duration,
}
impl CachedDataset {
    fn new(dataset: Dataset, refresh_after: Duration) -> Self {
        Self {
            dataset,
            last_refresh: Some(Instant::now()),
            refresh_after,
        }
    }
    /// The current snapshot for a read. A commit takes [`Self::latest_for_write`].
    async fn latest(&mut self) -> Result<Dataset> {
        if self
            .last_refresh
            .is_none_or(|at| at.elapsed() >= self.refresh_after)
        {
            self.dataset.checkout_latest().await?;
            self.last_refresh = Some(Instant::now());
        }
        Ok(self.dataset.clone())
    }
    /// [`Self::latest`] for a commit. Every write seam takes this, so no commit
    /// of a write seam lands on a table Lance 13 can still write: a Lance 13
    /// compaction or update carries a Lance 14 row-address BTree's coverage
    /// onto rewritten fragments and Lance 14 readers then lose rows
    /// (lance#10351), while Lance's own writer fence (lance#10352) ships only
    /// from v15. The sticky, writer-only non-reusable-field-ids flag is one
    /// Lance 12 and 13 refuse to write past yet still read. A table is fenced
    /// by its first write, not its creation, so a read verb that creates one
    /// locks no older host out; a host racing the same fence gets a commit
    /// conflict, which the caller's retry re-reads.
    async fn latest_for_write(&mut self) -> Result<Dataset> {
        let mut dataset = self.latest().await?;
        if !dataset.manifest().uses_non_reusable_field_ids() {
            drop_btrees_written_past_the_fence(&mut dataset).await?;
            dataset
                .migrate_to_non_reusable_field_ids()
                .await
                .context("failed to fence Lance 13 writers off the table")?;
            self.replace(dataset.clone());
        }
        Ok(dataset)
    }
    fn replace(&mut self, dataset: Dataset) {
        self.dataset = dataset;
        self.last_refresh = Some(Instant::now());
    }
}

/// The row-address BTrees on an unfenced table: a writer cleared the fence but
/// kept them, so its compactions may have left them pointing at rewritten rows
/// (lance#10351). A backstop - pond 0.18 and older (Lance 11 and older) clear
/// the fence too, but drop the BTrees they cannot read in that same commit, so
/// no pond release leaves one. Reads skip them ([`Handle::scanner`]); the next
/// write drops them.
async fn btrees_written_past_the_fence(
    dataset: &Dataset,
) -> Result<std::collections::BTreeSet<String>> {
    if dataset.manifest().uses_non_reusable_field_ids() {
        return Ok(std::collections::BTreeSet::new());
    }
    Ok(dataset
        .load_indices()
        .await?
        .iter()
        .filter(|index| index.supports_eager_remap())
        .map(|index| index.name.clone())
        .collect())
}

/// Drop [`btrees_written_past_the_fence`] before re-fencing, for the next
/// index fold to rebuild from a full scan.
async fn drop_btrees_written_past_the_fence(dataset: &mut Dataset) -> Result<()> {
    let stale = btrees_written_past_the_fence(dataset).await?;
    if stale.is_empty() {
        return Ok(());
    }
    tracing::warn!(
        table = dataset.uri(),
        indexes = ?stale,
        "a writer older than this release cleared the Lance 14 fence on this table but kept its \
         BTree indexes; dropping them, which the next index fold rebuilds (`pond optimize --only \
         index` rebuilds them now) - upgrade every host that writes this store",
    );
    for name in &stale {
        match dataset.drop_index(name).await {
            Ok(()) | Err(lance::Error::IndexNotFound { .. }) => {}
            Err(error) => {
                return Err(error).with_context(|| format!("failed to drop {name}"));
            }
        }
    }
    Ok(())
}

/// Outcome of one [`Handle::append_stream`] write. Lance's `execute_stream`
/// returns only the new `Dataset` (no write summary), so these totals are
/// captured from the cumulative `WriteStats` ticks plus pond's own OCC attempt
/// counter.
#[derive(Debug, Clone, Copy, Default)]
pub struct AppendStats {
    pub rows: u64,
    pub bytes_written: u64,
    pub files_written: u64,
    pub attempts: u32,
}

/// Monotonic high-water fold over the cumulative `WriteStats` ticks
/// `append_stream` receives. Lance restarts a stream's cumulative counters from
/// zero on each OCC retry, so `fetch_max` keeps the fold monotonic - a retry
/// contributes nothing until it passes the prior mark, making `AppendStats`
/// exact under retries.
#[derive(Default)]
struct WriteAccum {
    rows: std::sync::atomic::AtomicU64,
    bytes: std::sync::atomic::AtomicU64,
    files: std::sync::atomic::AtomicU64,
}

impl WriteAccum {
    fn observe(&self, stats: &WriteStats) {
        use std::sync::atomic::Ordering::Relaxed;
        self.rows.fetch_max(stats.rows_written, Relaxed);
        self.bytes.fetch_max(stats.bytes_written, Relaxed);
        self.files.fetch_max(stats.files_written as u64, Relaxed);
    }
    fn rows(&self) -> u64 {
        self.rows.load(std::sync::atomic::Ordering::Relaxed)
    }
    fn bytes(&self) -> u64 {
        self.bytes.load(std::sync::atomic::Ordering::Relaxed)
    }
    fn files(&self) -> u64 {
        self.files.load(std::sync::atomic::Ordering::Relaxed)
    }
}

/// Append-mode write params. Byte-sized fragments, not Lance's 90 GB default:
/// kilobyte rows would otherwise pack multi-GiB fragments that compaction
/// rewrites wholesale (see `TARGET_FRAGMENT_BYTES`). Reuses the create params so
/// appended fragments match the table's storage version / row-id mode.
fn append_write_params() -> WriteParams {
    let mut params = sessions::write_params_for_create();
    params.mode = WriteMode::Append;
    params.max_bytes_per_file = TARGET_FRAGMENT_BYTES as usize;
    params
}

impl Handle {
    /// Open without storage options or explicit cache caps. Backend-aware
    /// defaults from `[runtime]` apply.
    pub async fn open(location: &Url) -> Result<Self> {
        Self::open_with_options(location, HashMap::new(), RuntimeCaps::default()).await
    }

    /// Live size in bytes of the shared Lance session caches (index + metadata).
    /// Walks the caches, so it is not cheap - bench/diagnostic use only.
    pub fn lance_cache_bytes(&self) -> u64 {
        self.session.size_bytes()
    }

    /// Open with object-store options handed through to Lance verbatim, plus
    /// the resolved `[runtime]` cache caps. Object-store keys are the
    /// `object_store` crate's standard config names; pond does not parse them.
    /// Opening datasets never performs index work; index lifecycle lives under
    /// `Handle::optimize_table`. `sessions.lance` and `parts.lance` open lazily
    /// on first use.
    pub async fn open_with_options(
        location: &Url,
        storage_options: HashMap<String, String>,
        caps: RuntimeCaps,
    ) -> Result<Self> {
        Self::open_with_options_cached(location, storage_options, caps, None, OpenMode::ReadWrite)
            .await
    }

    /// Like [`Self::open_with_options`], plus an `_indices/*` disk cache rooted
    /// at `index_cache_dir` (caller supplies it, mirroring `ensure_rowmap`) so a
    /// fresh process skips the cold index load. Ignored for local-FS stores.
    /// A read-only open creates and backfills nothing: an absent table or column fails.
    pub async fn open_with_options_cached(
        location: &Url,
        mut storage_options: HashMap<String, String>,
        caps: RuntimeCaps,
        index_cache_dir: Option<PathBuf>,
        open_mode: OpenMode,
    ) -> Result<Self> {
        if let Some(path) = config::local_path(location) {
            if open_mode == OpenMode::ReadWrite {
                tokio::fs::create_dir_all(&path).await.with_context(|| {
                    format!(
                        "failed to create data dir {}; fix the storage destination ([storage].path in config) or re-run `pond init`",
                        path.display()
                    )
                })?;
            }
        } else {
            apply_remote_storage_defaults(&mut storage_options);
        }
        // One Session shared across all three datasets so metadata/index
        // caches and the object_store registry (and thus any S3 client) are
        // pooled rather than duplicated three times. Caps are sized by the
        // `[runtime]` block; explicit values from `caps` win, otherwise the
        // local/remote backend default kicks in.
        let (index_cache_bytes, metadata_cache_bytes) = resolve_cache_caps(location, caps);
        let session = Arc::new(Session::new(
            index_cache_bytes,
            metadata_cache_bytes,
            Arc::new(ObjectStoreRegistry::default()),
        ));
        // Build the lance-namespace catalog seam once (spec.md#lance-chokepoints-catalog).
        let nm = connect_namespace(location, &storage_options, &session).await?;
        let nm_ident = NamespaceIdent::root();
        // spec.md#lance-handle-freshness: refresh window is scheme-keyed. Local-FS
        // manifest reads are microsecond-cheap, so `0` (always-refresh) is
        // essentially free and removes the stale-read window entirely. Object
        // stores have real per-call cost; `5s` caps manifest fetch overhead at
        // acceptable lag for human-driven queries.
        let refresh_after = if config::is_local(location) {
            Duration::ZERO
        } else {
            Duration::from_secs(5)
        };
        let wrapper = store_wrapper(location, index_cache_dir.as_deref());
        let handle = Self {
            open_mode,
            datasets: DatasetSet {
                sessions: OnceCell::new(),
                messages: Mutex::new(CachedDataset::new(
                    open_or_create_via_ns(
                        &nm,
                        &nm_ident,
                        location,
                        sessions::MESSAGES,
                        sessions::message_schema(),
                        &session,
                        &storage_options,
                        wrapper.clone(),
                        open_mode,
                    )
                    .await?,
                    refresh_after,
                )),
                parts: OnceCell::new(),
            },
            retry: RetryPolicy::default(),
            session,
            nm,
            nm_ident,
            storage_options,
            location: location.clone(),
            lazy_refresh_after: refresh_after,
            store_wrapper: wrapper,
        };
        Ok(handle)
    }

    pub fn location(&self) -> &Url {
        &self.location
    }

    /// Read-only view of the `storage_options` the handle was opened with.
    /// `pond status` needs them to instantiate a raw `object_store` client
    /// that can `LIST` the remote bucket for sizing.
    pub fn storage_options(&self) -> &HashMap<String, String> {
        &self.storage_options
    }

    /// Object-store URI for a `pond_sql` export artifact:
    /// `<location>/exports/<name>`. A sibling of the `*.lance` table dirs;
    /// the Directory namespace tracks tables in its `__manifest` table rather
    /// than by listing prefixes, so this prefix is never seen as a table
    /// (lance-namespace-impls dir/manifest.rs). Never `register_table`'d.
    fn export_uri(&self, name: &str) -> String {
        format!(
            "{}/exports/{name}",
            self.location.as_str().trim_end_matches('/')
        )
    }

    /// `ObjectStoreParams` carrying the handle's `storage_options` so raw
    /// object-store opens (export I/O, `table_sizes` listing) inherit the same
    /// credentials/region as the dataset opens. Empty options -> no accessor.
    fn object_store_params(&self) -> ObjectStoreParams {
        static_store_params(&self.storage_options)
    }

    /// Write a `pond_sql` export artifact, reusing the handle's
    /// storage_options so S3 installs inherit the same credentials.
    pub(crate) async fn export_write(&self, name: &str, bytes: &[u8]) -> Result<()> {
        let uri = self.export_uri(name);
        let registry = Arc::new(ObjectStoreRegistry::default());
        let (store, path) =
            ObjectStore::from_uri_and_params(registry, &uri, &self.object_store_params())
                .await
                .with_context(|| format!("failed to open object store for {uri}"))?;
        store
            .put(&path, bytes)
            .await
            .with_context(|| format!("failed to write export {uri}"))?;
        Ok(())
    }

    /// Read a `pond_sql` export artifact back (for the
    /// `pond-sql-export://` MCP resource).
    pub(crate) async fn export_read(&self, name: &str) -> Result<Vec<u8>> {
        let uri = self.export_uri(name);
        let registry = Arc::new(ObjectStoreRegistry::default());
        let (store, path) =
            ObjectStore::from_uri_and_params(registry, &uri, &self.object_store_params())
                .await
                .with_context(|| format!("failed to open object store for {uri}"))?;
        let bytes = store
            .read_one_all(&path)
            .await
            .with_context(|| format!("failed to read export {uri}"))?;
        Ok(bytes.to_vec())
    }

    /// Local filesystem path of an export artifact, when the data dir is
    /// `file://`. The stdio MCP client shares this filesystem, so it can read
    /// the file directly (e.g. duckdb/polars) instead of pulling base64 via
    /// `resources/read`. `None` on object-store installs.
    pub(crate) fn export_local_path(&self, name: &str) -> Option<std::path::PathBuf> {
        if self.location.scheme() != "file" {
            return None;
        }
        let dir = self.location.to_file_path().ok()?;
        Some(dir.join("exports").join(name))
    }

    pub async fn row_counts(&self) -> Result<(usize, usize, usize)> {
        Ok((
            self.count_rows(Table::Sessions).await?,
            self.count_rows(Table::Messages).await?,
            self.count_rows(Table::Parts).await?,
        ))
    }

    /// Insert-only merge: append new rows, never overwrite a matched PK.
    /// Returns rows inserted. The fold lives separately under
    /// `Handle::optimize_table` (spec.md#lance-index-maintenance).
    pub(crate) async fn merge_insert(
        &self,
        table: Table,
        batch: RecordBatch,
        row_count: usize,
    ) -> Result<u64> {
        self.merge_insert_stats(table, batch, row_count)
            .await
            .map(|stats| stats.num_inserted_rows + stats.num_updated_rows)
    }

    /// Insert-only merge that surfaces Lance's full `MergeStats`. Callers that
    /// need bytes written, file count, or OCC retry count (e.g. `pond copy`'s
    /// progress display) use this; the thin wrapper above keeps the
    /// affected-rows return for everyone else.
    pub(crate) async fn merge_insert_stats(
        &self,
        table: Table,
        batch: RecordBatch,
        row_count: usize,
    ) -> Result<MergeStats> {
        self.merge(
            table,
            batch,
            row_count,
            "merge_insert",
            WhenMatched::DoNothing,
            WhenNotMatched::InsertAll,
        )
        .await
    }

    /// Update-only merge: `WhenMatched::UpdateAll` on matched PKs; unmatched
    /// rows dropped. The fold lives separately under `Handle::optimize_table`.
    pub(crate) async fn merge_update(
        &self,
        table: Table,
        batch: RecordBatch,
        row_count: usize,
    ) -> Result<u64> {
        self.merge(
            table,
            batch,
            row_count,
            "merge_update",
            WhenMatched::UpdateAll,
            WhenNotMatched::DoNothing,
        )
        .await
        .map(|stats| stats.num_inserted_rows + stats.num_updated_rows)
    }

    /// The OCC write-commit seam (spec.md#lance-chokepoints-write): every write -
    /// `merge` and the append paths - runs through here. It takes the cached
    /// handle's lock, hands `execute` the latest dataset, commits the dataset
    /// `execute` returns, and keeps the cache coherent - all under retry.
    /// `execute` builds the table-specific builder, runs it, and returns the new
    /// dataset plus its own stats payload; it reruns per OCC attempt, so it owns
    /// what it needs. Write-type specifics (params, stats, tracing) stay with the
    /// caller.
    async fn write_committed<E, Fut, P>(&self, table: Table, execute: E) -> Result<P>
    where
        E: Fn(Arc<Dataset>) -> Fut,
        Fut: std::future::Future<Output = Result<(Dataset, P)>>,
    {
        self.write_committed_with(table, |_| true, execute).await
    }

    /// [`Self::write_committed`] with a retry gate (see
    /// [`Self::retry_lance_filtered`]). `merge_insert` is idempotent on retry
    /// (`WhenMatched::DoNothing` re-reads and no-ops), so it retries everything;
    /// the bare `Append` path passes [`is_commit_conflict`] so a post-commit
    /// transient fault surfaces rather than re-appending into a duplicate.
    async fn write_committed_with<E, Fut, P, R>(
        &self,
        table: Table,
        should_retry: R,
        execute: E,
    ) -> Result<P>
    where
        E: Fn(Arc<Dataset>) -> Fut,
        Fut: std::future::Future<Output = Result<(Dataset, P)>>,
        R: Fn(&anyhow::Error) -> bool,
    {
        self.retry_lance_filtered(table, should_retry, || {
            let execute = &execute;
            async move {
                let mut cached = self.cached(table).await?.lock().await;
                let existing = cached.latest_for_write().await?;
                let (dataset, payload) = execute(Arc::new(existing)).await?;
                cached.replace(dataset);
                Ok(payload)
            }
        })
        .await
    }

    /// Shared merge path for [`Self::merge_insert`] and [`Self::merge_update`].
    /// Returns Lance's `MergeStats` verbatim so the progress layer can read
    /// `bytes_written` / `num_files_written` / `num_attempts` without a second
    /// round-trip; the thin wrappers above project to `u64` for callers that
    /// only need the affected-rows count.
    async fn merge(
        &self,
        table: Table,
        batch: RecordBatch,
        row_count: usize,
        op: &'static str,
        when_matched: WhenMatched,
        when_not_matched: WhenNotMatched,
    ) -> Result<MergeStats> {
        if row_count == 0 {
            return Ok(MergeStats::default());
        }
        let started = Instant::now();
        let result = self
            .write_committed(table, |existing| {
                let batch = batch.clone();
                let when_matched = when_matched.clone();
                let when_not_matched = when_not_matched.clone();
                async move {
                    let schema = batch.schema();
                    let reader = RecordBatchIterator::new([Ok(batch)], schema);
                    let mut builder = MergeInsertBuilder::try_new(existing, Vec::new())?;
                    builder.when_matched(when_matched);
                    builder.when_not_matched(when_not_matched);
                    // pond presents each PK at most once per batch; FirstSeen keeps
                    // the first occurrence rather than failing (Lance's default).
                    builder.source_dedupe_behavior(SourceDedupeBehavior::FirstSeen);
                    // Cleanup is operator-driven via `pond optimize`; the per-commit
                    // auto hook would add a LIST per write on remote backends without
                    // changing the steady-state retention.
                    builder.skip_auto_cleanup(true);
                    let (dataset, stats) = builder
                        .try_build()?
                        .execute_reader(Box::new(reader))
                        .await?;
                    Ok((dataset.as_ref().clone(), stats))
                }
            })
            .await;
        let skipped = result
            .as_ref()
            .map(|s| s.num_skipped_duplicates)
            .unwrap_or(0);
        tracing::info!(
            target: "pond::perf",
            op,
            table = %table.label(),
            rows = row_count,
            elapsed_ms = started.elapsed().as_millis() as u64,
            skipped,
            "merge",
        );
        result
    }

    /// Append a streamed source into `table` under a single commit - the
    /// bandwidth-bound counterpart to [`Self::merge`]. spec.md#session-durable-copy:
    /// rows that cannot collide on the destination (absent sessions) take this
    /// path. `Append` never joins or probes the target, so its cost is the
    /// bytes written, not the per-batch commit + key-scan that `merge_insert`
    /// pays - the fix for store-to-store copy being commit-latency-bound on
    /// remote object stores.
    ///
    /// `make_source` is a *factory*, not a prebuilt stream: a Lance scan stream
    /// is one-shot, so an OCC retry rebuilds it. A single per-call `WriteAccum`
    /// (shared across attempts, NOT fresh per attempt) makes the row/byte/file
    /// fold exact under retries.
    ///
    /// Unlike [`Self::append_batches`] this keeps the retry-everything
    /// `write_committed`: a transient fault during the large streamed upload
    /// almost always precedes the manifest commit (the rebuilt source re-uploads
    /// and the orphaned fragments are GC'd, no duplicate), so failing a full
    /// bulk copy on every transient to close the narrow lost-ack-after-commit
    /// window is the wrong trade. That rare window is surfaced by the copy
    /// verify's duplicate check instead (spec.md#session-movement-complete).
    pub(crate) async fn append_stream<F, Fut>(
        &self,
        table: Table,
        make_source: F,
    ) -> Result<AppendStats>
    where
        F: Fn() -> Fut,
        Fut: std::future::Future<Output = Result<SendableRecordBatchStream>>,
    {
        let cum = Arc::new(WriteAccum::default());
        let attempts = Arc::new(std::sync::atomic::AtomicU32::new(0));
        let started = Instant::now();
        self.write_committed(table, |existing| {
            let make_source = &make_source;
            let cum = cum.clone();
            let attempts = attempts.clone();
            async move {
                attempts.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                let stream = make_source().await?;
                let dataset = InsertBuilder::new(existing)
                    .with_params(&append_write_params())
                    .progress(move |stats| cum.observe(&stats))
                    .execute_stream(stream)
                    .await?;
                Ok((dataset, ()))
            }
        })
        .await?;

        let attempts = attempts.load(std::sync::atomic::Ordering::Relaxed);
        let stats = AppendStats {
            rows: cum.rows(),
            bytes_written: cum.bytes(),
            files_written: cum.files(),
            attempts,
        };
        tracing::info!(
            target: "pond::perf",
            op = "append",
            table = %table.label(),
            rows = stats.rows,
            files = stats.files_written,
            attempts,
            elapsed_ms = started.elapsed().as_millis() as u64,
            "append",
        );
        Ok(stats)
    }

    /// [`Self::append_stream`] for batches pond already holds in memory (the sync
    /// write path) instead of a source-store scan. Row count is taken from the
    /// batches - exact under OCC retry without depending on the progress tick.
    ///
    /// Retries only on a commit *conflict*, not on transient faults: `Append`
    /// has no row-level idempotency, so re-running it after a manifest commit
    /// that landed but whose ack was lost would duplicate the rows. A conflict
    /// proves the commit did not land (re-append is safe); anything else
    /// surfaces and the caller's re-plan-from-current-state re-run heals it
    /// without doubling rows (spec.md#lance-deterministic-pk).
    pub(crate) async fn append_batches(
        &self,
        table: Table,
        batches: Vec<RecordBatch>,
    ) -> Result<AppendStats> {
        let total_rows: u64 = batches.iter().map(|batch| batch.num_rows() as u64).sum();
        if total_rows == 0 {
            return Ok(AppendStats::default());
        }
        let cum = Arc::new(WriteAccum::default());
        let attempts = Arc::new(std::sync::atomic::AtomicU32::new(0));
        let started = Instant::now();
        self.write_committed_with(table, is_commit_conflict, |existing| {
            let cum = cum.clone();
            let attempts = attempts.clone();
            let batches = batches.clone();
            async move {
                attempts.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                let dataset = InsertBuilder::new(existing)
                    .with_params(&append_write_params())
                    .progress(move |stats| cum.observe(&stats))
                    .execute(batches)
                    .await?;
                Ok((dataset, ()))
            }
        })
        .await?;

        let attempts = attempts.load(std::sync::atomic::Ordering::Relaxed);
        let stats = AppendStats {
            rows: total_rows,
            bytes_written: cum.bytes(),
            files_written: cum.files(),
            attempts,
        };
        tracing::info!(
            target: "pond::perf",
            op = "append_batches",
            table = %table.label(),
            rows = stats.rows,
            files = stats.files_written,
            attempts,
            elapsed_ms = started.elapsed().as_millis() as u64,
            "append",
        );
        Ok(stats)
    }

    /// Run the table-local maintenance cycle for the supplied index intents.
    /// Index families fold incrementally via `optimize_indices`
    /// (spec.md#lance-index-maintenance); the two from-scratch exceptions are
    /// the FTS consolidation rebuild at `DELTA_MERGE_THRESHOLD` and the
    /// recreate of a stale address-domain index (`address_index_is_stale`).
    ///
    /// spec.md#substrate 3.7 (`lance-index-maintenance`): indices and compaction
    /// commit independently and use independent retry budgets, so a hot writer
    /// that starves compaction (Rewrite) does not abort the index build
    /// (Update) the operator actually asked for.
    pub async fn optimize_table(
        &self,
        table: Table,
        intents: &[IndexIntent],
        progress: Option<&OptimizeProgressFn>,
        policy: &MaintenancePolicy,
    ) -> TableOptimizeOutcome {
        let compaction = self
            .run_optimize_compact_phase(table, progress, policy)
            .await;
        let indices = self
            .run_optimize_indices_phase(table, intents, progress, policy.fold_thresholds())
            .await;
        TableOptimizeOutcome {
            table,
            indices,
            compaction,
        }
    }

    /// Run only the indices phase for one table. Used by the optimize embed
    /// stage's tail
    /// to fold newly written vectors into the indices without paying the
    /// compaction retry budget while embed itself may still be writing.
    pub async fn optimize_table_indices_only(
        &self,
        table: Table,
        intents: &[IndexIntent],
        progress: Option<&OptimizeProgressFn>,
    ) -> PhaseOutcome {
        // Thresholds 0: this tail-fold path always folds every index; only
        // `pond sync` batches them (`with_scalar_fold_row_threshold` /
        // `with_index_fold_row_threshold`).
        self.run_optimize_indices_phase(
            table,
            intents,
            progress,
            FoldThresholds {
                scalar: 0,
                index: 0,
            },
        )
        .await
    }

    async fn run_optimize_indices_phase(
        &self,
        table: Table,
        intents: &[IndexIntent],
        progress: Option<&OptimizeProgressFn>,
        folds: FoldThresholds,
    ) -> PhaseOutcome {
        if intents.is_empty() {
            return PhaseOutcome::Noop;
        }
        let result = self
            .retry_lance(table, || async {
                let mut guard = self.cached(table).await?.lock().await;
                let mut dataset = guard.latest_for_write().await?;
                let did_work =
                    optimize_table_indices(&mut dataset, intents, table, progress, folds).await?;
                guard.replace(dataset);
                Ok::<_, anyhow::Error>(did_work)
            })
            .await;
        match result {
            Ok(true) => PhaseOutcome::Ok,
            Ok(false) => PhaseOutcome::Noop,
            Err(error) if is_conflict_exhausted(&error) => PhaseOutcome::SkippedConflict,
            Err(error) => PhaseOutcome::Failed(error),
        }
    }

    async fn run_optimize_compact_phase(
        &self,
        table: Table,
        progress: Option<&OptimizeProgressFn>,
        policy: &MaintenancePolicy,
    ) -> PhaseOutcome {
        let result = self
            .retry_lance(table, || async {
                let mut guard = self.cached(table).await?.lock().await;
                let mut dataset = guard.latest_for_write().await?;
                optimize_table_compact(&mut dataset, table, progress, policy).await?;
                guard.replace(dataset);
                Ok::<_, anyhow::Error>(())
            })
            .await;
        match result {
            Ok(()) => PhaseOutcome::Ok,
            Err(error) if is_conflict_exhausted(&error) => PhaseOutcome::SkippedConflict,
            Err(error) => PhaseOutcome::Failed(error),
        }
    }

    /// Every fragment id of `table`, in manifest order.
    pub async fn fragment_ids(&self, table: Table) -> Result<Vec<u64>> {
        Ok(self
            .dataset(table)
            .await?
            .get_fragments()
            .iter()
            .map(|fragment| fragment.id() as u64)
            .collect())
    }

    /// Layout repair (`pond optimize --reencode <table>` / `--full`): rewrite
    /// the given fragments through the re-encoding writer, one commit per
    /// fragment so an interrupted run leaves a valid, partly repaired table.
    /// Returns fragments rewritten.
    pub async fn reencode_fragments(
        &self,
        table: Table,
        fragment_ids: Vec<u64>,
        progress: Option<&OptimizeProgressFn>,
    ) -> Result<usize> {
        emit(
            progress,
            OptimizeEvent::PhaseStart {
                table,
                phase: OptimizePhase::Compact,
                detail: None,
            },
        );
        let started = Instant::now();
        let rewritten = async {
            let mut rewritten = 0;
            for fragment_id in fragment_ids {
                let did_rewrite = self
                    .retry_lance(table, || async {
                        let mut guard = self.cached(table).await?.lock().await;
                        let mut dataset = guard.latest_for_write().await?;
                        let did_rewrite = reencode_fragment(&mut dataset, fragment_id).await?;
                        guard.replace(dataset);
                        Ok::<_, anyhow::Error>(did_rewrite)
                    })
                    .await
                    .with_context(|| {
                        format!("re-encoding {} fragment {fragment_id}", table.label())
                    })?;
                rewritten += usize::from(did_rewrite);
            }
            Ok::<_, anyhow::Error>(rewritten)
        }
        .await;
        emit(
            progress,
            OptimizeEvent::PhaseDone {
                table,
                phase: OptimizePhase::Compact,
                elapsed_ms: started.elapsed().as_millis() as u64,
            },
        );
        rewritten
    }

    /// Fragments of `table` still carrying the tiny-page layout of a pre-#285
    /// binary-copy compaction. Reads each data file's column metadata - one
    /// tail GET per healthy fragment, a second for a legacy one's larger
    /// metadata - so only the on-demand surfaces (`pond optimize`, `pond
    /// status`) call it, never `pond sync`.
    pub async fn legacy_layout(&self, table: Table) -> Result<LegacyLayout> {
        use futures::{StreamExt, TryStreamExt};
        use lance_file::reader::FileReader;
        use lance_io::scheduler::{ScanScheduler, SchedulerConfig};

        let dataset = self.dataset(table).await?;
        let object_store = dataset.object_store(None).await?;
        let scheduler = ScanScheduler::new(
            object_store.clone(),
            SchedulerConfig::max_bandwidth(&object_store),
        );
        let data_dir = dataset.data_dir();
        let probes = dataset.get_fragments().into_iter().map(|fragment| {
            let scheduler = scheduler.clone();
            let data_dir = data_dir.clone();
            async move {
                let metadata = fragment.metadata();
                // Any one data file paged in every column marks the fragment.
                let mut min_column_pages = 0;
                for file in &metadata.files {
                    let path = data_dir.clone().join(file.path.as_str());
                    let reader = scheduler.open_file(&path, &file.file_size_bytes).await?;
                    let footer = FileReader::read_all_metadata(&reader)
                        .await
                        .with_context(|| format!("reading the footer of {}", file.path))?;
                    let file_min = footer
                        .column_infos
                        .iter()
                        .map(|column| column.page_infos.len())
                        .min()
                        .unwrap_or(0);
                    min_column_pages = min_column_pages.max(file_min);
                }
                let stat = fragment_stat(metadata);
                Ok::<_, anyhow::Error>(
                    is_legacy_page_layout(min_column_pages)
                        .then(|| (metadata.id, stat.bytes.unwrap_or(0))),
                )
            }
        });
        let flagged: Vec<Option<(u64, u64)>> = futures::stream::iter(probes)
            .buffer_unordered(LEGACY_LAYOUT_PROBE_CONCURRENCY)
            .try_collect()
            .await?;
        let mut layout = LegacyLayout::default();
        for (fragment_id, bytes) in flagged.into_iter().flatten() {
            layout.fragment_ids.push(fragment_id);
            layout.bytes += bytes;
        }
        layout.fragment_ids.sort_unstable();
        Ok(layout)
    }

    /// Segment count per index name (delta segments share their index's
    /// name), plus the table's physical row count. Reads the cached handle
    /// without a freshness check and the index section from the metadata
    /// cache, so right after an index-status pass it issues no request - the
    /// property the `pond sync` summary relies on.
    pub async fn index_segments(&self, table: Table) -> Result<(Vec<(String, usize)>, u64)> {
        let dataset = self.cached(table).await?.lock().await.dataset.clone();
        let rows = dataset
            .get_fragments()
            .iter()
            .map(|fragment| fragment.metadata().physical_rows.unwrap_or(0) as u64)
            .sum();
        let mut segments: Vec<(String, usize)> = Vec::new();
        for index in dataset.load_indices().await?.iter() {
            match segments.iter_mut().find(|(name, _)| *name == index.name) {
                Some((_, count)) => *count += 1,
                None => segments.push((index.name.clone(), 1)),
            }
        }
        Ok((segments, rows))
    }

    pub async fn rebuild_index(
        &self,
        table: Table,
        intent: &IndexIntent,
        progress: Option<&OptimizeProgressFn>,
    ) -> Result<()> {
        emit(
            progress,
            OptimizeEvent::PhaseStart {
                table,
                phase: OptimizePhase::IndexRebuild,
                detail: Some(intent.name.to_owned()),
            },
        );
        let started = Instant::now();
        let result = self
            .retry_lance(table, || async {
                let mut guard = self.cached(table).await?.lock().await;
                let mut dataset = guard.latest_for_write().await?;
                rebuild_index(&mut dataset, intent, progress, table).await?;
                guard.replace(dataset);
                Ok(())
            })
            .await;
        emit(
            progress,
            OptimizeEvent::PhaseDone {
                table,
                phase: OptimizePhase::IndexRebuild,
                elapsed_ms: started.elapsed().as_millis() as u64,
            },
        );
        result
    }

    /// Lance `cleanup_old_versions` for one table: reclaim files no manifest
    /// within the retention window references. No compaction and no new commit -
    /// it only deletes superseded files, so a retry is idempotent.
    pub async fn cleanup_table_versions(
        &self,
        table: Table,
        older_than: chrono::Duration,
    ) -> Result<()> {
        self.retry_lance(table, || async {
            let mut guard = self.cached(table).await?.lock().await;
            let dataset = guard.latest().await?;
            dataset
                .cleanup_old_versions(older_than, Some(false), Some(false))
                .await
                .with_context(|| format!("cleanup_old_versions failed for {}", table.label()))?;
            Ok(())
        })
        .await
    }

    pub async fn index_status(
        &self,
        table: Table,
        intents: &[IndexIntent],
        indexable_only: bool,
    ) -> Result<Vec<IndexStatus>> {
        let dataset = self.dataset(table).await?;
        index_status(table, &dataset, intents, indexable_only).await
    }

    pub(crate) async fn dataset(&self, table: Table) -> Result<Dataset> {
        let mut cached = self.cached(table).await?.lock().await;
        cached.latest().await
    }
    /// Build a prefiltered `Scanner` for `table`. Composable read entry
    /// point for callers that need to layer extra builder calls
    /// (`full_text_search`, `nearest`) on top of pond's predicate seam.
    /// Routine scans should prefer `Handle::scan`.
    pub(crate) async fn scanner(
        &self,
        table: Table,
        predicate: Option<&Predicate>,
    ) -> Result<lance::dataset::scanner::Scanner> {
        let dataset = self.dataset(table).await?;
        let mut scanner = scanner_with_prefilter(&dataset, predicate)?;
        // Read around a BTree an older pond wrote past the fence: it can miss
        // rows, and a write planned from such a read would append them again.
        if !btrees_written_past_the_fence(&dataset).await?.is_empty() {
            scanner.use_scalar_index(false);
        }
        Ok(scanner)
    }
    /// Single read entry point: prefilter via `predicate`, optionally
    /// project, return the prepared `Scanner` (spec.md#lance-chokepoints-read).
    pub async fn scan(
        &self,
        table: Table,
        opts: ScanOpts<'_>,
    ) -> Result<lance::dataset::scanner::Scanner> {
        let mut scanner = self.scanner(table, opts.predicate).await?;
        if let Some(projection) = opts.projection {
            scanner.project(projection)?;
        }
        Ok(scanner)
    }
    pub(crate) async fn scan_batch(
        &self,
        table: Table,
        predicate: Option<&Predicate>,
        projection: &[&str],
    ) -> Result<RecordBatch> {
        let opts = ScanOpts {
            predicate,
            projection: (!projection.is_empty()).then_some(projection),
        };
        self.scan(table, opts)
            .await?
            .try_into_batch()
            .await
            .context("scan failed")
    }
    pub async fn count_rows(&self, table: Table) -> Result<usize> {
        self.dataset(table)
            .await?
            .count_rows(None)
            .await
            .map_err(Into::into)
    }
    /// Collect the primary-key (`id`) set for `table`. Storage verification
    /// compares these sets across two stores: matching row counts can still
    /// hide divergent membership, so proving a destination is a complete
    /// superset of a source needs the ids, not the cardinalities
    /// (spec.md#substrate, `lance-deterministic-pk`).
    pub async fn collect_ids(&self, table: Table) -> Result<std::collections::HashSet<String>> {
        let batch = self.scan_batch(table, None, &["id"]).await?;
        let ids = batch
            .column_by_name("id")
            .context("scan projection dropped the id column")?
            .as_any()
            .downcast_ref::<StringArray>()
            .context("id column is not Utf8")?;
        Ok(ids.iter().flatten().map(str::to_owned).collect())
    }
    /// Names of every index on `messages` - the vector-index tests read this.
    #[cfg(test)]
    pub(crate) async fn messages_index_names(&self) -> Result<Vec<String>> {
        let dataset = self.dataset(Table::Messages).await?;
        let indices = dataset.load_indices().await?;
        Ok(indices.iter().map(|index| index.name.clone()).collect())
    }

    /// Whether `messages` carries an index named `name`. Manifest-only and
    /// cache-backed (`load_indices` hits the dataset index cache), so it is
    /// cheap enough to gate `Scanner::fast_search` per query: fast-search
    /// returns an empty plan when the index is absent, so the retrievers must
    /// only opt in once it exists.
    pub(crate) async fn messages_has_index(&self, name: &str) -> Result<bool> {
        let dataset = self.dataset(Table::Messages).await?;
        let indices = dataset.load_indices().await?;
        Ok(indices.iter().any(|index| index.name == name))
    }

    /// Whether the `messages` FTS index was built under this binary's stemmer
    /// (`fts_stem_fingerprint`); `true` when the index does not exist yet.
    /// Manifest-only: the config map rides on the already-loaded manifest.
    pub(crate) async fn messages_fts_stemmer_current(&self) -> Result<bool> {
        if !self
            .messages_has_index(sessions::MESSAGES_FTS_INDEX)
            .await?
        {
            return Ok(true);
        }
        Ok(!fts_stemmer_stale(&self.dataset(Table::Messages).await?)?)
    }

    /// Whether `messages` index `name` covers every row - it exists and has no
    /// unindexed tail - so `fast_search` (index-only) is complete. When a
    /// deferred fold has left a tail, the retrievers must omit `fast_search` so
    /// Lance index-probes the folded rows and flat-scans the tail, keeping recall
    /// complete (spec.md#search, fts.md "Index Maintenance"). Manifest-only and
    /// cache-backed, so it is cheap enough to gate `fast_search` per query.
    pub(crate) async fn messages_fast_search_ready(&self, name: &str) -> Result<bool> {
        let dataset = self.dataset(Table::Messages).await?;
        if !dataset
            .load_indices()
            .await?
            .iter()
            .any(|index| index.name == name)
        {
            return Ok(false);
        }
        let unindexed = dataset
            .unindexed_fragments(name)
            .await
            .with_context(|| format!("unindexed_fragments failed for {name}"))?;
        Ok(unindexed.is_empty())
    }

    /// Reclaim cached `_indices/<uuid>` dirs no longer referenced by any table's
    /// manifest. No-op for local stores or a never-populated cache. Best-effort:
    /// a new index version naturally re-fetches, so an over-eager prune only
    /// costs one re-download.
    pub(crate) async fn prune_index_cache(&self, cache_dir: &std::path::Path) {
        if config::is_local(&self.location) {
            return;
        }
        let root = cache_dir.join(store_key(&self.location)).join("indices");
        if !root.exists() {
            return;
        }
        let mut keep = std::collections::HashSet::new();
        for table in [Table::Sessions, Table::Messages, Table::Parts] {
            let Ok(dataset) = self.dataset(table).await else {
                return;
            };
            let Ok(indices) = dataset.load_indices().await else {
                return;
            };
            keep.extend(indices.iter().map(|index| index.uuid.to_string()));
        }
        prune_stale_uuid_dirs(&root, &keep);
    }

    /// Count rows in `table` not yet covered by `index_name`. Manifest-only;
    /// a missing index reports the whole table. Powers `pond status`.
    pub(crate) async fn unindexed_row_count(
        &self,
        table: Table,
        index_name: &str,
    ) -> Result<usize> {
        let dataset = self.dataset(table).await?;
        let fragments = dataset
            .unindexed_fragments(index_name)
            .await
            .with_context(|| format!("unindexed_fragments failed for {}", table.label()))?;
        Ok(fragments
            .iter()
            .map(|fragment| fragment.num_rows().unwrap_or(0))
            .sum())
    }

    /// Which table owns the named index, if any. Used by
    /// `pond optimize --drop-index <name>` to route the drop to the right
    /// dataset without sequentially probing-and-swallowing errors (the prior
    /// loop hid permission/network failures behind "no such index"). Runs the
    /// three `load_indices` calls in parallel; an error here is a real I/O
    /// failure and propagates with context.
    pub(crate) async fn find_index_owner(&self, name: &str) -> Result<Option<Table>> {
        let list = |table: Table| async move {
            let dataset = self.dataset(table).await?;
            let names: Vec<String> = dataset
                .load_indices()
                .await
                .with_context(|| format!("load_indices failed for {}", table.label()))?
                .iter()
                .map(|index| index.name.clone())
                .collect();
            Ok::<_, anyhow::Error>(names)
        };
        let (sessions, messages, parts) = tokio::try_join!(
            list(Table::Sessions),
            list(Table::Messages),
            list(Table::Parts),
        )?;
        for (table, names) in [
            (Table::Sessions, sessions),
            (Table::Messages, messages),
            (Table::Parts, parts),
        ] {
            if names.iter().any(|n| n == name) {
                return Ok(Some(table));
            }
        }
        Ok(None)
    }

    /// Drop the named index: `pond optimize --drop-index`, the `--full` orphan
    /// heal, and the model swap retiring an IVF_SQ whose centroids belong to the
    /// old distance space. Errors with `IndexNotFound` when the index does not
    /// exist; callers decide whether that is a failure.
    pub(crate) async fn drop_index(&self, table: Table, name: &str) -> Result<()> {
        // An absent index stays absent, so retrying it only burns the backoff.
        self.retry_lance_filtered(
            table,
            |error| !is_index_not_found(error),
            || async {
                let mut guard = self.cached(table).await?.lock().await;
                // The fence's repair drops a BTree an older pond wrote past the
                // fence before this does; that removal is the requested drop.
                let repaired = btrees_written_past_the_fence(&guard.latest().await?)
                    .await?
                    .contains(name);
                let mut dataset = guard.latest_for_write().await?;
                if !repaired {
                    dataset.drop_index(name).await.with_context(|| {
                        format!("drop_index({name}) failed for {}", table.label())
                    })?;
                    guard.replace(dataset);
                }
                Ok(())
            },
        )
        .await
    }

    /// Resolve each table's stored location through the namespace catalog
    /// (spec.md#lance-chokepoints-catalog) - no hardcoded `.lance` suffix.
    async fn table_location(&self, table_name: &str) -> Result<String> {
        let request = DescribeTableRequest {
            id: Some(self.nm_ident.as_table_id(table_name)),
            ..Default::default()
        };
        let response = self
            .nm
            .describe_table(request)
            .await
            .with_context(|| format!("failed to describe table {table_name}"))?;
        response
            .location
            .with_context(|| format!("namespace returned no location for table {table_name}"))
    }

    /// Whether the store holds synced data yet. A read-write `open` eagerly
    /// creates only the `messages` dataset; `sessions` and `parts` open lazily
    /// on first use (see `open_with_options`), so `parts`' presence is the "has
    /// been synced" signal - letting read verbs (`pond status`) render an empty
    /// state instead of erroring on the first `parts` describe.
    pub async fn initialized(&self) -> Result<bool> {
        let request = DescribeTableRequest {
            id: Some(self.nm_ident.as_table_id(sessions::PARTS)),
            ..Default::default()
        };
        match self.nm.describe_table(request).await {
            Ok(_) => Ok(true),
            Err(error) if is_namespace_error_code(&error, ErrorCode::TableNotFound) => Ok(false),
            Err(error) => {
                Err(anyhow::Error::from(error)).context("failed to probe table existence")
            }
        }
    }

    /// On-disk byte totals for the three datasets plus the data-dir remainder.
    /// Every byte is sized by listing through Lance's object store
    /// (spec.md#lance-chokepoints-storage), identical for `file://` and `s3://`.
    pub async fn table_sizes(&self) -> Result<TableSizes> {
        let registry = Arc::new(ObjectStoreRegistry::default());
        let params = self.object_store_params();

        let sessions = self
            .listed_size(
                &registry,
                &params,
                &self.table_location(sessions::SESSIONS).await?,
            )
            .await?;
        let messages = self
            .listed_size(
                &registry,
                &params,
                &self.table_location(sessions::MESSAGES).await?,
            )
            .await?;
        let parts = self
            .listed_size(
                &registry,
                &params,
                &self.table_location(sessions::PARTS).await?,
            )
            .await?;
        // `other` is whatever sits under the data-dir root but not in the three
        // tables (config.toml, stray index temp files): root total minus them.
        let root_total = self
            .listed_size(&registry, &params, self.location.as_str())
            .await?;
        let other = root_total.saturating_sub(sessions + messages + parts);
        let sessions_data = self
            .data_liveness(&registry, &params, Table::Sessions, sessions::SESSIONS)
            .await?;
        let messages_data = self
            .data_liveness(&registry, &params, Table::Messages, sessions::MESSAGES)
            .await?;
        let parts_data = self
            .data_liveness(&registry, &params, Table::Parts, sessions::PARTS)
            .await?;
        Ok(TableSizes {
            sessions,
            messages,
            parts,
            other,
            sessions_data,
            messages_data,
            parts_data,
        })
    }

    async fn data_liveness(
        &self,
        registry: &Arc<ObjectStoreRegistry>,
        params: &ObjectStoreParams,
        table: Table,
        table_name: &str,
    ) -> Result<DataLiveness> {
        let location = self.table_location(table_name).await?;
        let data_dir = format!("{}/data", location.trim_end_matches('/'));
        let on_disk = self.listed_size(registry, params, &data_dir).await?;
        let dataset = self.dataset(table).await?;
        let live = dataset
            .get_fragments()
            .iter()
            .try_fold(0u64, |total, fragment| {
                Some(total + fragment_bytes(fragment.metadata())?)
            });
        Ok(DataLiveness { on_disk, live })
    }

    /// Sum `ObjectMeta.size` for every object recursively under `uri`.
    async fn listed_size(
        &self,
        registry: &Arc<ObjectStoreRegistry>,
        params: &ObjectStoreParams,
        uri: &str,
    ) -> Result<u64> {
        let (store, base) = ObjectStore::from_uri_and_params(registry.clone(), uri, params)
            .await
            .with_context(|| format!("failed to open object store for {uri}"))?;
        let mut listing = store.list(Some(base));
        let mut total = 0u64;
        while let Some(meta) = listing.next().await {
            let meta = meta.with_context(|| format!("listing {uri} failed"))?;
            total += meta.size;
        }
        Ok(total)
    }
    async fn cached(&self, table: Table) -> Result<&Mutex<CachedDataset>> {
        match table {
            Table::Sessions => self.sessions_cached().await,
            Table::Messages => Ok(&self.datasets.messages),
            Table::Parts => self.parts_cached().await,
        }
    }

    /// Open `sessions.lance` on first use (spec.md#datasets). The search request
    /// path reads only `messages`; the daemon's background index-cache GC
    /// (`prune_index_cache`) opens this on a `serve`/`mcp` process. Single-flight
    /// via `OnceCell`, like `parts`.
    async fn sessions_cached(&self) -> Result<&Mutex<CachedDataset>> {
        self.lazy_cached(
            &self.datasets.sessions,
            sessions::SESSIONS,
            sessions::session_schema,
        )
        .await
    }

    /// Open `parts.lance` on first use (spec.md#datasets). Single-flight via
    /// `OnceCell`; once initialized, behaves identically to the other two.
    async fn parts_cached(&self) -> Result<&Mutex<CachedDataset>> {
        self.lazy_cached(&self.datasets.parts, sessions::PARTS, sessions::part_schema)
            .await
    }

    /// Shared lazy-open path for the `sessions`/`parts` `OnceCell`s. `schema` is a
    /// thunk so the (local-CPU) schema build happens only on the cold init, not
    /// on every cache hit.
    async fn lazy_cached<'a>(
        &self,
        cell: &'a OnceCell<Mutex<CachedDataset>>,
        table_name: &str,
        schema: fn() -> lance::deps::arrow_schema::SchemaRef,
    ) -> Result<&'a Mutex<CachedDataset>> {
        cell.get_or_try_init(|| async {
            let dataset = open_or_create_via_ns(
                &self.nm,
                &self.nm_ident,
                &self.location,
                table_name,
                schema(),
                &self.session,
                &self.storage_options,
                self.store_wrapper.clone(),
                self.open_mode,
            )
            .await?;
            Ok::<_, anyhow::Error>(Mutex::new(CachedDataset::new(
                dataset,
                self.lazy_refresh_after,
            )))
        })
        .await
    }
    async fn retry_lance<T, Fut, Op>(&self, table: Table, operation: Op) -> Result<T>
    where
        Fut: std::future::Future<Output = Result<T>>,
        Op: FnMut() -> Fut,
    {
        // Default: retry every transient fault (spec.md#lance-retry-jitter).
        self.retry_lance_filtered(table, |_| true, operation).await
    }

    /// Like [`Self::retry_lance`] but `should_retry` gates which errors are
    /// retried. [`Self::append_batches`] passes [`is_commit_conflict`]: a commit
    /// conflict means this writer's commit did NOT land, so re-running the
    /// operation is safe; any other error (notably a transient fault that may
    /// have arrived *after* the manifest commit landed - the lost-ack case) is
    /// surfaced instead of retried, because `Append` has no row-level
    /// idempotency and a blind re-append would duplicate. The caller's
    /// operation re-plans from current state on its own re-run, which is the
    /// idempotent recovery (spec.md#lance-deterministic-pk).
    async fn retry_lance_filtered<T, Fut, Op, R>(
        &self,
        table: Table,
        should_retry: R,
        mut operation: Op,
    ) -> Result<T>
    where
        Fut: std::future::Future<Output = Result<T>>,
        Op: FnMut() -> Fut,
        R: Fn(&anyhow::Error) -> bool,
    {
        let label = table.label();
        // Every write seam runs through here and no read does, so this is where
        // a read-only handle refuses to write, before any attempt.
        anyhow::ensure!(
            self.open_mode == OpenMode::ReadWrite,
            "refusing to write {label}: this process opened the store read-only"
        );
        let mut attempt = 0u8;
        loop {
            attempt = attempt.saturating_add(1);
            let error = match operation().await {
                Ok(value) => return Ok(value),
                Err(error) => error,
            };
            // A failed attempt can leave the snapshot behind another host's commit
            // or its own (spec.md#lance-handle-freshness); an unopened lazy table
            // has none, and opening it here could fail and replace this error.
            let cached = match table {
                Table::Sessions => self.datasets.sessions.get(),
                Table::Messages => Some(&self.datasets.messages),
                Table::Parts => self.datasets.parts.get(),
            };
            if let Some(cached) = cached {
                cached.lock().await.last_refresh = None;
            }
            // `{:#}` walks anyhow's cause chain inline; `%error` (Display)
            // drops everything below the top-level message.
            let error_chain = format!("{error:#}");
            let retryable = should_retry(&error);
            if attempt < self.retry.attempts && retryable {
                let backoff = self.backoff(attempt);
                tracing::warn!(
                    label,
                    attempt,
                    ?backoff,
                    error = %error_chain,
                    "retrying Lance operation"
                );
                tokio::time::sleep(backoff).await;
                continue;
            }
            // A filtered-out error was never retried, so it is not an exhausted
            // retry; the caller reports it.
            if retryable {
                tracing::warn!(
                    label,
                    attempt,
                    error = %error_chain,
                    "Lance operation exhausted retries"
                );
            }
            // spec.md#protocol: surface OCC failures as a typed `conflict`
            // rather than the generic `storage_unavailable` bucket. The
            // chain root is a `lance::Error` (commit-conflict family) when
            // pond's retry layer exhausted because the manifest could not
            // be advanced; everything else (timeouts, IAM, disk) stays
            // `storage_unavailable`.
            if is_commit_conflict(&error) {
                return Err(error.context(ConflictExhausted { attempts: attempt }));
            }
            return Err(error);
        }
    }
    fn backoff(&self, attempt: u8) -> Duration {
        let shift = u32::from(attempt.saturating_sub(1));
        let multiplier = 1u32.checked_shl(shift).unwrap_or(u32::MAX);
        let base = self.retry.initial_backoff.saturating_mul(multiplier);
        // Symmetric +/- `jitter` factor de-correlates concurrent retriers on
        // a contended manifest (spec.md#lance-retry-jitter); clamped to `max_backoff`.
        let factor = (1.0 + self.retry.jitter * (fastrand::f64() * 2.0 - 1.0)).max(0.0);
        base.mul_f64(factor).min(self.retry.max_backoff)
    }
}
/// Compaction phase: plan + amplification veto + execute + `cleanup_old_versions`,
/// one retry block, separate from the indices phase so a lost Rewrite race
/// does not abort index work.
///
/// Vetoes Lance-planned tasks instead of pre-gating on pond fragment math:
/// Lance bins split at index-coverage boundaries, so pond predictions diverge
/// from what Lance actually rewrites (the old run-sum gate latched open and
/// rewrote a 665 MiB tail fragment every 5-min sync). Only whole planned
/// tasks are filtered, so OCC and conflict semantics are untouched.
///
/// spec.md#lance-index-maintenance mandates FRI on by default, but release
/// builds of lance 14 reject `defer_index_remap=true` on stable-row-id
/// datasets (`ensure_frag_reuse_recording_allowed`): recording their
/// row-address moves in a fragment reuse index is debug-build-only, so
/// compaction remaps their BTrees eagerly instead - we only lose the
/// documented concurrency-with-index-build benefit.
async fn optimize_table_compact(
    dataset: &mut Dataset,
    table: Table,
    progress: Option<&OptimizeProgressFn>,
    policy: &MaintenancePolicy,
) -> Result<()> {
    let stats: Vec<FragmentStat> = dataset
        .get_fragments()
        .iter()
        .map(|fragment| fragment_stat(fragment.metadata()))
        .collect();
    let compaction = compaction_options(derived_target_rows(&stats));

    let mut plan = plan_compaction(dataset, &compaction).await?;
    if policy.compaction_fragment_cap > 0 {
        let max_bytes_per_file = compaction
            .max_bytes_per_file
            .and_then(|bytes| u64::try_from(bytes).ok())
            .unwrap_or_default();
        plan.tasks.retain(|task| {
            let task_stats: Vec<FragmentStat> = task.fragments.iter().map(fragment_stat).collect();
            let reason = task_veto_reason(
                &task_stats,
                policy.compaction_fragment_cap,
                compaction.materialize_deletions_threshold,
                compaction.target_rows_per_fragment,
                max_bytes_per_file,
            );
            if let Some(reason) = reason {
                tracing::debug!(
                    target: "pond::perf",
                    table = table.as_str(),
                    fragments = task_stats.len(),
                    reason,
                    "compaction task vetoed",
                );
            }
            reason.is_none()
        });
    }
    if plan.tasks.is_empty() {
        tracing::debug!(
            target: "pond::perf",
            table = table.as_str(),
            "compaction skipped: no task to run",
        );
    } else {
        emit(
            progress,
            OptimizeEvent::PhaseStart {
                table,
                phase: OptimizePhase::Compact,
                detail: None,
            },
        );
        let started = Instant::now();
        let mut completed = Vec::with_capacity(plan.tasks.len());
        for task in plan.compaction_tasks() {
            completed.push(task.execute(dataset).await?);
        }
        commit_compaction(
            dataset,
            completed,
            Arc::new(DatasetIndexRemapperOptions::default()),
            &compaction,
        )
        .await?;
        emit(
            progress,
            OptimizeEvent::PhaseDone {
                table,
                phase: OptimizePhase::Compact,
                elapsed_ms: started.elapsed().as_millis() as u64,
            },
        );
    }

    // Safe GC only. delete_unverified=false keeps Lance's 7-day in-progress
    // guard, so this never races a concurrent writer (spec.md#concurrency); GC
    // runs outside OCC, so the guard is what makes it safe on any backend.
    //
    // Gated: the walk over the version log is round-trip-bound on object stores
    // (~9s measured on the real corpus) and reclaims ~one version per run, so
    // the frequent `pond sync` path amortizes it over `cleanup_interval`
    // commits rather than paying it every sync (`pond optimize`/`pond copy`
    // keep interval 1). Skipping only delays reclaiming old versions - the next
    // due cleanup sweeps the accumulated backlog - so it is always safe.
    if cleanup_due(dataset.version_id(), policy.cleanup_interval) {
        emit(
            progress,
            OptimizeEvent::PhaseStart {
                table,
                phase: OptimizePhase::Cleanup,
                detail: None,
            },
        );
        let started = Instant::now();
        // Lance v7 `cleanup_old_versions` removes orphan files inside
        // `_indices/<uuid>/` but does NOT remove the parent dir, so failed/no-op
        // index merges accumulate empty UUID dirs forever (one inode each).
        // Harmless beyond inode pressure; tracked upstream. No pond-side FS sweep
        // here (spec.md#concurrency: Lance-native maintenance only); the sole
        // sanctioned direct-FS touches are the durability fsyncs inside Lance's
        // wrapper seam (spec.md#local-store-durability) and heal's quarantine
        // renames on an already-failed open (spec.md#local-store-self-heal).
        dataset
            .cleanup_old_versions(policy.cleanup_older_than, Some(false), Some(false))
            .await
            .context("cleanup_old_versions failed during index optimize")?;
        emit(
            progress,
            OptimizeEvent::PhaseDone {
                table,
                phase: OptimizePhase::Cleanup,
                elapsed_ms: started.elapsed().as_millis() as u64,
            },
        );
    }

    Ok(())
}

/// Always `Reencode`, never binary copy: binary copy concatenates the input
/// pages, so every tiny per-sync append survives as its own page, and lance 12
/// reads each page's metadata on every take of a projected column (#285: a
/// 20k-row `sessions` fragment with 2,057 pages/column cost 11,300 GETs per
/// one-row take, 15 after a re-encode). The cost lands on full-table rewrites
/// (write_bench A/B: `messages` ~2.3x slower, `sessions` faster, sync-sized
/// rounds unchanged - docs/benchmarks/results.md). `parts` never binary-copied anyway: lance refuses it for blob columns.
fn compaction_options(target_rows_per_fragment: usize) -> CompactionOptions {
    CompactionOptions {
        target_rows_per_fragment,
        max_bytes_per_file: Some(TARGET_FRAGMENT_BYTES as usize),
        defer_index_remap: false,
        compaction_mode: Some(CompactionMode::Reencode),
        ..CompactionOptions::default()
    }
}

/// Fragments of one table flagged by [`Handle::legacy_layout`], with the
/// data-file bytes a re-encode of them rewrites.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct LegacyLayout {
    pub fragment_ids: Vec<u64>,
    pub bytes: u64,
}

const LEGACY_LAYOUT_MIN_PAGES: usize = 16;
/// Footer reads in flight per table, well under the object store's own
/// request parallelism so a status run leaves room for its other reads.
const LEGACY_LAYOUT_PROBE_CONCURRENCY: usize = 16;

/// Judged on a file's narrowest column: the re-encoding writer flushes a
/// column only at ~8 MiB, so a healthy fragment's narrowest column (ids,
/// roles) holds one page, while binary-copy compaction kept one page per
/// sync append in every column, however wide its rows.
fn is_legacy_page_layout(min_column_pages: usize) -> bool {
    min_column_pages >= LEGACY_LAYOUT_MIN_PAGES
}

/// Rewrite one fragment in place through the re-encoding writer, so a fragment
/// an older binary-copy compaction left with thousands of tiny pages collapses
/// to few. One fragment per task keeps the layout the compaction veto settled.
/// Returns `false` when the fragment is gone (a concurrent compaction took it).
async fn reencode_fragment(dataset: &mut Dataset, fragment_id: u64) -> Result<bool> {
    let Some(fragment) = dataset.get_fragment(fragment_id as usize) else {
        return Ok(false);
    };
    // Unbounded row target: exactly one output per input, byte cap permitting.
    let options = compaction_options(usize::MAX);
    let rewritten = CompactionTask {
        task: TaskData {
            fragments: vec![fragment.metadata().clone()],
        },
        read_version: dataset.version().version,
        options: options.clone(),
    }
    .execute(dataset)
    .await?;
    commit_compaction(
        dataset,
        vec![rewritten],
        Arc::new(DatasetIndexRemapperOptions::default()),
        &options,
    )
    .await?;
    Ok(true)
}

/// Gate for the version-cleanup walk: interval `<= 1` cleans every optimize,
/// else only on an EXACT multiple - so this PACES cleanup, it does not bound the
/// gap. The per-run version step varies, and an even step from an odd version
/// never hits an even interval, so firings can be skipped for long stretches.
/// Safe anyway: each firing sweeps everything older than the retention window. A
/// durable bound needs the last-cleaned version persisted per table (follow-up).
fn cleanup_due(version: u64, interval: u64) -> bool {
    interval <= 1 || version.is_multiple_of(interval)
}

/// Indices phase: create absent indexes, then fold trailing fragments into
/// every existing index via batched `optimize_indices` (append, or merge once a
/// family's delta segments reach `DELTA_MERGE_THRESHOLD`). Returns `true` if
/// anything committed.
async fn optimize_table_indices(
    dataset: &mut Dataset,
    intents: &[IndexIntent],
    table: Table,
    progress: Option<&OptimizeProgressFn>,
    folds: FoldThresholds,
) -> Result<bool> {
    let existing = dataset.load_indices().await?;
    let existing_names: std::collections::HashSet<String> =
        existing.iter().map(|index| index.name.clone()).collect();

    let mut append_indices: Vec<String> = Vec::new();
    let mut did_work = false;

    for intent in intents {
        let exists = existing_names.contains(intent.name);

        if !exists {
            if !intent.trigger.should_create(dataset).await? {
                continue;
            }
            let params = intent.params.build(dataset).await?;
            let index_type = intent.params.index_type();
            tracing::info!(
                index = intent.name,
                column = intent.column,
                "creating Lance index (trigger fired)",
            );
            emit(
                progress,
                OptimizeEvent::PhaseStart {
                    table,
                    phase: OptimizePhase::IndexCreate,
                    detail: Some(intent.name.to_owned()),
                },
            );
            let started = Instant::now();
            dataset
                .create_index_builder(&[intent.column], index_type, params.as_ref())
                .name(intent.name.to_owned())
                .replace(false)
                .progress(lance_progress(progress, table, intent.name))
                .await
                .with_context(|| format!("failed to create index {}", intent.name))?;
            record_fts_stemmer(dataset, intent).await?;
            emit(
                progress,
                OptimizeEvent::PhaseDone {
                    table,
                    phase: OptimizePhase::IndexCreate,
                    elapsed_ms: started.elapsed().as_millis() as u64,
                },
            );
            did_work = true;
            continue;
        }

        // Two self-heals that recreate an existing index from scratch. Address
        // domain: compaction of covered fragments orphans the persisted payload
        // (see `address_index_is_stale`), after which every date-filtered
        // search hard-errors and the incremental fold below cannot repair it -
        // the rewritten `fragment_bitmap` reports no unindexed fragments, so the
        // append is a no-op over the dead zones; this phase runs right after
        // the compaction phase, so damage from this run's own compaction heals
        // in the same `pond sync`/`pond optimize`. Stemmer: an FTS index stamped
        // with another fingerprint, or none - built before the stamp existed -
        // (see `fts_stemmer_fingerprint`) is recreated before any fold could
        // append this binary's stems to it.
        let stale_reason = if intent.params.compaction_orphans_payload()
            && address_index_is_stale(dataset, intent, &existing).await?
        {
            Some("address-domain index references rewritten fragments; recreating it")
        } else if matches!(intent.params, IndexParamsKind::InvertedFtsWord)
            && fts_stemmer_stale(dataset)?
        {
            Some(
                "FTS index was built by an older stemmer; rebuilding it once (seconds locally, \
                 minutes on a remote store) - full-text search may miss some word forms until \
                 this finishes",
            )
        } else {
            None
        };
        if let Some(reason) = stale_reason {
            tracing::warn!(index = intent.name, "{reason}");
            emit(
                progress,
                OptimizeEvent::PhaseStart {
                    table,
                    phase: OptimizePhase::IndexRebuild,
                    detail: Some(intent.name.to_owned()),
                },
            );
            let started = Instant::now();
            rebuild_index(dataset, intent, progress, table).await?;
            emit(
                progress,
                OptimizeEvent::PhaseDone {
                    table,
                    phase: OptimizePhase::IndexRebuild,
                    elapsed_ms: started.elapsed().as_millis() as u64,
                },
            );
            did_work = true;
            continue;
        }

        // A trailing tail (rows written since the last fold) stays fully
        // searchable while deferred: the retrievers drop `fast_search` whenever
        // an index has an unindexed tail, so Lance index-probes the folded rows
        // and flat-scans the tail (spec.md#search, fts.md "Index Maintenance").
        // `DELTA_MERGE_THRESHOLD` keeps the per-fold segment count bounded.
        let unindexed = dataset.unindexed_fragments(intent.name).await?;
        if unindexed.is_empty() {
            continue;
        }
        let tail_rows: usize = unindexed
            .iter()
            .map(|fragment| fragment.num_rows().unwrap_or(0))
            .sum();
        // Batch folds per family so a tiny sync doesn't pay a per-fold cost that
        // dwarfs the delta. Scalar (BTree/bitmap): Lance 7.0.0 rewrites the whole
        // index file per fold (O(index size)); defer until the tail is worth one
        // rewrite - get/count/sql read the deferred tail via scan. FTS + vector
        // (IVF): the fold is a cheap delta append, but each is an S3 round-trip +
        // commit storm; defer until the tail is worth one fold - search
        // flat-scans the deferred tail so recall stays complete either way.
        // `pond optimize`/`pond copy` pass 0 (fold every run).
        let fold_threshold = match intent.params {
            IndexParamsKind::Scalar(_) => folds.scalar,
            IndexParamsKind::InvertedFtsWord | IndexParamsKind::IvfSqCosine { .. } => folds.index,
        };
        if fold_threshold > 0 && tail_rows < fold_threshold {
            tracing::debug!(
                target: "pond::perf",
                index = intent.name,
                tail_rows,
                threshold = fold_threshold,
                "deferring index fold (unindexed tail below threshold)",
            );
            continue;
        }
        // Content-index guard: folding a tail with zero non-null values writes
        // an empty delta segment. For FTS, Lance 7.0.0 reads that segment back
        // with the wrong posting-tail codec (`Default` = VarintDelta vs the
        // metadata-absent default Fixed32), deterministically failing every
        // later merge. For IVF_SQ the segment is readable but always wins
        // `select_segment_for_single_rebalance`, so each later no-op fold
        // writes and discards a full rebuild into a fresh `_indices/<uuid>/`
        // dir - which is exactly what an enabled instance would do to the
        // all-null fragments a disabled peer wrote. The probe is bounded: it
        // reads only the tail fragments the fold itself would read, stops at
        // the first non-null value, and runs only after the fold threshold
        // already passed.
        if matches!(
            intent.params,
            IndexParamsKind::InvertedFtsWord | IndexParamsKind::IvfSqCosine { .. }
        ) && !column_has_values(dataset, intent.presence_column(), &unindexed).await?
        {
            tracing::debug!(
                target: "pond::perf",
                index = intent.name,
                tail_rows,
                "skipping content index fold (tail has no indexable values)",
            );
            continue;
        }
        // Every family folds incrementally via `optimize_indices` (the
        // append/merge batch below) - no full rebuild. BTree rewrites its index
        // file by merging the existing sorted pages with only the new fragments'
        // data; Bitmap/FTS/IVF_SQ accumulate delta segments. None re-scans
        // already-indexed source (spec.md#lance-index-maintenance).
        append_indices.push(intent.name.to_owned());
    }

    if !append_indices.is_empty() {
        // Per-index segment count from the manifest loaded above (delta segments
        // share the intent name). Indices that have piled up
        // `DELTA_MERGE_THRESHOLD` segments fold with `merge` (collapse to one);
        // the rest take the cheap append. Splitting keeps each query reading few
        // segments without paying a consolidation on every tiny fold.
        let segment_count = |name: &str| {
            existing
                .iter()
                .filter(|index| index.name.as_str() == name)
                .count()
        };
        let (consolidate, to_append): (Vec<String>, Vec<String>) = append_indices
            .iter()
            .cloned()
            .partition(|name| segment_count(name) >= DELTA_MERGE_THRESHOLD);
        // FTS delta segments are never merged: Lance 7.0.0's inverted merge
        // has two reproducible defects on real segments - "different posting
        // tail codecs" (a partitionless segment reports the derive-default
        // codec) and an index-out-of-bounds panic in InnerBuilder::merge_from
        // (token ids past the resized posting table; crashed the 5-min cron
        // sync in a loop). At the same threshold a merge would fire, the FTS
        // index instead rebuilds from scratch - the one consolidation path
        // Lance executes correctly. Scalar and vector merges are unaffected.
        let mut fts_rebuilds: Vec<&IndexIntent> = Vec::new();
        let mut to_merge: Vec<String> = Vec::new();
        for name in consolidate {
            let fts_intent = intents.iter().find(|intent| {
                intent.name == name && matches!(intent.params, IndexParamsKind::InvertedFtsWord)
            });
            match fts_intent {
                Some(intent) => fts_rebuilds.push(intent),
                None => to_merge.push(name),
            }
        }

        emit(
            progress,
            OptimizeEvent::PhaseStart {
                table,
                phase: OptimizePhase::IndexAppend,
                detail: Some(append_indices.join(", ")),
            },
        );
        let started = Instant::now();
        if !to_append.is_empty() {
            dataset
                .optimize_indices(&OptimizeOptions::append().index_names(to_append))
                .await
                .context("optimize_indices(append) failed during index optimize")?;
        }
        if !to_merge.is_empty() {
            dataset
                .optimize_indices(
                    &OptimizeOptions::merge(DELTA_MERGE_THRESHOLD).index_names(to_merge),
                )
                .await
                .context("optimize_indices(merge) failed during index optimize")?;
        }
        emit(
            progress,
            OptimizeEvent::PhaseDone {
                table,
                phase: OptimizePhase::IndexAppend,
                elapsed_ms: started.elapsed().as_millis() as u64,
            },
        );
        for intent in &fts_rebuilds {
            emit(
                progress,
                OptimizeEvent::PhaseStart {
                    table,
                    phase: OptimizePhase::IndexRebuild,
                    detail: Some(intent.name.to_owned()),
                },
            );
            let rebuild_started = Instant::now();
            rebuild_index(dataset, intent, progress, table).await?;
            emit(
                progress,
                OptimizeEvent::PhaseDone {
                    table,
                    phase: OptimizePhase::IndexRebuild,
                    elapsed_ms: rebuild_started.elapsed().as_millis() as u64,
                },
            );
        }
        tracing::debug!(
            target: "pond::perf",
            indices = ?append_indices,
            rebuilt = ?fts_rebuilds,
            "folded trailing fragments into indices",
        );
        did_work = true;
    }

    Ok(did_work)
}

/// Staleness probe for an address-domain index: compares the fragment ids the
/// persisted payload actually references (`calculate_included_frags` - one
/// zone-stats row per zone, no data scan) against the live fragment set and
/// the manifest `fragment_bitmap`, across all delta segments sharing the
/// intent name.
///
/// Compaction on stable-row-id datasets never remaps a payload whose family
/// lacks `supports_eager_remap` (every address-domain family but the BTree;
/// lance-14 `optimize.rs` `needs_remapping`, `dataset/index.rs`
/// `remap_indices`): it only rewrites such an index's `fragment_bitmap` to
/// the new fragment ids (lance-table `transaction/index_maintenance.rs`
/// `recalculate_fragment_bitmap`). A rewrite of covered
/// fragments therefore leaves zones pointing at dead ids - `dead_in_payload`,
/// the exact condition behind the query-time "fragment N referenced by an
/// address-domain index result was not found" internal error - while the
/// refreshed bitmap claims new fragments the payload holds no zones for
/// (`claimed_not_held`: silent under-reporting, and `unindexed_fragments`
/// sees nothing to fold). Both tests are load-bearing: a later fold merge
/// drops the dead zones (`merge_segments` filters through
/// `effective_fragment_bitmap`), clearing `dead_in_payload` while the
/// coverage holes remain - observed on the production store as date-filtered
/// searches returning empty with no error. The bitmap alone looks healthy in
/// both directions; only the payload comparison detects either state, and it
/// never fires on healthy appends, creates, or folds (there payload and
/// bitmap coverage always agree).
async fn address_index_is_stale(
    dataset: &Dataset,
    intent: &IndexIntent,
    metas: &[IndexMetadata],
) -> Result<bool> {
    let live: RoaringBitmap = dataset
        .iter_fragments()
        .map(|fragment| fragment.id as u32)
        .collect();
    let mut payload = RoaringBitmap::new();
    let mut claimed_live = RoaringBitmap::new();
    for meta in metas.iter().filter(|meta| meta.name == intent.name) {
        let segment = dataset
            .open_generic_index(intent.column, &meta.uuid, &NoOpMetricsCollector)
            .await
            .with_context(|| format!("staleness probe failed to open index {}", intent.name))?;
        payload |= segment.calculate_included_frags().await?;
        if let Some(effective) = meta.effective_fragment_bitmap(&live) {
            claimed_live |= effective;
        }
    }
    let dead_in_payload = !(&payload - &live).is_empty();
    let claimed_not_held = !(&claimed_live - &payload).is_empty();
    Ok(dead_in_payload || claimed_not_held)
}

/// Fragment-scoped scanner over the non-null rows of `column` - the shared
/// base of the existence probe and the indexable count below.
fn non_null_scanner(
    dataset: &Dataset,
    column: &'static str,
    fragments: &[lance::table::format::Fragment],
) -> Result<lance::dataset::scanner::Scanner> {
    let mut scanner = dataset.scan();
    scanner.with_fragments(fragments.to_vec());
    scanner.filter(&Predicate::IsNotNull(column).to_lance())?;
    Ok(scanner)
}

/// True when any row in `fragments` holds a non-null value for `column`.
/// Existence probe for the FTS fold guard: scans only the given fragments,
/// stops at the first hit (`limit 1`), so its read is a subset of what the
/// fold it gates would read.
async fn column_has_values(
    dataset: &Dataset,
    column: &'static str,
    fragments: &[lance::table::format::Fragment],
) -> Result<bool> {
    let mut scanner = non_null_scanner(dataset, column, fragments)?;
    scanner.project(&[column])?;
    scanner.limit(Some(1), None)?;
    let batch = scanner
        .try_into_batch()
        .await
        .with_context(|| format!("non-null probe on {column} failed"))?;
    Ok(batch.num_rows() > 0)
}

/// Count of rows in `fragments` holding a non-null value for `column`. Serves
/// the indexable status view; fragment-scoped, so bounded by the tail.
async fn column_value_count(
    dataset: &Dataset,
    column: &'static str,
    fragments: &[lance::table::format::Fragment],
) -> Result<usize> {
    let count = non_null_scanner(dataset, column, fragments)?
        .count_rows()
        .await
        .with_context(|| format!("non-null count on {column} failed"))?;
    Ok(count as usize)
}

async fn rebuild_index(
    dataset: &mut Dataset,
    intent: &IndexIntent,
    progress: Option<&OptimizeProgressFn>,
    table: Table,
) -> Result<()> {
    if !intent.trigger.should_create(dataset).await? {
        return Ok(());
    }
    let params = intent.params.build(dataset).await?;
    dataset
        .create_index_builder(
            &[intent.column],
            intent.params.index_type(),
            params.as_ref(),
        )
        .name(intent.name.to_owned())
        .replace(true)
        .progress(lance_progress(progress, table, intent.name))
        .await
        .with_context(|| format!("failed to rebuild index {}", intent.name))?;
    record_fts_stemmer(dataset, intent).await?;
    Ok(())
}

async fn index_status(
    table: Table,
    dataset: &Dataset,
    intents: &[IndexIntent],
    indexable_only: bool,
) -> Result<Vec<IndexStatus>> {
    let existing = dataset.load_indices().await?;
    let existing_names: std::collections::HashSet<String> =
        existing.iter().map(|index| index.name.clone()).collect();
    let total_fragments = dataset.get_fragments().len();
    let total_rows = dataset.count_rows(None).await?;
    let mut statuses = Vec::with_capacity(intents.len());
    for intent in intents {
        let exists = existing_names.contains(intent.name);
        if !exists {
            statuses.push(IndexStatus {
                table,
                intent_name: intent.name.to_owned(),
                fragments_covered: 0,
                unindexed_fragments: total_fragments,
                unindexed_rows: total_rows,
                exists,
                stemmer_current: true,
            });
            continue;
        }
        let unindexed = dataset
            .unindexed_fragments(intent.name)
            .await
            .with_context(|| format!("unindexed_fragments failed for {}", table.label()))?;
        let unindexed_fragments = unindexed.len();
        let mut unindexed_rows: usize = unindexed
            .iter()
            .map(|fragment| fragment.num_rows().unwrap_or(0))
            .sum();
        // Content indexes (FTS, IVF) take in only non-null rows - most message
        // rows carry a null `search_text`/`vector` (tool/system roles), so the
        // raw fragment row count vastly overstates the actionable backlog and
        // an all-null tail (which the FTS fold guard skips) would read as
        // stuck. The indexable view counts what a fold could actually index;
        // opt-in because the count scans the tail, which the per-sync summary
        // must not pay.
        if indexable_only
            && unindexed_rows > 0
            && matches!(
                intent.params,
                IndexParamsKind::InvertedFtsWord | IndexParamsKind::IvfSqCosine { .. }
            )
        {
            unindexed_rows =
                column_value_count(dataset, intent.presence_column(), &unindexed).await?;
        }
        statuses.push(IndexStatus {
            table,
            intent_name: intent.name.to_owned(),
            fragments_covered: total_fragments.saturating_sub(unindexed_fragments),
            unindexed_fragments,
            unindexed_rows,
            exists,
            stemmer_current: !matches!(intent.params, IndexParamsKind::InvertedFtsWord)
                || !fts_stemmer_stale(dataset)?,
        });
    }
    Ok(statuses)
}

/// Diagnostic S3 IO tracing. Inert unless [`io_trace::enable`] is called
/// before the store opens; then a shared `IOTracker` is injected as the
/// object-store wrapper on every dataset read open, counting exactly how many
/// GETs (and bytes, and - under the `io-trace` feature - which paths) each
/// query issues against a remote store. Used by `serve_mem_bench --io-trace`
/// to attribute the per-query S3 request load, and by the `pond get-session` /
/// `get-message` commands under `POND_IO_TRACE=1` in an `io-trace` build.
/// Never armed otherwise.
pub mod io_trace {
    use lance_io::utils::tracking_store::{IOTracker, IoStats};
    use std::sync::{Arc, OnceLock};

    static TRACKER: OnceLock<IOTracker> = OnceLock::new();

    /// Arm tracing. Must run before the store opens so the wrapper is applied
    /// when the datasets' object store is built.
    pub fn enable() {
        let _ = TRACKER.set(IOTracker::default());
    }

    /// The shared tracker as an object-store wrapper, when armed.
    pub(super) fn wrapper() -> Option<Arc<IOTracker>> {
        TRACKER.get().map(|tracker| Arc::new(tracker.clone()))
    }

    /// Read and reset the IO accumulated since the last call.
    pub fn take() -> Option<IoStats> {
        TRACKER.get().map(IOTracker::incremental_stats)
    }

    /// Coarse attribution bucket for an object-store path: which table's data,
    /// which index file, or which piece of table metadata a read landed on.
    /// Shared so every io-trace surface groups the same way.
    #[cfg(feature = "io-trace")]
    #[must_use]
    pub fn bucket(path: &str) -> String {
        if let Some(pos) = path.find("/_indices/") {
            let after = &path[pos + "/_indices/".len()..];
            let file = after.rsplit('/').next().unwrap_or(after);
            format!("index/{file}")
        } else if path.contains("/data/") {
            let table = path.split('/').find(|segment| segment.ends_with(".lance"));
            format!("data/{}", table.unwrap_or("?"))
        } else if path.contains("manifest") || path.contains("/_versions/") {
            "manifest".to_string()
        } else if path.contains("_transactions") {
            "txn".to_string()
        } else {
            path.rsplit('/').next().unwrap_or(path).to_string()
        }
    }

    /// Per-path byte attribution, the one thing the lance-io tracker cannot
    /// give: an `IoRequestRecord` for a `get_ranges` call carries `range: None`,
    /// so its bytes land in the aggregate and nowhere else. This wrapper sits
    /// inside the tracker - the tracker's request records stay the reference
    /// count - and accumulates `(path, method) -> (calls, ranges, bytes)`, which
    /// is what turned "a warm get issues ~9,900 GETs" into "9,652 of them are
    /// 126-byte reads of `sessions.lance` fragments" (#285).
    ///
    /// Diagnostic only, and gated with the `io-trace` feature that arms the rest
    /// of the per-path tracing: a shipped build contains none of it.
    #[cfg(feature = "io-trace")]
    pub mod bytes_by_path {
        use bytes::Bytes;
        use futures::stream::BoxStream;
        use lance_io::object_store::WrappingObjectStore;
        use object_store::list::PaginatedListStore;
        use object_store::path::Path as ObjPath;
        use object_store::{
            CopyOptions, GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta,
            ObjectStore, PutMultipartOptions, PutOptions, PutPayload, PutResult, RenameOptions,
            Result as OsResult,
        };
        use std::collections::BTreeMap;
        use std::ops::Range;
        use std::sync::{Arc, Mutex, OnceLock};

        /// `(calls, ranges, bytes)` for one `(path, method)`.
        pub type Row = (u64, u64, u64);
        type Table = BTreeMap<(String, &'static str), Row>;

        static STATS: OnceLock<Mutex<Table>> = OnceLock::new();

        fn stats() -> &'static Mutex<Table> {
            STATS.get_or_init(|| Mutex::new(Table::new()))
        }

        fn record(path: &ObjPath, method: &'static str, ranges: u64, bytes: u64) {
            let mut guard = stats().lock().unwrap_or_else(|poison| poison.into_inner());
            let entry = guard.entry((path.to_string(), method)).or_insert((0, 0, 0));
            entry.0 += 1;
            entry.1 += ranges;
            entry.2 += bytes;
        }

        /// Read and reset the per-path totals.
        #[must_use]
        pub fn take() -> Vec<((String, &'static str), Row)> {
            let mut guard = stats().lock().unwrap_or_else(|poison| poison.into_inner());
            std::mem::take(&mut *guard).into_iter().collect()
        }

        /// One sampled `(method, offset, length)`.
        pub type Sample = (&'static str, u64, u64);

        /// Per-path cap on sampled ranges: enough to read the shape of a read
        /// (sequential mini-ranges vs. the same offset repeatedly vs. a stride)
        /// without holding a record of every request.
        const SAMPLE_LIMIT: usize = 12;
        static SAMPLES: OnceLock<Mutex<BTreeMap<String, Vec<Sample>>>> = OnceLock::new();

        fn samples() -> &'static Mutex<BTreeMap<String, Vec<Sample>>> {
            SAMPLES.get_or_init(|| Mutex::new(BTreeMap::new()))
        }

        fn sample(path: &ObjPath, method: &'static str, ranges: &[Range<u64>]) {
            let text = path.to_string();
            let mut guard = samples()
                .lock()
                .unwrap_or_else(|poison| poison.into_inner());
            let entry = guard.entry(text).or_default();
            for range in ranges {
                if entry.len() >= SAMPLE_LIMIT {
                    break;
                }
                entry.push((method, range.start, range.end - range.start));
            }
        }

        /// Read and reset the range samples.
        #[must_use]
        pub fn take_samples() -> Vec<(String, Vec<Sample>)> {
            let mut guard = samples()
                .lock()
                .unwrap_or_else(|poison| poison.into_inner());
            std::mem::take(&mut *guard).into_iter().collect()
        }

        #[derive(Debug)]
        pub struct Factory;

        impl WrappingObjectStore for Factory {
            fn wrap(
                &self,
                _store_prefix: &str,
                inner: Arc<dyn ObjectStore>,
            ) -> Arc<dyn ObjectStore> {
                Arc::new(Counting { inner })
            }

            /// Keeps the listing pushdown: this wrapper only counts reads and
            /// delegates every `list*` call to `inner`, so a listing that goes
            /// around it reads the same directory either way.
            fn wrap_paginated(
                &self,
                _store_prefix: &str,
                original: Arc<dyn PaginatedListStore>,
            ) -> Option<Arc<dyn PaginatedListStore>> {
                Some(original)
            }
        }

        #[derive(Debug)]
        struct Counting {
            inner: Arc<dyn ObjectStore>,
        }

        impl std::fmt::Display for Counting {
            fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                write!(f, "ByteCounting({})", self.inner)
            }
        }

        #[async_trait::async_trait]
        impl ObjectStore for Counting {
            async fn get_opts(
                &self,
                location: &ObjPath,
                options: GetOptions,
            ) -> OsResult<GetResult> {
                let head = options.head;
                let result = self.inner.get_opts(location, options).await?;
                // A HEAD reports the whole object as its range but reads no body.
                if head {
                    record(location, "head", 1, 0);
                    return Ok(result);
                }
                let bytes = result.range.end - result.range.start;
                record(location, "get_opts", 1, bytes);
                sample(location, "get_opts", std::slice::from_ref(&result.range));
                Ok(result)
            }

            async fn get_ranges(
                &self,
                location: &ObjPath,
                ranges: &[Range<u64>],
            ) -> OsResult<Vec<Bytes>> {
                let result = self.inner.get_ranges(location, ranges).await?;
                let bytes = result.iter().map(|chunk| chunk.len() as u64).sum();
                record(location, "get_ranges", ranges.len() as u64, bytes);
                sample(location, "get_ranges", ranges);
                Ok(result)
            }

            async fn put_opts(
                &self,
                location: &ObjPath,
                payload: PutPayload,
                opts: PutOptions,
            ) -> OsResult<PutResult> {
                self.inner.put_opts(location, payload, opts).await
            }

            async fn put_multipart_opts(
                &self,
                location: &ObjPath,
                opts: PutMultipartOptions,
            ) -> OsResult<Box<dyn MultipartUpload>> {
                self.inner.put_multipart_opts(location, opts).await
            }

            fn delete_stream(
                &self,
                locations: BoxStream<'static, OsResult<ObjPath>>,
            ) -> BoxStream<'static, OsResult<ObjPath>> {
                self.inner.delete_stream(locations)
            }

            fn list(&self, prefix: Option<&ObjPath>) -> BoxStream<'static, OsResult<ObjectMeta>> {
                self.inner.list(prefix)
            }

            fn list_with_offset(
                &self,
                prefix: Option<&ObjPath>,
                offset: &ObjPath,
            ) -> BoxStream<'static, OsResult<ObjectMeta>> {
                self.inner.list_with_offset(prefix, offset)
            }

            async fn list_with_delimiter(&self, prefix: Option<&ObjPath>) -> OsResult<ListResult> {
                self.inner.list_with_delimiter(prefix).await
            }

            async fn copy_opts(
                &self,
                from: &ObjPath,
                to: &ObjPath,
                opts: CopyOptions,
            ) -> OsResult<()> {
                self.inner.copy_opts(from, to, opts).await
            }

            /// Delegated, not left to the trait default: that degrades a rename
            /// to copy+delete and bypasses `FsyncStore::rename_opts`'s terminal
            /// error on a published commit.
            async fn rename_opts(
                &self,
                from: &ObjPath,
                to: &ObjPath,
                opts: RenameOptions,
            ) -> OsResult<()> {
                self.inner.rename_opts(from, to, opts).await
            }
        }
    }
}

/// On-disk cache for `_indices/*` so a fresh process serves the IVF + FTS index
/// from local disk instead of re-loading it from the object store on every
/// cold-start (spec.md#search). Scoped to `_indices/*` because those files are
/// immutable and UUID-addressed, so a hit is always correct and a new index is
/// an automatic miss; data (served by the rowmap) and manifests (need freshness)
/// pass through. A `WrappingObjectStore`, so it stays inside the object-store
/// layer rather than reaching around it.
pub mod index_cache {
    use object_store::local::LocalFileSystem;
    use object_store::path::Path as ObjPath;
    use object_store::{
        CopyOptions, GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta, ObjectStore,
        ObjectStoreExt, PutMultipartOptions, PutOptions, PutPayload, PutResult, Result as OsResult,
    };
    use std::collections::HashMap;
    use std::ops::Range;
    use std::path::PathBuf;
    use std::sync::{Arc, Mutex};

    use bytes::Bytes;
    use futures::stream::BoxStream;
    use lance_io::object_store::WrappingObjectStore;
    use object_store::list::PaginatedListStore;

    fn is_index_path(location: &ObjPath) -> bool {
        AsRef::<str>::as_ref(location).contains("_indices/")
    }

    /// Drop conditional headers (etag/if-modified): they reference the remote
    /// object and would spuriously fail against the local cache copy.
    fn local_opts(options: &GetOptions) -> GetOptions {
        GetOptions {
            range: options.range.clone(),
            head: options.head,
            ..Default::default()
        }
    }

    /// `WrappingObjectStore` factory: holds the per-store cache root and hands a
    /// `CachingStore` to every dataset open on this store.
    #[derive(Debug)]
    pub struct IndexDiskCache {
        local: Arc<LocalFileSystem>,
        inflight: Arc<Mutex<HashMap<ObjPath, Arc<tokio::sync::Mutex<()>>>>>,
    }

    impl IndexDiskCache {
        /// `LocalFileSystem` requires the prefix to exist, so create it first.
        pub fn new(root: PathBuf) -> std::io::Result<Self> {
            std::fs::create_dir_all(&root)?;
            Ok(Self {
                local: Arc::new(LocalFileSystem::new_with_prefix(&root)?),
                inflight: Arc::new(Mutex::new(HashMap::new())),
            })
        }
    }

    impl WrappingObjectStore for IndexDiskCache {
        fn wrap(&self, _store_prefix: &str, inner: Arc<dyn ObjectStore>) -> Arc<dyn ObjectStore> {
            Arc::new(CachingStore {
                inner,
                local: self.local.clone(),
                inflight: self.inflight.clone(),
            })
        }

        /// Keeps listing pushdown because every `list*` call delegates to
        /// `inner`, so a pushed-down listing reads the same directory either way.
        fn wrap_paginated(
            &self,
            _store_prefix: &str,
            original: Arc<dyn PaginatedListStore>,
        ) -> Option<Arc<dyn PaginatedListStore>> {
            Some(original)
        }
    }

    #[derive(Debug)]
    struct CachingStore {
        inner: Arc<dyn ObjectStore>,
        local: Arc<LocalFileSystem>,
        inflight: Arc<Mutex<HashMap<ObjPath, Arc<tokio::sync::Mutex<()>>>>>,
    }

    impl std::fmt::Display for CachingStore {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            write!(f, "CachingStore({})", self.inner)
        }
    }

    impl CachingStore {
        fn flight_lock(&self, location: &ObjPath) -> Arc<tokio::sync::Mutex<()>> {
            self.inflight
                .lock()
                .unwrap_or_else(|poison| poison.into_inner())
                .entry(location.clone())
                .or_default()
                .clone()
        }

        /// Fetch the whole object once, write it (`LocalFileSystem::put` stages +
        /// renames atomically), then serve the requested range from the copy. The
        /// per-path single-flight coalesces a process's concurrent first reads of
        /// one file into a single fetch; cross-process writes race safely since
        /// the bytes are identical and the rename is atomic.
        async fn populate_and_serve(
            &self,
            location: &ObjPath,
            options: GetOptions,
        ) -> OsResult<GetResult> {
            let lock = self.flight_lock(location);
            let _guard = lock.lock().await;
            let result = self.fetch_under_flight(location, options).await;
            // Drop the entry so the map stays bounded as index versions churn.
            // Unconditionally safe (singleflight idiom): any waiter already holds
            // its own `lock` clone, and a later miss re-creates the entry but
            // finds the file cached.
            self.inflight
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .remove(location);
            result
        }

        async fn fetch_under_flight(
            &self,
            location: &ObjPath,
            options: GetOptions,
        ) -> OsResult<GetResult> {
            if let Ok(result) = self.local.get_opts(location, local_opts(&options)).await {
                return Ok(result);
            }
            let bytes = self.inner.get(location).await?.bytes().await?;
            if self
                .local
                .put(location, PutPayload::from_bytes(bytes))
                .await
                .is_ok()
                && let Ok(result) = self.local.get_opts(location, local_opts(&options)).await
            {
                return Ok(result);
            }
            // Cache write or re-read failed (e.g. disk full): serve from origin.
            self.inner.get_opts(location, options).await
        }
    }

    #[async_trait::async_trait]
    impl ObjectStore for CachingStore {
        async fn get_opts(&self, location: &ObjPath, options: GetOptions) -> OsResult<GetResult> {
            if !is_index_path(location) {
                return self.inner.get_opts(location, options).await;
            }
            match self.local.get_opts(location, local_opts(&options)).await {
                Ok(result) => Ok(result),
                Err(object_store::Error::NotFound { .. }) => {
                    self.populate_and_serve(location, options).await
                }
                Err(_) => self.inner.get_opts(location, options).await,
            }
        }

        async fn put_opts(
            &self,
            location: &ObjPath,
            payload: PutPayload,
            opts: PutOptions,
        ) -> OsResult<PutResult> {
            self.inner.put_opts(location, payload, opts).await
        }

        async fn put_multipart_opts(
            &self,
            location: &ObjPath,
            opts: PutMultipartOptions,
        ) -> OsResult<Box<dyn MultipartUpload>> {
            self.inner.put_multipart_opts(location, opts).await
        }

        async fn get_ranges(
            &self,
            location: &ObjPath,
            ranges: &[Range<u64>],
        ) -> OsResult<Vec<Bytes>> {
            if is_index_path(location) {
                // Through get_opts so the first touch caches the whole object.
                let mut out = Vec::with_capacity(ranges.len());
                for range in ranges {
                    let opts = GetOptions {
                        range: Some(range.clone().into()),
                        ..Default::default()
                    };
                    out.push(self.get_opts(location, opts).await?.bytes().await?);
                }
                return Ok(out);
            }
            self.inner.get_ranges(location, ranges).await
        }

        fn delete_stream(
            &self,
            locations: BoxStream<'static, OsResult<ObjPath>>,
        ) -> BoxStream<'static, OsResult<ObjPath>> {
            self.inner.delete_stream(locations)
        }

        fn list(&self, prefix: Option<&ObjPath>) -> BoxStream<'static, OsResult<ObjectMeta>> {
            self.inner.list(prefix)
        }

        fn list_with_offset(
            &self,
            prefix: Option<&ObjPath>,
            offset: &ObjPath,
        ) -> BoxStream<'static, OsResult<ObjectMeta>> {
            self.inner.list_with_offset(prefix, offset)
        }

        async fn list_with_delimiter(&self, prefix: Option<&ObjPath>) -> OsResult<ListResult> {
            self.inner.list_with_delimiter(prefix).await
        }

        async fn copy_opts(&self, from: &ObjPath, to: &ObjPath, opts: CopyOptions) -> OsResult<()> {
            self.inner.copy_opts(from, to, opts).await
        }
    }

    #[cfg(test)]
    mod tests {
        #![expect(clippy::unwrap_used, reason = "tests fail by panicking")]
        use super::*;
        use object_store::memory::InMemory;

        async fn read(store: &Arc<dyn ObjectStore>, path: &ObjPath) -> Option<Vec<u8>> {
            store
                .get(path)
                .await
                .ok()?
                .bytes()
                .await
                .ok()
                .map(|b| b.to_vec())
        }

        #[tokio::test]
        async fn caches_index_files_and_passes_data_through() {
            let temp = tempfile::tempdir().unwrap();
            let inner: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
            let index_path = ObjPath::from("d/messages.lance/_indices/uuid1/index.idx");
            let data_path = ObjPath::from("d/messages.lance/data/x.lance");
            inner
                .put(&index_path, PutPayload::from_static(b"INDEX"))
                .await
                .unwrap();
            inner
                .put(&data_path, PutPayload::from_static(b"DATA"))
                .await
                .unwrap();

            let cache = IndexDiskCache::new(temp.path().join("indices")).unwrap();
            let store = cache.wrap("test", inner.clone());

            assert_eq!(
                read(&store, &index_path).await.as_deref(),
                Some(&b"INDEX"[..])
            );
            assert_eq!(
                read(&store, &data_path).await.as_deref(),
                Some(&b"DATA"[..])
            );

            // Delete both from the origin. The index file is served from the
            // local cache; the data file (never cached) is now gone.
            inner.delete(&index_path).await.unwrap();
            inner.delete(&data_path).await.unwrap();
            assert_eq!(
                read(&store, &index_path).await.as_deref(),
                Some(&b"INDEX"[..])
            );
            assert_eq!(read(&store, &data_path).await, None);

            // A range read of the cached index slices the local copy.
            let slice = store.get_range(&index_path, 1..4).await.unwrap();
            assert_eq!(slice.as_ref(), b"NDE");
        }
    }
}

/// fsync-on-write wrapper for local stores (spec.md#local-store-durability):
/// `LocalFileSystem` publishes a name (hard_link/rename) without syncing the
/// bytes, so a hard host stop can persist the name over page-cache-only bytes -
/// a zero-byte manifest that permanently poisons the table. This wrapper fsyncs
/// the written file - and on unix its parent directory - after the inner write
/// returns, so every artifact is durable before Lance proceeds to the next
/// step.
pub mod durability {
    use std::fs::File;
    #[cfg(unix)]
    use std::io::ErrorKind;
    use std::ops::Range;
    use std::path::Path as FsPath;
    use std::sync::Arc;

    use bytes::Bytes;
    use futures::stream::BoxStream;
    use lance_io::object_store::WrappingObjectStore;
    use object_store::list::PaginatedListStore;
    use object_store::path::Path as ObjPath;
    use object_store::{
        CopyOptions, GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta, ObjectStore,
        PutMultipartOptions, PutOptions, PutPayload, PutResult, RenameOptions, Result as OsResult,
        UploadPart,
    };

    /// Keeps the `io::Error` reachable as a source. `is_transient_sharing_violation`
    /// classifies by downcasting to it, and on Windows the flush opens the file
    /// for write - the operation that raises ERROR_SHARING_VIOLATION when a
    /// scanner or sibling reader holds the object we just published. Formatting
    /// it into a string here would make that contention unretryable.
    #[derive(Debug, thiserror::Error)]
    #[error("{op} {path}")]
    struct FsyncFailed {
        op: &'static str,
        path: String,
        source: std::io::Error,
    }

    fn durability_error(
        op: &'static str,
        path: &FsPath,
        source: std::io::Error,
    ) -> object_store::Error {
        object_store::Error::Generic {
            store: "fsync-durability",
            source: Box::new(FsyncFailed {
                op,
                path: path.display().to_string(),
                source,
            }),
        }
    }

    /// Flattens a flush failure so the retry classifier cannot see the
    /// `io::Error` through it. Only for a flush that runs AFTER the write is
    /// already published: retrying there re-attempts a version that landed,
    /// which OCC rebases into re-appending rows already committed.
    fn terminal(error: object_store::Error) -> object_store::Error {
        object_store::Error::Generic {
            store: "fsync-durability",
            source: format!("{error}").into(),
        }
    }

    /// fsync the file the write just published plus, on unix, its parent
    /// directory - the file `sync_all` makes the bytes durable, the dir
    /// `sync_all` the name (spec.md#local-store-durability). Fsync failures are
    /// hard errors - a silently no-op durability layer is worse than none - but
    /// a vanished parent dir (concurrent cleanup) is tolerated.
    fn sync_file_and_parent(location: &ObjPath) -> OsResult<()> {
        let local = lance_io::local::to_local_path(location);
        let path = FsPath::new(&local);
        // `FlushFileBuffers` fails with ERROR_ACCESS_DENIED on a read-only
        // handle, where unix happily fsyncs an O_RDONLY fd.
        #[cfg(windows)]
        let opened = File::options().write(true).open(path);
        #[cfg(not(windows))]
        let opened = File::open(path);
        let file = opened.map_err(|e| durability_error("open for fsync", path, e))?;
        file.sync_all()
            .map_err(|e| durability_error("fsync", path, e))?;
        #[cfg(unix)]
        if let Some(parent) = path.parent() {
            // Unix permits fsync on an O_RDONLY directory fd.
            match File::open(parent) {
                Ok(dir) => dir
                    .sync_all()
                    .map_err(|e| durability_error("fsync dir", parent, e))?,
                Err(e) if e.kind() == ErrorKind::NotFound => {}
                Err(e) => return Err(durability_error("open dir for fsync", parent, e)),
            }
        }
        Ok(())
    }

    /// `WrappingObjectStore` factory: stateless, hands an `FsyncStore` to every
    /// dataset open on a local store.
    #[derive(Debug)]
    pub struct FsyncOnWrite;

    impl WrappingObjectStore for FsyncOnWrite {
        fn wrap(&self, _store_prefix: &str, inner: Arc<dyn ObjectStore>) -> Arc<dyn ObjectStore> {
            Arc::new(FsyncStore { inner })
        }

        /// Keeps the listing pushdown. This wrapper only fsyncs after a write
        /// has already been published and hides, rewrites or fails no paths -
        /// every `list*` call delegates to `inner` - so a listing that goes
        /// around it reads the same directory either way.
        fn wrap_paginated(
            &self,
            _store_prefix: &str,
            original: Arc<dyn PaginatedListStore>,
        ) -> Option<Arc<dyn PaginatedListStore>> {
            Some(original)
        }
    }

    #[derive(Debug)]
    struct FsyncStore {
        inner: Arc<dyn ObjectStore>,
    }

    impl std::fmt::Display for FsyncStore {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            write!(f, "FsyncStore({})", self.inner)
        }
    }

    #[async_trait::async_trait]
    impl ObjectStore for FsyncStore {
        async fn put_opts(
            &self,
            location: &ObjPath,
            payload: PutPayload,
            opts: PutOptions,
        ) -> OsResult<PutResult> {
            let result = self.inner.put_opts(location, payload, opts).await?;
            sync_file_and_parent(location)?;
            Ok(result)
        }

        async fn put_multipart_opts(
            &self,
            location: &ObjPath,
            opts: PutMultipartOptions,
        ) -> OsResult<Box<dyn MultipartUpload>> {
            let upload = self.inner.put_multipart_opts(location, opts).await?;
            Ok(Box::new(FsyncUpload {
                inner: upload,
                location: location.clone(),
            }))
        }

        async fn get_opts(&self, location: &ObjPath, options: GetOptions) -> OsResult<GetResult> {
            self.inner.get_opts(location, options).await
        }

        async fn get_ranges(
            &self,
            location: &ObjPath,
            ranges: &[Range<u64>],
        ) -> OsResult<Vec<Bytes>> {
            self.inner.get_ranges(location, ranges).await
        }

        fn delete_stream(
            &self,
            locations: BoxStream<'static, OsResult<ObjPath>>,
        ) -> BoxStream<'static, OsResult<ObjPath>> {
            self.inner.delete_stream(locations)
        }

        fn list(&self, prefix: Option<&ObjPath>) -> BoxStream<'static, OsResult<ObjectMeta>> {
            self.inner.list(prefix)
        }

        fn list_with_offset(
            &self,
            prefix: Option<&ObjPath>,
            offset: &ObjPath,
        ) -> BoxStream<'static, OsResult<ObjectMeta>> {
            self.inner.list_with_offset(prefix, offset)
        }

        async fn list_with_delimiter(&self, prefix: Option<&ObjPath>) -> OsResult<ListResult> {
            self.inner.list_with_delimiter(prefix).await
        }

        async fn copy_opts(&self, from: &ObjPath, to: &ObjPath, opts: CopyOptions) -> OsResult<()> {
            self.inner.copy_opts(from, to, opts).await?;
            sync_file_and_parent(to)?;
            Ok(())
        }

        // Override so a rename keeps the inner store's native (atomic) semantics
        // and we fsync the destination; the trait default would degrade it to
        // copy+delete through our own `copy_opts`.
        async fn rename_opts(
            &self,
            from: &ObjPath,
            to: &ObjPath,
            opts: RenameOptions,
        ) -> OsResult<()> {
            self.inner.rename_opts(from, to, opts).await?;
            // The rename already published the name, so a retry here would
            // re-attempt a landed version.
            sync_file_and_parent(to).map_err(terminal)?;
            Ok(())
        }
    }

    /// Wraps the inner multipart upload so the final object (data and index
    /// files) is fsynced once `complete()` publishes it; parts and abort pass
    /// straight through.
    #[derive(Debug)]
    struct FsyncUpload {
        inner: Box<dyn MultipartUpload>,
        location: ObjPath,
    }

    #[async_trait::async_trait]
    impl MultipartUpload for FsyncUpload {
        fn put_part(&mut self, data: PutPayload) -> UploadPart {
            self.inner.put_part(data)
        }

        async fn complete(&mut self) -> OsResult<PutResult> {
            let result = self.inner.complete().await?;
            sync_file_and_parent(&self.location)?;
            Ok(result)
        }

        async fn abort(&mut self) -> OsResult<()> {
            self.inner.abort().await
        }
    }

    #[cfg(test)]
    mod tests {
        #![expect(clippy::unwrap_used, reason = "tests fail by panicking")]
        use super::*;
        use object_store::ObjectStoreExt;

        // A prefix-less local store, so the paths `obj_path` builds round-trip
        // through `to_local_path`.
        fn wrapped() -> Arc<dyn ObjectStore> {
            let inner: Arc<dyn ObjectStore> = Arc::new(object_store::local::LocalFileSystem::new());
            FsyncOnWrite.wrap("test", inner)
        }

        // `from_absolute_path` rather than trimming a leading `/` by hand: a
        // Windows absolute path has a drive letter and backslashes instead, and
        // this is the constructor whose inverse `to_local_path` is.
        fn obj_path(root: &FsPath, name: &str) -> ObjPath {
            ObjPath::from_absolute_path(root.join(name)).unwrap()
        }

        // The bug this pins: a stringified source made the contention
        // unclassifiable, so a retryable flush failure failed the write.
        #[test]
        fn a_contended_flush_is_retryable_unless_the_write_already_published() {
            let sharing_violation = || std::io::Error::from_raw_os_error(32);
            let classify = |error: object_store::Error| {
                crate::substrate::is_transient_sharing_violation(&anyhow::Error::from(
                    lance::Error::from(error),
                ))
            };
            assert!(classify(durability_error(
                "open for fsync",
                FsPath::new("/store/data.lance"),
                sharing_violation(),
            )));
            assert!(!classify(terminal(durability_error(
                "open for fsync",
                FsPath::new("/store/data.lance"),
                sharing_violation(),
            ))));
        }

        #[tokio::test]
        async fn put_through_wrapper_round_trips_and_lands_on_disk() {
            let temp = tempfile::tempdir().unwrap();
            let store = wrapped();
            let path = obj_path(temp.path(), "sub/dir/manifest");
            store
                .put(&path, PutPayload::from_static(b"DURABLE"))
                .await
                .unwrap();
            // Round-trips through the wrapper...
            let got = store.get(&path).await.unwrap().bytes().await.unwrap();
            assert_eq!(got.as_ref(), b"DURABLE");
            // ...and the fsync targeted the real file `to_local_path` maps to.
            assert_eq!(
                std::fs::read(temp.path().join("sub/dir/manifest")).unwrap(),
                b"DURABLE",
            );
        }

        #[tokio::test]
        async fn multipart_through_wrapper_completes_and_round_trips() {
            let temp = tempfile::tempdir().unwrap();
            let store = wrapped();
            let path = obj_path(temp.path(), "data/part.lance");
            let mut upload = store.put_multipart(&path).await.unwrap();
            upload
                .put_part(PutPayload::from_static(b"AB"))
                .await
                .unwrap();
            upload
                .put_part(PutPayload::from_static(b"CD"))
                .await
                .unwrap();
            upload.complete().await.unwrap();
            let got = store.get(&path).await.unwrap().bytes().await.unwrap();
            assert_eq!(got.as_ref(), b"ABCD");
        }
    }
}

/// Stable filesystem-safe key for a store URL: same URL -> same key, so sibling
/// pond processes share one on-disk cache and distinct stores never collide.
/// Shared by the rowmap (`sessions.rs`), the index disk cache, and the CLI's
/// per-store sync lock / last-sync state files.
pub fn store_key(location: &Url) -> String {
    blake3::hash(location.as_str().as_bytes()).to_hex()[..16].to_owned()
}

/// Reclaim cached `_indices/<uuid>` dirs whose UUID is not in `keep`. Recurses
/// to each `_indices` dir (the bucket prefix varies) and prunes its dead UUID
/// children. Best-effort: unlink-safe on unix, and on Windows a dir a reader
/// still has open simply stays until the next prune.
fn prune_stale_uuid_dirs(dir: &std::path::Path, keep: &std::collections::HashSet<String>) {
    let Ok(entries) = std::fs::read_dir(dir) else {
        return;
    };
    for entry in entries.flatten() {
        let path = entry.path();
        if !path.is_dir() {
            continue;
        }
        if entry.file_name() == "_indices" {
            let Ok(children) = std::fs::read_dir(&path) else {
                continue;
            };
            for child in children.flatten() {
                if child.path().is_dir()
                    && !keep.contains(child.file_name().to_string_lossy().as_ref())
                    && let Err(error) = std::fs::remove_dir_all(child.path())
                {
                    tracing::debug!(
                        %error,
                        path = %child.path().display(),
                        "stale index cache dir not reclaimed; retried on the next prune",
                    );
                }
            }
        } else {
            prune_stale_uuid_dirs(&path, keep);
        }
    }
}

/// The object-store wrapper applied to every dataset open: the fsync-on-write
/// durability wrapper (local stores), the `_indices/*` disk cache (remote
/// stores only, when a cache dir is supplied), and the diagnostic io-trace
/// wrapper. `None` when none is active. The durability and index-cache wrappers
/// are backend-exclusive (local vs remote), so they never coexist.
fn store_wrapper(
    location: &Url,
    index_cache_dir: Option<&std::path::Path>,
) -> Option<Arc<dyn WrappingObjectStore>> {
    let mut wrappers: Vec<Arc<dyn WrappingObjectStore>> = Vec::new();
    // Innermost, wrapping the real store directly: fsync must act on the final
    // on-disk file the moment the inner write publishes its name, before any
    // diagnostic wrapper's post-processing.
    if config::is_local(location) {
        wrappers.push(Arc::new(durability::FsyncOnWrite));
    }
    if let Some(dir) = index_cache_dir
        && !config::is_local(location)
    {
        let root = dir.join(store_key(location)).join("indices");
        match index_cache::IndexDiskCache::new(root) {
            Ok(cache) => wrappers.push(Arc::new(cache)),
            Err(error) => tracing::warn!(%error, "index disk cache disabled; reads hit the store"),
        }
    }
    if let Some(tracker) = io_trace::wrapper() {
        // Inside the tracker, so the tracker's own request records stay the
        // reference count and this one only adds per-path bytes.
        #[cfg(feature = "io-trace")]
        wrappers.push(Arc::new(io_trace::bytes_by_path::Factory));
        wrappers.push(tracker);
    }
    match wrappers.len() {
        0 => None,
        1 => Some(wrappers.remove(0)),
        _ => Some(Arc::new(ChainedWrappingObjectStore::new(wrappers))),
    }
}

/// Open the table at `table_name` via the namespace; on `TableNotFound`,
/// create + initialize it, or fail naming `pond sync` on a read-only open.
/// Schema-checks the on-disk dataset against pond's expectation so a stale
/// data dir surfaces early.
///
/// Probes via `nm.describe_table` directly rather than `DatasetBuilder::from_namespace`:
/// the builder re-wraps an already-`Namespace`-wrapped error
/// (lance `DatasetBuilder::from_namespace`), so going through it would force a
/// chain-walk to classify `TableNotFound`. The direct probe stays at one
/// wrap level and downcasts cleanly. Managed-versioning hookup (REST
/// namespace external-manifest commits) is not wired here; v1 ships
/// Directory v2 only.
#[expect(
    clippy::too_many_arguments,
    reason = "one open seam carries the namespace, schema, cache, credentials, and access mode"
)]
async fn open_or_create_via_ns(
    nm: &Arc<dyn LanceNamespace>,
    nm_ident: &NamespaceIdent,
    location: &Url,
    table_name: &str,
    schema: lance::deps::arrow_schema::SchemaRef,
    session: &Arc<Session>,
    storage_options: &HashMap<String, String>,
    wrapper: Option<Arc<dyn WrappingObjectStore>>,
    open_mode: OpenMode,
) -> Result<Dataset> {
    let table_id = nm_ident.as_table_id(table_name);

    let request = DescribeTableRequest {
        id: Some(table_id.clone()),
        ..Default::default()
    };
    match nm.describe_table(request).await {
        Ok(response) => {
            let table_location = response.location.with_context(|| {
                format!("namespace returned no location for table {table_name}")
            })?;
            let builder = apply_open_params(
                DatasetBuilder::from_uri(&table_location).with_session(session.clone()),
                &wrapper,
                storage_options,
            );
            let mut dataset = match builder.load().await {
                Ok(dataset) => dataset,
                Err(load_error) => {
                    let load_error = anyhow::Error::new(load_error)
                        .context(format!("failed to open table {table_name}"));
                    // A crashed local commit can leave a zero-byte/truncated head
                    // manifest that poisons the table permanently (spec.md#local-store-self-heal);
                    // self-heal by rolling back to the newest fully readable version.
                    // Remote stores never produce this (atomic PUT), so heal is local-only.
                    match config::local_path(&uri_to_url(&table_location)?) {
                        Some(table_root) => {
                            heal_local_dataset(
                                &table_location,
                                &table_root,
                                table_name,
                                session,
                                storage_options,
                                &wrapper,
                                load_error,
                            )
                            .await?
                        }
                        None => return Err(load_error),
                    }
                }
            };
            ensure_current_schema(&mut dataset, schema.as_ref(), table_name, open_mode).await?;
            return Ok(dataset);
        }
        Err(error) => match &error {
            error if is_namespace_error_code(error, ErrorCode::TableNotFound) => {
                if open_mode == OpenMode::ReadOnly {
                    anyhow::bail!(
                        "store has no {table_name} table yet; run `pond sync` (or `pond optimize` on a host with no agent sources) to create it"
                    );
                }
            }
            _ => {
                return Err(anyhow::Error::from(error))
                    .with_context(|| format!("failed to describe table {table_name}"));
            }
        },
    }

    // Create path: pond seeds an empty dataset with the canonical schema so
    // every subsequent open lands on a real Lance dataset, not a phantom.
    let mut write_params = sessions::write_params_for_create();
    write_params.session = Some(session.clone());
    write_params.mode = WriteMode::Create;
    // The wrapper must ride the create write too, or a local store's very first
    // manifest commit escapes fsync (local opens carry a wrapper but no
    // storage_options, so the old `!is_empty()` gate skipped it entirely).
    if wrapper.is_some() || !storage_options.is_empty() {
        write_params.store_params = Some(ObjectStoreParams {
            object_store_wrapper: wrapper.clone(),
            ..static_store_params(storage_options)
        });
    }
    let reader = sessions::empty_reader(schema.clone())?;
    let created = Dataset::write_into_namespace(
        reader,
        nm.clone(),
        table_id.clone(),
        Some(write_params.clone()),
    )
    .await;
    // Created unfenced: its first write fences it (`CachedDataset::latest_for_write`).
    match created {
        Ok(dataset) => Ok(dataset),
        Err(error) => {
            let Some(plain_nm) = plain_copy_namespace(location, storage_options, session).await
            else {
                return Err(error).with_context(|| format!("failed to create table {table_name}"));
            };
            let reader = sessions::empty_reader(schema)?;
            Dataset::write_into_namespace(reader, plain_nm, table_id, Some(write_params))
                .await
                .with_context(|| format!("failed to create table {table_name}"))
        }
    }
}

/// Apply the same session/wrapper/storage-option store params to a
/// `DatasetBuilder` that every pond open uses, so the heal probe and retry open
/// read the store identically to the real open.
fn apply_open_params(
    builder: DatasetBuilder,
    wrapper: &Option<Arc<dyn WrappingObjectStore>>,
    storage_options: &HashMap<String, String>,
) -> DatasetBuilder {
    match wrapper {
        Some(wrapper) => builder.with_store_params(ObjectStoreParams {
            object_store_wrapper: Some(wrapper.clone()),
            ..static_store_params(storage_options)
        }),
        None if !storage_options.is_empty() => {
            builder.with_storage_options(storage_options.clone())
        }
        None => builder,
    }
}

/// Lance's `_versions/` subdirectory name (lance-table commit.rs:70).
const VERSIONS_DIR_NAME: &str = "_versions";
/// Cap on scan-verify probes during a heal walk; a real crash leaves 1-2 bad
/// manifests, so a store needing more is pathological - fall through to the
/// enriched error rather than probe unboundedly.
const HEAL_MAX_PROBES: usize = 32;

/// Parse a `_versions/` manifest filename to its version, following Lance's
/// `ManifestNamingScheme` (lance-table commit.rs:114-153): V2 is a 20-digit
/// `u64::MAX - version`, V1 is the plain version. Returns `None` for detached
/// (`d`-prefixed) manifests and for anything not ending in `.manifest` - which
/// skips prior `.corrupt` quarantines and Lance `.tmp_*` staging leftovers.
fn parse_manifest_version(filename: &str) -> Option<u64> {
    if filename.starts_with('d') {
        return None;
    }
    let stem = filename.strip_suffix(".manifest")?;
    if stem.len() == 20 {
        stem.parse::<u64>().ok().map(|inverted| u64::MAX - inverted)
    } else {
        stem.parse::<u64>().ok()
    }
}

/// Pin-open a specific version and drain a real scan over every column. The
/// pinned open resolves the manifest path deterministically and never lists
/// the directory or reads the poisoned head (lance `DatasetBuilder::with_version`); draining
/// the scan forces data-page reads, which catches a zeroed data file that
/// manifest metadata alone hides. Full projection is load-bearing: a
/// column-update commit (embed's write shape) puts later-added columns in
/// their own per-fragment data files, which a narrower scan would never read
/// (spec.md#local-store-self-heal).
async fn scan_verify_version(
    table_uri: &str,
    version: u64,
    session: &Arc<Session>,
    storage_options: &HashMap<String, String>,
    wrapper: &Option<Arc<dyn WrappingObjectStore>>,
) -> Result<()> {
    let builder = apply_open_params(
        DatasetBuilder::from_uri(table_uri)
            .with_session(session.clone())
            .with_version(version),
        wrapper,
        storage_options,
    );
    let dataset = builder.load().await?;
    let scanner = dataset.scan();
    let mut stream = scanner.try_into_stream().await?;
    while let Some(batch) = stream.next().await {
        batch?;
    }
    Ok(())
}

/// Self-heal a crash-damaged local table: walk `_versions/` head-down to the
/// newest fully readable version, quarantine the unreadable manifests above it
/// (atomic rename to `*.manifest.corrupt`, never delete), then retry the normal
/// open once. Lossless for pond: source histories are truth and the next
/// `pond sync` re-ingests the aborted commit (spec.md#local-store-self-heal).
/// When nothing is quarantinable, returns the original error enriched (Layer 3).
async fn heal_local_dataset(
    table_uri: &str,
    table_root: &std::path::Path,
    table_name: &str,
    session: &Arc<Session>,
    storage_options: &HashMap<String, String>,
    wrapper: &Option<Arc<dyn WrappingObjectStore>>,
    load_error: anyhow::Error,
) -> Result<Dataset> {
    let versions_dir = table_root.join(VERSIONS_DIR_NAME);
    let entries = match std::fs::read_dir(&versions_dir) {
        Ok(entries) => entries,
        Err(_) => {
            return Err(enriched_open_error(
                table_name,
                format!(
                    "open failed and no {} directory exists at {} - not a crash-damaged manifest",
                    VERSIONS_DIR_NAME,
                    versions_dir.display()
                ),
                load_error,
            ));
        }
    };
    let mut manifests: Vec<(u64, PathBuf)> = Vec::new();
    for entry in entries {
        let entry = entry.with_context(|| format!("listing {}", versions_dir.display()))?;
        if let Some(version) = parse_manifest_version(&entry.file_name().to_string_lossy()) {
            manifests.push((version, entry.path()));
        }
    }
    manifests.sort_by_key(|(version, _)| std::cmp::Reverse(*version));
    let Some((_, newest_path)) = manifests.first().cloned() else {
        return Err(enriched_open_error(
            table_name,
            format!(
                "open failed and no manifest files exist under {} - not a crash-damaged manifest",
                versions_dir.display()
            ),
            load_error,
        ));
    };
    let newest_desc = || {
        let name = newest_path
            .file_name()
            .map(|n| n.to_string_lossy().into_owned())
            .unwrap_or_default();
        let bytes = std::fs::metadata(&newest_path).map(|m| m.len()).ok();
        match bytes {
            Some(bytes) => format!("newest manifest {name} ({bytes} bytes)"),
            None => format!("newest manifest {name}"),
        }
    };

    // Walk head-down to the newest fully readable version, collecting the
    // unreadable manifests above it. Rename nothing until a rollback target is
    // confirmed - a half-quarantine on a store we cannot repair is worse.
    let mut doomed: Vec<PathBuf> = Vec::new();
    let mut landed: Option<u64> = None;
    let mut probes = 0usize;
    for (version, path) in &manifests {
        let len = std::fs::metadata(path).map(|m| m.len()).unwrap_or(0);
        // Lance's footer needs >=16 bytes (lance-io `read_metadata_offset`); below that is
        // definitively unreadable, so quarantine it without a probe.
        if len < 16 {
            doomed.push(path.clone());
            continue;
        }
        if probes >= HEAL_MAX_PROBES {
            break;
        }
        probes += 1;
        match scan_verify_version(table_uri, *version, session, storage_options, wrapper).await {
            Ok(()) => {
                landed = Some(*version);
                break;
            }
            Err(_) => doomed.push(path.clone()),
        }
    }

    // No readable version at all (or hit the probe cap): touch nothing.
    let Some(landed_version) = landed else {
        return Err(enriched_open_error(
            table_name,
            format!(
                "{} is unreadable (interrupted commit during a hard host stop) and no older version passed a scan-verify probe; nothing was quarantined",
                newest_desc()
            ),
            load_error,
        ));
    };
    // The head itself is readable: the open failure is not manifest-shaped.
    if doomed.is_empty() {
        return Err(enriched_open_error(
            table_name,
            format!(
                "open failed but the manifest head under {} is readable - not a crash-damaged manifest",
                versions_dir.display()
            ),
            load_error,
        ));
    }

    // Quarantine each unreadable manifest above the rollback target: atomic
    // in-place rename, never delete. A lost-race rename (NotFound) means a
    // concurrent heal already moved it - treat as done and proceed.
    let mut quarantined: Vec<String> = Vec::new();
    for path in &doomed {
        let mut corrupt = path.clone().into_os_string();
        corrupt.push(".corrupt");
        match std::fs::rename(path, &corrupt) {
            Ok(()) => {
                if let Some(name) = path.file_name() {
                    quarantined.push(name.to_string_lossy().into_owned());
                }
            }
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
            Err(error) => {
                // Windows refuses to rename a file another handle holds open,
                // so name that case: opens are short-lived, and the next one
                // heals. Without it this surfaces as a bare os error 5.
                return Err(anyhow::Error::new(error).context(format!(
                    "table {table_name}: failed to quarantine corrupt manifest {}. If another pond process (or a scanner) has it open, close it and re-run - heal retries on the next open.",
                    path.display()
                )));
            }
        }
    }

    // Retry the normal open once; the head is now the rollback target.
    let builder = apply_open_params(
        DatasetBuilder::from_uri(table_uri).with_session(session.clone()),
        wrapper,
        storage_options,
    );
    let dataset = builder.load().await.with_context(|| {
        format!(
            "table {table_name}: open still failed after quarantining {} corrupt manifest(s); restore from a `pond copy` replica or re-run `pond init`",
            quarantined.len()
        )
    })?;

    // Loud one-line notice: warns render on CLI stderr by default (main.rs
    // init_tracing defaults to WARN level).
    tracing::warn!(
        "pond self-healed local table {table_name}: quarantined {} unreadable manifest(s) ({}) to {VERSIONS_DIR_NAME}/*.corrupt and rolled back to version {landed_version}. The interrupted commit's rows are reconstructed on the next `pond sync` from source histories.",
        quarantined.len(),
        quarantined.join(", "),
    );

    Ok(dataset)
}

/// Layer 3: wrap the raw open error with what heal inspected and the concrete
/// recovery, so the caller sees a named fix instead of `Invalid range 0..0`.
/// Never quarantines (the raw error stays in the cause chain).
fn enriched_open_error(
    table_name: &str,
    finding: String,
    load_error: anyhow::Error,
) -> anyhow::Error {
    load_error.context(format!(
        "table {table_name}: {finding}. Restore this store from a `pond copy` replica or re-run `pond init` to re-sync from source histories"
    ))
}

// lance-namespace sometimes nests one `lance::Error::Namespace` inside another
// before the underlying `NamespaceError`; walk the whole `.source()` chain
// rather than only matching the outer variant.
fn is_namespace_error_code(error: &lance::Error, code: ErrorCode) -> bool {
    if !matches!(error, lance::Error::Namespace { .. }) {
        return false;
    }
    std::iter::successors(Some(error as &(dyn std::error::Error + 'static)), |link| {
        link.source()
    })
    .filter_map(|link| link.downcast_ref::<NamespaceError>())
    .any(|inner| inner.code() == code)
}

fn scanner_with_prefilter(
    dataset: &Dataset,
    predicate: Option<&Predicate>,
) -> Result<lance::dataset::scanner::Scanner> {
    let mut scanner = dataset.scan();
    scanner.prefilter(true);
    if let Some(predicate) = predicate {
        let filter = predicate.to_lance();
        if !filter.is_empty() {
            scanner.filter(&filter)?;
        }
    }
    Ok(scanner)
}
/// How the on-disk schema relates to this build's expected schema.
enum SchemaFit {
    Match,
    /// Expected columns absent on disk, every one nullable: the store
    /// predates an additive schema change and upgrades in place.
    MissingNullable(Vec<lance::deps::arrow_schema::Field>),
    /// On-disk columns this build does not know: written by a newer pond.
    /// Reads proceed (scans project known columns; extra ones are inert);
    /// writes against the newer schema fail at the Lance layer, and the fix
    /// is upgrading pond, not editing the store.
    UnknownExtra(Vec<String>),
}

fn classify_schema(
    actual: &lance::deps::arrow_schema::Schema,
    expected: &lance::deps::arrow_schema::Schema,
    table_name: &str,
) -> Result<SchemaFit> {
    use std::collections::BTreeSet;
    let actual_names: BTreeSet<&str> = actual.fields().iter().map(|f| f.name().as_str()).collect();
    let expected_names: BTreeSet<&str> = expected
        .fields()
        .iter()
        .map(|f| f.name().as_str())
        .collect();
    let missing: Vec<_> = expected
        .fields()
        .iter()
        .filter(|f| !actual_names.contains(f.name().as_str()))
        .map(|f| f.as_ref().clone())
        .collect();
    let extra: Vec<String> = actual_names
        .difference(&expected_names)
        .map(|name| (*name).to_owned())
        .collect();
    match (missing.is_empty(), extra.is_empty()) {
        (true, true) => Ok(SchemaFit::Match),
        (false, true) if missing.iter().all(|f| f.is_nullable()) => {
            Ok(SchemaFit::MissingNullable(missing))
        }
        (true, false) => Ok(SchemaFit::UnknownExtra(extra)),
        _ => anyhow::bail!(
            "table {table_name} has columns {actual_names:?} but this pond build expects \
             {expected_names:?}, and the difference is not an additive nullable-column \
             change this build can migrate - upgrade pond, or restore the store from a \
             `pond copy` snapshot taken by the version that wrote it",
        ),
    }
}

/// Open-time schema reconciliation: a store missing this build's known
/// nullable columns is backfilled IN PLACE via `Dataset::add_columns` - the
/// values derive from data already stored, so no re-ingest is ever required
/// (spec.md#session-durable-copy: a rotated source cannot supply rows again).
/// Concurrent openers race benignly: `add_columns` commits through OCC, a
/// losing writer sees a conflict, re-checks out latest, and finds the columns
/// present. A read-only open backfills nothing: a gap a read-write open can
/// fill fails naming `pond sync`, and any other gap fails exactly as it does
/// on a read-write open.
async fn ensure_current_schema(
    dataset: &mut Dataset,
    expected: &lance::deps::arrow_schema::Schema,
    table_name: &str,
    open_mode: OpenMode,
) -> Result<()> {
    use lance::deps::arrow_schema::DataType;
    const MAX_MIGRATION_ATTEMPTS: usize = 3;
    for _ in 0..MAX_MIGRATION_ATTEMPTS {
        let actual = lance::deps::arrow_schema::Schema::from(dataset.schema());
        match classify_schema(&actual, expected, table_name)? {
            SchemaFit::MissingNullable(missing) if open_mode == OpenMode::ReadOnly => {
                // The read-write open's own derivability check, so only a gap
                // `pond sync` can fill names it.
                sessions::column_backfill(table_name, &missing)?;
                let names: Vec<&str> = missing.iter().map(|field| field.name().as_str()).collect();
                anyhow::bail!(
                    "table {table_name} is missing columns {names:?}; run `pond sync` (or `pond optimize` on a host with no agent sources) to backfill them"
                );
            }
            SchemaFit::MissingNullable(missing) => {
                backfill_missing_columns(dataset, table_name, missing).await?;
                continue;
            }
            SchemaFit::Match => {}
            SchemaFit::UnknownExtra(extra) => {
                tracing::warn!(
                    table = table_name,
                    ?extra,
                    "store carries columns unknown to this pond build (written by a newer \
                     version); reads proceed, writes need the newer pond",
                );
            }
        }
        // Catch a vector-dim change (configured `[embeddings].dim` differs
        // from the on-disk vector column width) early with a friendly
        // message. Lance would otherwise reject the next write with an
        // opaque schema-mismatch error inside the `merge_update` path.
        for actual_field in actual.fields() {
            let Some(expected_field) = expected.field_with_name(actual_field.name()).ok() else {
                continue;
            };
            if let (
                DataType::FixedSizeList(_, actual_dim),
                DataType::FixedSizeList(_, expected_dim),
            ) = (actual_field.data_type(), expected_field.data_type())
                && actual_dim != expected_dim
            {
                tracing::warn!(
                    table = table_name,
                    column = actual_field.name(),
                    actual_dim,
                    expected_dim,
                    "embedding dimension differs from config; open proceeds because model swaps are operator-driven",
                );
            }
        }
        return Ok(());
    }
    anyhow::bail!(
        "schema migration for table {table_name} did not converge after \
         {MAX_MIGRATION_ATTEMPTS} attempts (a concurrent writer kept changing \
         the schema); re-run once the other pond process finishes",
    )
}

/// One in-place additive migration pass: derive the missing columns from
/// stored data and commit them via `add_columns` (new column files only, no
/// row rewrites). The recipe - which columns to read and how to derive the
/// values - is consumer knowledge and lives in `sessions::column_backfill`.
async fn backfill_missing_columns(
    dataset: &mut Dataset,
    table_name: &str,
    missing: Vec<lance::deps::arrow_schema::Field>,
) -> Result<()> {
    use lance::dataset::{BatchUDF, NewColumnTransform};
    let names: Vec<&str> = missing.iter().map(|f| f.name().as_str()).collect();
    let sessions::ColumnBackfill {
        read_columns,
        output_schema,
        mapper,
    } = sessions::column_backfill(table_name, &missing)?;
    // A full-column read over a remote store runs minutes; a silent stall
    // reads as a hang, so this one-time event gets a stderr notice (same
    // pattern as the embedding-model download notice in embed.rs).
    let _ = crate::output::line_err(&format!(
        "migrating {table_name}: backfilling {names:?} from stored data (one-time, in place)...",
    ));
    let started = std::time::Instant::now();
    // Boxed: `add_columns`' concrete future is enormous (it embeds DataFusion
    // planner types), and inlining it here overflows rustc's auto-trait
    // solver (E0275) once this future nests inside the open chain.
    // Unfenced on purpose: a backfill builds no index, so a Lance 13 writer
    // after it cannot reach a row-address BTree, and fencing here would let a
    // read verb's open (`pond status`, `pond search`) commit the one-way fence.
    let migration: std::pin::Pin<
        Box<dyn std::future::Future<Output = lance::Result<()>> + Send + '_>,
    > = Box::pin(dataset.add_columns(
        NewColumnTransform::BatchUDF(BatchUDF {
            mapper: Box::new(move |batch| {
                mapper(batch).map_err(|error| lance::Error::io(format!("{error:#}")))
            }),
            output_schema,
            result_checkpoint: None,
        }),
        Some(read_columns),
        None,
    ));
    let result = migration.await;
    match result {
        Ok(()) => {
            let _ = crate::output::line_err(&format!(
                "migrated {table_name} in {:.1}s",
                started.elapsed().as_secs_f64(),
            ));
            Ok(())
        }
        Err(error) => {
            let error = anyhow::Error::from(error);
            if is_commit_conflict(&error) {
                // Another writer migrated (or wrote) concurrently; re-check
                // out latest and let the caller re-classify.
                dataset.checkout_latest().await?;
                Ok(())
            } else {
                Err(error).with_context(|| {
                    format!(
                        "schema backfill failed for {table_name}; the one-time migration \
                         writes new column files, so it needs write access to the store - \
                         re-run `pond sync` with write-capable credentials to complete it",
                    )
                })
            }
        }
    }
}
/// Object-store defaults injected for any non-local pond location. Each key
/// is only set when neither the user-provided key nor its env-var-form alias
/// is already present, so an explicit override in a creds set's `extra`
/// always wins.
/// `aws_unsigned_payload` is gated on a custom endpoint (the marker for
/// S3-compatible stores like Hetzner, MinIO, R2), where the SHA256 payload
/// signature is wasted work the server does not validate.
/// The per-request timeout stays object_store's own (`timeout`, 30 s): one
/// request that needs longer is a design or infra problem to fix (chunk the
/// read, fix the endpoint), not a limit to raise.
fn apply_remote_storage_defaults(options: &mut HashMap<String, String>) {
    fn set_default(options: &mut HashMap<String, String>, aliases: &[&str], value: &str) {
        if aliases
            .iter()
            .any(|alias| options.keys().any(|k| k.eq_ignore_ascii_case(alias)))
        {
            return;
        }
        options.insert(aliases[0].to_owned(), value.to_owned());
    }
    set_default(options, &["pool_idle_timeout"], "300 seconds");
    set_default(options, &["connect_timeout"], "10 seconds");
    let has_custom_endpoint = ["aws_endpoint", "endpoint"]
        .iter()
        .any(|alias| options.keys().any(|k| k.eq_ignore_ascii_case(alias)));
    if has_custom_endpoint {
        set_default(
            options,
            &["aws_unsigned_payload", "unsigned_payload"],
            "true",
        );
    }
}

/// The create-only copy pond falls back to on an S3 backend that rejects
/// Lance's default multipart one, whose part request object_store sends
/// without `Content-Length` (Hetzner answers 411): a plain CopyObject guarded
/// by `If-None-Match`.
const PLAIN_CONDITIONAL_COPY: &str = "header:If-None-Match:*";
const COPY_MODE_KEYS: &[&str] = &["aws_copy_if_not_exists", "copy_if_not_exists"];

/// Whether the copy mode is pond's to pick: an S3 store whose options set none,
/// nor the environment, whose `AWS_*` variables Lance merges in under them.
fn copy_mode_is_ours(location: &Url, options: &HashMap<String, String>) -> bool {
    let names_copy_mode = |key: &str| {
        COPY_MODE_KEYS
            .iter()
            .any(|alias| key.eq_ignore_ascii_case(alias))
    };
    location.scheme() == "s3"
        && !options.keys().any(|key| names_copy_mode(key))
        && !std::env::vars_os().any(|(key, _)| key.to_str().is_some_and(names_copy_mode))
}

/// A fresh probe key under `location`'s `_config-check/` prefix.
fn config_check_uri(location: &Url) -> String {
    format!(
        "{}/_config-check/{}",
        location.as_str().trim_end_matches('/'),
        uuid::Uuid::now_v7(),
    )
}

fn with_plain_copy(options: &HashMap<String, String>) -> HashMap<String, String> {
    let mut options = options.clone();
    options.insert(
        COPY_MODE_KEYS[0].to_owned(),
        PLAIN_CONDITIONAL_COPY.to_owned(),
    );
    options
}

fn static_store_params(options: &HashMap<String, String>) -> ObjectStoreParams {
    ObjectStoreParams {
        storage_options_accessor: (!options.is_empty())
            .then(|| Arc::new(StorageOptionsAccessor::with_static_options(options.clone()))),
        ..Default::default()
    }
}

/// One create-only copy of `path` onto a fresh `<path>.copy` key, the call
/// Lance publishes namespace markers with: its outcome, and whether a second
/// copy over the now-existing key also succeeds.
async fn probe_copy(
    store: &ObjectStore,
    path: &object_store::path::Path,
) -> (object_store::Result<()>, bool) {
    use object_store::{Error as OsError, ObjectStoreExt};
    let copy = object_store::path::Path::from(format!("{path}.copy"));
    let mut first = store.inner.copy_if_not_exists(path, &copy).await;
    // The copy key is fresh, so "exists" with the key present is a retry
    // meeting its own first attempt (a lost ack), not a refusal.
    if matches!(
        first,
        Err(OsError::AlreadyExists { .. } | OsError::Precondition { .. })
    ) && store.inner.head(&copy).await.is_ok()
    {
        first = Ok(());
    }
    let overwrites = first.is_ok() && store.inner.copy_if_not_exists(path, &copy).await.is_ok();
    // Even a copy that errored may have landed (a lost ack).
    let _ = store.inner.delete(&copy).await;
    (first, overwrites)
}

/// A copy outcome Lance's marker cannot work with: the backend refused the
/// request. Without a conditional copy at all (`NotSupported`,
/// `NotImplemented`) the marker falls back to the conditional put, and a fault
/// (a 5xx, a timeout, the network) says nothing about the backend.
fn copy_rejected(outcome: &object_store::Result<()>) -> bool {
    use object_store::Error as OsError;
    match outcome {
        Ok(()) | Err(OsError::NotSupported { .. } | OsError::NotImplemented { .. }) => false,
        Err(OsError::AlreadyExists { .. } | OsError::Precondition { .. }) => true,
        Err(error) => refused_by_backend(error),
    }
}

/// Whether an error is the backend refusing the request: a 4xx other than the
/// transient 408 and 429, or a 501. object_store keeps the status private, so
/// read the first `non-2xx status code: NNN` its request error renders - the
/// response body follows it, and may quote other codes.
fn refused_by_backend(error: &object_store::Error) -> bool {
    let status =
        std::iter::successors(Some(error as &(dyn std::error::Error + 'static)), |error| {
            error.source()
        })
        .find_map(|error| {
            let rendered = error.to_string();
            let (_, rest) = rendered.split_once("non-2xx status code: ")?;
            rest.get(..3)?.parse::<u16>().ok()
        });
    status.is_some_and(|status| {
        ((400..500).contains(&status) && !matches!(status, 408 | 429)) || status == 501
    })
}

/// The namespace to create a table through when this S3 backend rejects
/// Lance's default create-only copy: the same one with
/// [`PLAIN_CONDITIONAL_COPY`]. `None` when the copy mode is not pond's to pick
/// or a fresh probe copies fine, so the failed create had another cause.
async fn plain_copy_namespace(
    location: &Url,
    storage_options: &HashMap<String, String>,
    session: &Arc<Session>,
) -> Option<Arc<dyn LanceNamespace>> {
    use object_store::{ObjectStoreExt, PutPayload};
    if !copy_mode_is_ours(location, storage_options) {
        return None;
    }
    let probe_uri = config_check_uri(location);
    let registry = Arc::new(ObjectStoreRegistry::default());
    let (store, path) = ObjectStore::from_uri_and_params(
        registry,
        &probe_uri,
        &static_store_params(storage_options),
    )
    .await
    .ok()?;
    store
        .inner
        .put(&path, PutPayload::from_static(b"pond copy probe"))
        .await
        .ok()?;
    let (outcome, _) = probe_copy(&store, &path).await;
    let _ = store.inner.delete(&path).await;
    if !copy_rejected(&outcome) {
        return None;
    }
    tracing::info!(
        store = %location,
        "backend rejects Lance's default create-only copy; creating tables with a plain conditional copy",
    );
    connect_namespace(location, &with_plain_copy(storage_options), session)
        .await
        .ok()
}

/// Connect the Directory namespace over `location`. The `root` property is
/// whatever URL the Directory impl understands (`uri_to_url` accepts bare
/// paths and URLs alike); credentials, region and endpoint ride the
/// `storage.<key>` property convention (lance-namespace-impls dir.rs
/// from_properties).
async fn connect_namespace(
    location: &Url,
    storage_options: &HashMap<String, String>,
    session: &Arc<Session>,
) -> Result<Arc<dyn LanceNamespace>> {
    let root = location.as_str().trim_end_matches('/').to_string();
    let mut connect = ConnectBuilder::new("dir")
        .property("root", root)
        .session(session.clone());
    for (key, value) in storage_options {
        connect = connect.property(format!("storage.{key}"), value.clone());
    }
    connect
        .connect()
        .await
        .context("failed to connect lance Directory namespace")
}

fn quoted_string(value: &str) -> String {
    format!("'{}'", value.replace('\'', "''"))
}
fn like_contains(value: &str) -> String {
    let escaped = value
        .replace('\\', "\\\\")
        .replace('%', "\\%")
        .replace('_', "\\_")
        .replace('\'', "''");
    format!("'%{escaped}%'")
}

#[cfg(test)]
mod tests {
    #![expect(
        clippy::expect_used,
        clippy::unwrap_used,
        reason = "tests fail by panicking"
    )]

    use super::*;
    use tempfile::TempDir;

    async fn open_read_only(path: &std::path::Path) -> Result<Handle> {
        Handle::open_with_options_cached(
            &config::url_for_path(path)?,
            HashMap::new(),
            RuntimeCaps::default(),
            None,
            OpenMode::ReadOnly,
        )
        .await
    }

    #[tokio::test]
    async fn read_only_open_missing_store_leaves_nothing() -> Result<()> {
        let temp = TempDir::new()?;
        for path in [temp.path().join("missing"), temp.path().to_path_buf()] {
            let error = open_read_only(&path).await.unwrap_err().to_string();
            assert!(error.contains("no messages table yet"), "{error}");
            assert!(error.contains("pond sync"), "{error}");
            assert_eq!(std::fs::read_dir(temp.path())?.count(), 0);
        }
        Ok(())
    }

    #[tokio::test]
    async fn read_only_lazy_open_missing_tables_leaves_nothing() -> Result<()> {
        let temp = TempDir::new()?;
        Handle::open(&config::url_for_path(temp.path())?).await?;
        let reader = open_read_only(temp.path()).await?;
        for table in [Table::Sessions, Table::Parts] {
            let error = reader.dataset(table).await.unwrap_err().to_string();
            assert!(error.contains("pond sync"), "{error}");
            assert!(error.contains(table.as_str()), "{error}");
            assert!(
                !temp
                    .path()
                    .join(format!("{}.lance", table.as_str()))
                    .exists()
            );
        }
        Ok(())
    }

    #[tokio::test]
    async fn read_only_open_missing_columns_does_not_backfill() -> Result<()> {
        for (table, column, fix) in [
            (Table::Messages, "project", "upgrade pond"),
            (
                Table::Messages,
                "embedding_model",
                "use the pond version that wrote it",
            ),
            (Table::Parts, "tool_name", "run `pond sync`"),
        ] {
            let temp = TempDir::new()?;
            let writer = Handle::open(&config::url_for_path(temp.path())?).await?;
            writer.dataset(Table::Parts).await?;
            drop(writer);
            let uri = temp.path().join(format!("{}.lance", table.as_str()));
            let uri = uri.to_str().unwrap();
            let mut dataset = Dataset::open(uri).await?;
            dataset.drop_columns(&[column]).await?;
            let version = dataset.version_id();
            let result = open_read_only(temp.path()).await;
            let error = if table == Table::Messages {
                result.unwrap_err()
            } else {
                result?.dataset(table).await.unwrap_err()
            }
            .to_string();
            assert!(error.contains(column), "{error}");
            assert!(error.contains(fix), "{error}");
            let unchanged = Dataset::open(uri).await?;
            assert_eq!(unchanged.version_id(), version);
            assert!(
                lance::deps::arrow_schema::Schema::from(unchanged.schema())
                    .field_with_name(column)
                    .is_err()
            );
        }
        Ok(())
    }

    #[tokio::test]
    async fn read_only_handle_refuses_writes() -> Result<()> {
        let temp = TempDir::new()?;
        Handle::open(&config::url_for_path(temp.path())?).await?;
        let reader = open_read_only(temp.path()).await?;
        let version = reader.dataset(Table::Messages).await?.version_id();
        for error in [
            reader
                .drop_index(Table::Messages, "messages_session_id_btree")
                .await
                .unwrap_err(),
            reader
                .cleanup_table_versions(Table::Messages, chrono::Duration::hours(1))
                .await
                .unwrap_err(),
        ] {
            assert!(error.to_string().contains("read-only"), "{error:#}");
        }
        assert_eq!(reader.dataset(Table::Messages).await?.version_id(), version);
        Ok(())
    }

    /// Built as layers, not a bare io error: the matcher has to see through
    /// object_store's box, Lance's box, and the anyhow context.
    #[test]
    fn a_contended_windows_commit_reads_through_the_whole_error_chain() {
        let contended = |raw: i32| {
            let source = object_store::Error::Generic {
                store: "LocalFileSystem",
                source: Box::new(std::io::Error::from_raw_os_error(raw)),
            };
            anyhow::Error::from(lance::Error::from(source)).context("commit sessions")
        };

        // ERROR_SHARING_VIOLATION, ERROR_LOCK_VIOLATION.
        assert!(is_transient_sharing_violation(&contended(32)));
        assert!(is_transient_sharing_violation(&contended(33)));
        // ERROR_ACCESS_DENIED: a real permissions fault, never retried.
        assert!(!is_transient_sharing_violation(&contended(5)));
        assert!(!is_transient_sharing_violation(&anyhow::anyhow!(
            "no io in this chain"
        )));
    }

    #[test]
    fn is_index_error_matches_lance_index_class_through_context() {
        let index_fault = anyhow::Error::from(lance::Error::index(
            "cannot merge inverted index segments with different posting tail codecs",
        ))
        .context("optimize_indices(merge) failed during index optimize");
        assert!(is_index_error(&index_fault));

        let io_fault = anyhow::anyhow!("connection reset").context("optimize_indices failed");
        assert!(!is_index_error(&io_fault));
    }

    #[test]
    fn secret_command_with_space_round_trips() {
        // The command has spaces; with the old Windows `arg(command)` code
        // cmd.exe would receive the whole string MSVCRT-quoted and misparse it.
        // With `raw_arg(format!("/C {command}"))` it receives the raw form.
        // Both Unix (sh -c) and Windows (cmd /C) should produce the word "hello".
        let result = run_secret_command("test", "field", "echo hello").unwrap();
        assert_eq!(result, "hello");
    }

    #[test]
    fn secret_command_with_space_and_quote_round_trips() {
        // The reviewer explicitly required a case with BOTH a space AND a quote.
        // Old Windows `arg(command)` would MSVCRT-escape the quotes, making
        // cmd.exe see a backslash-mangled string. With `raw_arg` it is literal.
        let result = run_secret_command("test2", "q", r#"echo "hello world""#).unwrap();
        // cmd /C echo "hello world" preserves the outer quotes in its output;
        // sh -c 'echo "hello world"' strips them (shell quoting, not echoed).
        #[cfg(windows)]
        assert_eq!(
            result, r#""hello world""#,
            "cmd echo must preserve outer quotes"
        );
        #[cfg(not(windows))]
        assert_eq!(result, "hello world", "sh must strip outer quotes");
    }
    #[test]
    fn prune_keeps_live_uuid_dirs_and_drops_dead_ones() {
        let temp = TempDir::new().unwrap();
        let indices = temp.path().join("bkt/messages.lance/_indices");
        for uuid in ["live", "dead"] {
            std::fs::create_dir_all(indices.join(uuid)).unwrap();
            std::fs::write(indices.join(uuid).join("index.idx"), b"x").unwrap();
        }
        let keep = std::collections::HashSet::from(["live".to_owned()]);
        prune_stale_uuid_dirs(temp.path(), &keep);
        assert!(indices.join("live").exists());
        assert!(!indices.join("dead").exists());
    }

    #[test]
    fn store_wrapper_present_for_local_absent_for_remote() {
        // Local file:// stores get the fsync durability wrapper (no index cache
        // dir, io-trace unarmed); remote stores get nothing here. Not
        // cfg(unix): the wrapper attaches per backend, and a re-added gate
        // would silently un-enforce `local-store-durability` on Windows.
        let local = Url::parse("file:///tmp/pond-wrapper-test").unwrap();
        assert!(store_wrapper(&local, None).is_some());
        for remote in ["memory:///pond-wrapper-test", "s3://bucket/prefix"] {
            let url = Url::parse(remote).unwrap();
            assert!(
                store_wrapper(&url, None).is_none(),
                "remote store must not carry the fsync wrapper: {remote}",
            );
        }
    }

    fn set(scope: Option<&str>) -> CredsSet {
        CredsSet {
            scope: scope.map(str::to_owned),
            access_key_id: Some("AKIA".to_owned()),
            secret_access_key: Some("shh".to_owned()),
            ..CredsSet::default()
        }
    }

    fn opts(resolved: &ResolvedStorage, key: &str) -> Option<String> {
        resolved.options.get(key).cloned()
    }

    #[test]
    fn storage_url_translation_table() {
        // file (Lance's `uri_to_url` appends the trailing slash; `child_uri`
        // trims it downstream)
        let (local_input, local_expected) = if cfg!(windows) {
            ("C:\\srv\\pond", "file:///C:/srv/pond/")
        } else {
            ("/srv/pond", "file:///srv/pond/")
        };
        let local = StorageUrl::parse(local_input).unwrap();
        assert_eq!(local.lance_url().as_str(), local_expected);
        assert!(local.is_local());
        assert!(local.scheme_options.is_empty());
        // s3 passthrough
        let aws = StorageUrl::parse("s3://bucket/prefix").unwrap();
        assert_eq!(aws.lance_url().as_str(), "s3://bucket/prefix");
        assert!(aws.scheme_options.is_empty());
        // s3+https: TLS stays on, virtual-hosted defaults on for domain
        // hosts, region defaults deterministically. The endpoint is
        // assembled at resolve time with the bucket folded into the host
        // (object_store's virtual-hosted convention).
        let fat = StorageUrl::parse("s3+https://nbg1.example.com/my-pond/sub").unwrap();
        assert_eq!(fat.lance_url().as_str(), "s3://my-pond/sub");
        assert_eq!(
            fat.scheme_options,
            vec![
                ("allow_http", "false".to_owned()),
                ("virtual_hosted_style_request", "true".to_owned()),
                ("region", "us-east-1".to_owned()),
            ],
        );
        let resolved = fat.resolve(&BTreeMap::new()).unwrap();
        assert_eq!(
            opts(&resolved, "endpoint").as_deref(),
            Some("https://my-pond.nbg1.example.com"),
        );
        assert_eq!(opts(&resolved, "region").as_deref(), Some("us-east-1"));
        // s3+http on an IP host: allow_http flips, path-style auto-selected
        // (a bucket subdomain on an IP can't resolve), port survives.
        let plain = StorageUrl::parse("s3+http://127.0.0.1:9000/pond").unwrap();
        assert_eq!(plain.lance_url().as_str(), "s3://pond/");
        assert_eq!(plain.scheme_options[0], ("allow_http", "true".to_owned()));
        assert_eq!(
            plain.scheme_options[1],
            ("virtual_hosted_style_request", "false".to_owned()),
        );
        let resolved = plain.resolve(&BTreeMap::new()).unwrap();
        assert_eq!(
            opts(&resolved, "endpoint").as_deref(),
            Some("http://127.0.0.1:9000"),
        );
        // An explicit endpoint in `extra` is the escape hatch and wins.
        let mut pinned = BTreeMap::new();
        pinned.insert(
            "default".to_owned(),
            CredsSet {
                extra: [(
                    "endpoint".to_owned(),
                    "https://pinned.example.com".to_owned(),
                )]
                .into_iter()
                .collect(),
                ..CredsSet::default()
            },
        );
        let resolved = fat.resolve(&pinned).unwrap();
        assert_eq!(
            opts(&resolved, "endpoint").as_deref(),
            Some("https://pinned.example.com"),
        );
        // gs passthrough
        let gcs = StorageUrl::parse("gs://bucket/p").unwrap();
        assert_eq!(gcs.lance_url().as_str(), "gs://bucket/p");
        // az: account folds into options
        let azure = StorageUrl::parse("az://acct/container/p").unwrap();
        assert_eq!(azure.lance_url().as_str(), "az://container/p");
        assert_eq!(
            azure.scheme_options,
            vec![("account_name", "acct".to_owned())]
        );
        // tests-only schemes pass through untouched
        let shared = StorageUrl::parse("shared-memory://pond-test-x/").unwrap();
        assert_eq!(shared.lance_url().as_str(), "shared-memory://pond-test-x/");
    }

    #[test]
    fn storage_url_rejects_bad_shapes() {
        // RFC 3986 userinfo is a leak class, never accepted.
        let err = StorageUrl::parse("s3+https://user:pass@host/bucket")
            .expect_err("userinfo must be rejected")
            .to_string();
        assert!(
            err.contains("creds"),
            "error must name the alternative: {err}"
        );
        // Missing bucket.
        assert!(StorageUrl::parse("s3+https://host").is_err());
        assert!(StorageUrl::parse("az://acct").is_err());
        // Unknown scheme names the grammar.
        let err = StorageUrl::parse("ftp://host/x")
            .expect_err("ftp")
            .to_string();
        assert!(err.contains("s3+https"), "got: {err}");
        // Unrecognized query params die loudly.
        let err = StorageUrl::parse("s3://b/p?regoin=x")
            .expect_err("typo")
            .to_string();
        assert!(err.contains("regoin"), "got: {err}");
        // Query params on local / in-memory schemes die just as loudly -
        // no silent carry into the URL Lance opens.
        let err = StorageUrl::parse("memory://x?creds=y")
            .expect_err("memory query")
            .to_string();
        assert!(err.contains("query params"), "got: {err}");
        let err = StorageUrl::parse("file:///x?creds=y")
            .expect_err("file query")
            .to_string();
        assert!(err.contains("query params"), "got: {err}");
        // `?` in a bare path is a filename character, not a query.
        assert!(StorageUrl::parse("/tmp/a?b").is_ok());
    }

    /// `child_uri` hands Lance a native `C:\...` path for a local store, which
    /// only works because `uri_to_url` reads a one-letter scheme as a drive.
    #[cfg(windows)]
    #[test]
    fn child_uri_round_trips_a_windows_drive_path() {
        let store = StorageUrl::parse(r"C:\srv\pond").unwrap();
        let child = crate::config::child_uri(store.lance_url(), "sessions.lance");
        assert!(child.starts_with(r"C:\srv\pond\"), "got: {child}");
        assert!(StorageUrl::parse(&child).is_ok(), "got: {child}");
    }

    #[test]
    fn storage_url_refuses_windows_network_paths() {
        for input in [
            r"\\fileserver\share\pond",
            "file://fileserver/share/pond",
            // A share wearing the extended-length prefix is still a share.
            r"\\?\UNC\fileserver\share\pond",
        ] {
            let err = StorageUrl::parse(input)
                .expect_err("a network path must be refused at the seam")
                .to_string();
            assert!(err.contains("Windows network path"), "got: {err}");
        }
        // An extended-length *local* path is refused too, but for its own
        // reason - calling it a network path would be a lie.
        let err = StorageUrl::parse(r"\\?\C:\srv\pond")
            .expect_err("extended-length paths are refused")
            .to_string();
        assert!(err.contains("extended-length"), "got: {err}");
        assert!(!err.contains("network path"), "got: {err}");

        // Drive letters are not network paths, in either slash direction, and
        // neither is a hostless `file://` URL - nor `localhost`, which RFC 8089
        // makes equivalent to one.
        assert!(StorageUrl::parse("file:///C:/srv/pond").is_ok());
        assert!(StorageUrl::parse("file://localhost/srv/pond").is_ok());
        #[cfg(windows)]
        {
            assert!(StorageUrl::parse(r"C:\srv\pond").is_ok());
            assert!(StorageUrl::parse("C:/srv/pond").is_ok());
            // Forward-slash UNC is UNC too, but only on Windows: on unix
            // `//host/share` is an ordinary absolute path.
            assert!(StorageUrl::parse("//fileserver/share/pond").is_err());
        }
    }

    #[test]
    fn storage_url_canonicalizes_ports_and_keeps_percent_encoding() {
        // Default port strips so scope matching can't split on `:443`.
        let with_port = StorageUrl::parse("s3+https://host:443/bucket/p").unwrap();
        let without = StorageUrl::parse("s3+https://host/bucket/p").unwrap();
        assert_eq!(with_port.canonical(), without.canonical());
        // Non-default port survives into the assembled endpoint.
        let odd = StorageUrl::parse("s3+https://host:8443/bucket").unwrap();
        let resolved = odd.resolve(&BTreeMap::new()).unwrap();
        assert_eq!(
            resolved.options.get("endpoint").map(String::as_str),
            Some("https://bucket.host:8443"),
        );
        // Percent-encoded prefix passes through to the Lance URL verbatim.
        let encoded = StorageUrl::parse("s3+https://host/bucket/pre%20fix").unwrap();
        assert_eq!(encoded.lance_url().as_str(), "s3://bucket/pre%20fix");
    }

    #[test]
    fn query_params_strip_and_apply_over_set_fields() {
        let mut creds = BTreeMap::new();
        creds.insert(
            "default".to_owned(),
            CredsSet {
                region: Some("from-set".to_owned()),
                virtual_hosted_style_request: Some(false),
                ..set(None)
            },
        );
        let url = StorageUrl::parse(
            "s3+https://host/bucket/p?region=from-query&virtual_hosted_style_request=true",
        )
        .unwrap();
        assert_eq!(
            StorageUrl::parse(url.connection_url().as_str()).unwrap(),
            url
        );
        // Stripped before Lance sees the URL.
        assert_eq!(url.lance_url().as_str(), "s3://bucket/p");
        assert!(url.canonical().query().is_none());
        let resolved = url.resolve(&creds).unwrap();
        // Assembly precedence: scheme < set < query.
        assert_eq!(opts(&resolved, "region").as_deref(), Some("from-query"));
        assert_eq!(
            opts(&resolved, "virtual_hosted_style_request").as_deref(),
            Some("true"),
        );
        // virtual_hosted=true (query) -> the bucket rides in the endpoint host.
        assert_eq!(
            opts(&resolved, "endpoint").as_deref(),
            Some("https://bucket.host"),
        );
    }

    #[test]
    fn scope_matching_binds_by_longest_prefix_at_segment_boundaries() {
        let mut creds = BTreeMap::new();
        creds.insert("all".to_owned(), set(None));
        creds.insert("bucket".to_owned(), set(Some("s3+https://host/pond/")));
        creds.insert("deep".to_owned(), set(Some("s3+https://host/pond/sub")));

        let bind = |input: &str| {
            StorageUrl::parse(input)
                .unwrap()
                .resolve(&creds)
                .unwrap()
                .binding
        };
        // Longest match wins.
        assert_eq!(
            bind("s3+https://host/pond/sub/x"),
            CredsBinding::Set {
                name: "deep".to_owned(),
                via: BindVia::Scope
            },
        );
        assert_eq!(
            bind("s3+https://host/pond/other"),
            CredsBinding::Set {
                name: "bucket".to_owned(),
                via: BindVia::Scope
            },
        );
        // Segment boundary: `/pond` does not match `/pond-2`.
        assert_eq!(
            bind("s3+https://host/pond-2"),
            CredsBinding::Set {
                name: "all".to_owned(),
                via: BindVia::CatchAll
            },
        );
        // No cross-scheme normalization: the scoped sets don't match s3://.
        assert_eq!(
            bind("s3://pond/sub"),
            CredsBinding::Set {
                name: "all".to_owned(),
                via: BindVia::CatchAll
            },
        );
        // Default-port spelling matches the portless scope.
        assert_eq!(
            bind("s3+https://host:443/pond/x"),
            CredsBinding::Set {
                name: "bucket".to_owned(),
                via: BindVia::Scope
            },
        );
        // `?creds=` pointer beats every scope...
        assert_eq!(
            bind("s3+https://host/pond/sub/x?creds=all"),
            CredsBinding::Set {
                name: "all".to_owned(),
                via: BindVia::Pointer
            },
        );
        // ...and a pointer to a missing set is an error, not a fallback.
        let err = StorageUrl::parse("s3://b/p?creds=nope")
            .unwrap()
            .resolve(&creds)
            .expect_err("missing set")
            .to_string();
        assert!(err.contains("creds=nope"), "got: {err}");

        // No sets at all -> ambient chain; local URLs skip resolution.
        let empty = BTreeMap::new();
        assert_eq!(
            StorageUrl::parse("s3://b/p")
                .unwrap()
                .resolve(&empty)
                .unwrap()
                .binding,
            CredsBinding::Ambient,
        );
        assert_eq!(
            StorageUrl::parse("/srv/pond")
                .unwrap()
                .resolve(&creds)
                .unwrap()
                .binding,
            CredsBinding::NotApplicable,
        );
    }

    #[test]
    fn unmatched_sets_are_reported_only_on_remote_invocations() {
        let mut creds = BTreeMap::new();
        creds.insert("used".to_owned(), set(Some("s3://bucket/")));
        creds.insert("idle".to_owned(), set(Some("s3://other/")));

        let remote = StorageUrl::parse("s3://bucket/p")
            .unwrap()
            .resolve(&creds)
            .unwrap();
        assert_eq!(unmatched_creds_sets(&[&remote], &creds), vec!["idle"]);

        // A purely local invocation must not nag about remote-only sets.
        let local = StorageUrl::parse("/srv/pond")
            .unwrap()
            .resolve(&creds)
            .unwrap();
        assert!(unmatched_creds_sets(&[&local], &creds).is_empty());
    }

    #[test]
    fn secrets_materialize_from_file_and_command() {
        let dir = TempDir::new().unwrap();
        let key_path = dir.path().join("key");
        std::fs::write(&key_path, "from-file\n").unwrap();
        let mut creds = BTreeMap::new();
        creds.insert(
            "default".to_owned(),
            CredsSet {
                access_key_id_file: Some(key_path),
                // Two trailing newlines: exactly one is stripped.
                secret_access_key_command: Some(
                    if cfg!(windows) {
                        "echo from-command&echo."
                    } else {
                        "printf 'from-command\\n\\n'"
                    }
                    .to_owned(),
                ),
                ..CredsSet::default()
            },
        );
        let url = StorageUrl::parse("s3://bucket/p").unwrap();
        let resolved = url.resolve(&creds).unwrap();
        assert_eq!(
            opts(&resolved, "access_key_id").as_deref(),
            Some("from-file")
        );
        assert_eq!(
            opts(&resolved, "secret_access_key").as_deref(),
            Some(if cfg!(windows) {
                "from-command\r\n"
            } else {
                "from-command\n"
            }),
        );

        // A failing command surfaces its text and exit status.
        let mut failing = BTreeMap::new();
        failing.insert(
            "default".to_owned(),
            CredsSet {
                secret_access_key_command: Some("exit 3".to_owned()),
                ..CredsSet::default()
            },
        );
        let err = url
            .resolve(&failing)
            .expect_err("command must fail")
            .to_string();
        assert!(err.contains("exit 3"), "got: {err}");

        // The command cache: one subprocess per command text per process.
        let marker = dir.path().join("runs");
        let command = format!("echo run >> {} && echo secret", marker.display());
        let mut counted = BTreeMap::new();
        counted.insert(
            "default".to_owned(),
            CredsSet {
                secret_access_key_command: Some(command),
                ..CredsSet::default()
            },
        );
        url.resolve(&counted).unwrap();
        url.resolve(&counted).unwrap();
        let runs = std::fs::read_to_string(&marker).unwrap();
        assert_eq!(runs.lines().count(), 1, "command must run exactly once");
    }

    #[test]
    fn check_errors_classify_by_kind_and_binding() {
        let auth_error = || object_store::Error::Unauthenticated {
            path: "k".to_owned(),
            source: "denied".into(),
        };
        let bound = CredsBinding::Set {
            name: "work".to_owned(),
            via: BindVia::Scope,
        };
        // Auth-class error with a bound set names the set...
        match classify_check_error(auth_error(), &bound, "put") {
            CheckFailure::Auth { set, .. } => assert_eq!(set, "work"),
            other => panic!("want Auth, got {other:?}"),
        }
        // ...and without one, points at the (empty) ambient chain.
        assert!(matches!(
            classify_check_error(auth_error(), &CredsBinding::Ambient, "put"),
            CheckFailure::NoCreds { .. },
        ));
        let denied = object_store::Error::PermissionDenied {
            path: "k".to_owned(),
            source: "403".into(),
        };
        assert!(matches!(
            classify_check_error(denied, &bound, "put"),
            CheckFailure::Auth { .. },
        ));
        // Anything else is I/O, set or no set.
        let missing = object_store::Error::NotFound {
            path: "k".to_owned(),
            source: "404".into(),
        };
        assert!(matches!(
            classify_check_error(missing, &bound, "get"),
            CheckFailure::Io { .. },
        ));
        // Lance wraps an empty-creds chain as a `Generic` error, never the
        // typed `Unauthenticated`; the rendered `CredentialsNotLoaded` is the
        // signal. Bound -> Auth (the set is wrong), unbound -> NoCreds.
        let no_creds = || object_store::Error::Generic {
            store: "S3",
            source: "Failed to get AWS credentials: CredentialsNotLoaded".into(),
        };
        assert!(matches!(
            classify_check_error(no_creds(), &bound, "put"),
            CheckFailure::Auth { .. },
        ));
        assert!(matches!(
            classify_check_error(no_creds(), &CredsBinding::Ambient, "put"),
            CheckFailure::NoCreds { .. },
        ));
    }

    #[test]
    fn concise_cause_strips_upstream_noise_to_one_line() {
        // The shape Lance actually produces: bug-report boilerplate, the real
        // cause, an internal source location, then the same text re-printed.
        let inner = "Encountered internal error. Please file a bug report at \
                     https://github.com/lance-format/lance/issues. Failed to get AWS \
                     credentials: CredentialsNotLoaded, <WORKSPACE>/src/object_store/providers/aws.rs:401:21: \
                     Encountered internal error. Please file a bug report at \
                     https://github.com/lance-format/lance/issues. Failed to get AWS \
                     credentials: CredentialsNotLoaded";
        let failure = CheckFailure::NoCreds {
            source: anyhow!(inner.to_owned()).context("initial conditional put"),
        };
        let cause = failure.concise_cause().expect("auth-class carries a cause");
        assert_eq!(cause, "Failed to get AWS credentials: CredentialsNotLoaded");
        // Display carries only the fix-naming lead, no chain.
        assert!(
            !failure.to_string().contains("file a bug report"),
            "lead must not trail the chain: {failure}"
        );
        // OccUnsupported's detail is already curated into Display.
        let occ = CheckFailure::OccUnsupported {
            detail: "put-if-none-match ignored".to_owned(),
        };
        assert!(occ.concise_cause().is_none());
        // Oversized single-line causes middle-truncate, keeping the tail
        // (wrapped transport errors put the root cause at the end).
        let long = CheckFailure::Io {
            source: anyhow!(format!("{} dns error: lookup failed", "x".repeat(500))),
        };
        let cause = long.concise_cause().expect("io carries a cause");
        assert!(cause.contains(" ... "), "long causes truncate: {cause}");
        assert!(
            cause.ends_with("dns error: lookup failed"),
            "the tail survives: {cause}"
        );
    }

    #[tokio::test]
    async fn storage_check_passes_on_memory_backend() {
        let resolved = StorageUrl::parse("memory://check/probe")
            .unwrap()
            .resolve(&BTreeMap::new())
            .unwrap();
        let notes = storage_check(&resolved).await.expect("memory probe passes");
        assert!(notes.is_empty(), "memory copies are atomic: {notes:?}");
    }

    #[test]
    #[expect(
        clippy::result_large_err,
        reason = "figment::Jail closures return figment::Error by contract"
    )]
    fn the_copy_mode_is_ours_only_on_s3_without_an_explicit_one() {
        let s3 = Url::parse("s3://bucket/prefix").unwrap();
        let mut options = HashMap::from([(
            "endpoint".to_owned(),
            "https://nbg1.your-objectstorage.com".to_owned(),
        )]);
        apply_remote_storage_defaults(&mut options);
        figment::Jail::expect_with(|jail| {
            assert!(
                copy_mode_is_ours(&s3, &options),
                "no endpoint gets a copy mode by default: {options:?}",
            );
            jail.set_env("AWS_COPY_IF_NOT_EXISTS", "multipart");
            assert!(
                !copy_mode_is_ours(&s3, &options),
                "a mode Lance reads from the environment is used as given",
            );
            Ok(())
        });
        options.insert("copy_if_not_exists".to_owned(), "multipart".to_owned());
        assert!(
            !copy_mode_is_ours(&s3, &options),
            "an explicit mode under either alias is used as given",
        );
        let gcs = Url::parse("gs://bucket/prefix").unwrap();
        assert!(
            !copy_mode_is_ours(&gcs, &HashMap::new()),
            "only S3 falls back"
        );
    }

    #[test]
    fn remote_defaults_leave_the_request_timeout_to_object_store() {
        let mut options = HashMap::from([(
            "endpoint".to_owned(),
            "https://nbg1.your-objectstorage.com".to_owned(),
        )]);
        apply_remote_storage_defaults(&mut options);
        assert!(
            !options
                .keys()
                .any(|key| key == "timeout" || key == "request_timeout"),
            "the per-request timeout stays object_store's: {options:?}",
        );
    }

    #[test]
    fn only_a_refusal_rejects_a_copy() {
        let response = |status: &str| -> object_store::Result<()> {
            Err(object_store::Error::Generic {
                store: "S3",
                source: format!(
                    "Error performing PUT http://host/key in 2ms - Server returned non-2xx status code: {status}: "
                )
                .into(),
            })
        };
        assert!(copy_rejected(&response("411 Length Required")));
        assert!(copy_rejected(&response("501 Not Implemented")));
        assert!(!copy_rejected(&response("503 Service Unavailable")));
        assert!(!copy_rejected(&response("408 Request Timeout")));
        assert!(!copy_rejected(&response("429 Too Many Requests")));
        assert!(
            !copy_rejected(&response(
                "503 Service Unavailable: <Message>non-2xx status code: 411</Message>"
            )),
            "a code quoted in the body is not the response's own",
        );
        assert!(!copy_rejected(&Err(object_store::Error::Generic {
            store: "S3",
            source: "connection reset by peer".into(),
        })));
        assert!(!copy_rejected(&Err(object_store::Error::NotSupported {
            source: "no conditional copy".into(),
        })));
        assert!(!copy_rejected(&Ok(())));
    }

    #[test]
    fn legacy_page_layout_flags_only_tiny_pages() {
        // #285's `sessions` fragment: 20k rows over 2,057 pages per column.
        assert!(is_legacy_page_layout(2_057));
        assert!(
            is_legacy_page_layout(478),
            "binary-copied messages at ~3,600 rows/page"
        );
        assert!(
            !is_legacy_page_layout(1),
            "re-encoded, even with wide rows paging the widest column 16 times"
        );
        assert!(!is_legacy_page_layout(12), "too few pages to cost a take");
    }

    #[test]
    fn compaction_never_binary_copies() {
        assert_eq!(
            compaction_options(50_000).compaction_mode,
            Some(CompactionMode::Reencode),
        );
    }

    fn fragment(bytes: u64, rows: u64, deleted_rows: u64) -> FragmentStat {
        FragmentStat {
            bytes: Some(bytes),
            rows,
            deleted_rows,
        }
    }

    fn stat(bytes: u64) -> FragmentStat {
        fragment(bytes, bytes / 1_000, 0)
    }

    fn task_is_kept(stats: &[FragmentStat], target_rows_per_fragment: usize) -> bool {
        task_veto_reason(
            stats,
            64,
            0.1,
            target_rows_per_fragment,
            TARGET_FRAGMENT_BYTES,
        )
        .is_none()
    }

    #[test]
    fn compaction_veto_blocks_absorb_keeps_peers() {
        // One large candidate plus tiny appends -> vetoed.
        let absorb = [stat(100_000_000), stat(1_000_000), stat(2_000_000)];
        assert!(!task_is_kept(&absorb, derived_target_rows(&absorb)));
        // Peer-sized candidates whose merge fits one output can reach the target.
        let peers = [stat(50_000_000), stat(50_000_000)];
        assert!(task_is_kept(&peers, derived_target_rows(&peers)));
        // Remainder reaches largest / COMPACTION_ABSORB_FACTOR -> kept.
        let tiered = [stat(400_000), stat(60_000), stat(40_000)];
        assert!(task_is_kept(&tiered, derived_target_rows(&tiered)));
        // No fragment holds half an output, so the settled sum is empty and the
        // largest-fragment measure is the only one that can fire here.
        let unsettled = [stat(400_000), stat(10_000), stat(10_000)];
        assert_eq!(
            task_veto_reason(
                &unsettled,
                64,
                0.1,
                derived_target_rows(&unsettled),
                TARGET_FRAGMENT_BYTES,
            ),
            Some("absorb_veto"),
        );
    }

    #[test]
    fn compaction_veto_passes_deletions_and_cap() {
        let mut deleting = stat(665_000_000);
        deleting.deleted_rows = deleting.rows / 5;
        let deleting_task = [deleting, stat(1_000)];
        assert!(task_is_kept(
            &deleting_task,
            derived_target_rows(&deleting_task),
        ));

        let wide: Vec<FragmentStat> = std::iter::once(stat(100_000_000))
            .chain(std::iter::repeat_with(|| stat(100_000)).take(63))
            .collect();
        assert!(task_is_kept(&wide, derived_target_rows(&wide)));
    }

    #[test]
    fn compaction_veto_fails_closed_on_unknown_sizes() {
        let mut unknown = stat(665_000_000);
        unknown.bytes = None;
        let task = [unknown, stat(665_000_000)];
        assert_eq!(
            task_veto_reason(
                &task,
                64,
                0.1,
                derived_target_rows(&task),
                TARGET_FRAGMENT_BYTES
            ),
            Some("missing_sizes"),
        );
    }

    #[test]
    fn compaction_veto_uses_physical_rows_after_deletions() {
        let partially_deleted = || fragment(100_000_000, 100_000, 9_000);
        let task: Vec<FragmentStat> = std::iter::repeat_with(partially_deleted).take(4).collect();
        assert!(task_is_kept(&task, derived_target_rows(&task)));
    }

    #[test]
    fn compaction_filter_keeps_above_budget_off_boundary_task() {
        let table = [
            fragment(70_000_000, 105_000, 0),
            fragment(70_000_000, 105_000, 0),
            fragment(70_000_000, 105_000, 0),
            fragment(70_000_000, 105_000, 0),
            fragment(70_000_000, 35_000, 0),
        ];
        let task = &table[..4];
        let target = derived_target_rows(&table);
        let total_bytes = task.iter().map(|stat| stat.bytes.unwrap()).sum::<u64>();

        assert!(total_bytes > TARGET_FRAGMENT_BYTES);
        assert!(target < derived_target_rows(task));
        assert!(task_is_kept(task, target));
    }

    #[test]
    fn compaction_filter_keeps_real_mixed_width_tasks_below_budget() {
        let four_fragment_task = [
            fragment(26_612_870, 9_281, 0),
            fragment(14_242_314, 4_400, 0),
            fragment(54_111_122, 20_988, 0),
            fragment(517_923, 166, 0),
        ];
        assert!(task_is_kept(&four_fragment_task, 58_468));

        let nine_fragment_task = [
            fragment(13_547_709, 3_946, 0),
            fragment(344_320, 155, 0),
            fragment(134_209, 34, 0),
            fragment(54_624_719, 15_759, 0),
            fragment(1_364_162, 292, 0),
            fragment(110_225_801, 32_826, 0),
            fragment(8_151_118, 1_840, 0),
            fragment(728_590, 79, 0),
            fragment(685_184, 128, 0),
        ];
        assert!(task_is_kept(&nine_fragment_task, 58_468));
    }

    #[test]
    fn compaction_veto_rejects_byte_capped_second_cycle() {
        // A 5 -> 4 rewrite still loops when all four outputs stay below target.
        let wide_peer = || fragment(200_000_000, 2_000, 0);
        let first_cycle: Vec<FragmentStat> = std::iter::repeat_with(wide_peer).take(5).collect();
        let expected_outputs_by_bytes = 1_000_000_000u64.div_ceil(TARGET_FRAGMENT_BYTES) as usize;
        assert_eq!(expected_outputs_by_bytes, 4);
        assert!(expected_outputs_by_bytes < first_cycle.len());
        let cap_sized_task: Vec<FragmentStat> =
            std::iter::repeat_with(wide_peer).take(64).collect();

        let second_cycle = [
            fragment(TARGET_FRAGMENT_BYTES, 2_684, 0),
            fragment(TARGET_FRAGMENT_BYTES, 2_684, 0),
            fragment(TARGET_FRAGMENT_BYTES, 2_684, 0),
            fragment(194_693_632, 1_948, 0),
        ];

        assert_eq!(
            task_veto_reason(&first_cycle, 64, 0.1, 66_000, TARGET_FRAGMENT_BYTES),
            Some("row_target_unattainable"),
        );
        assert!(task_is_kept(&cap_sized_task, 66_000));
        assert_eq!(
            task_veto_reason(&second_cycle, 64, 0.1, 66_000, TARGET_FRAGMENT_BYTES),
            Some("cannot_shrink"),
        );
    }

    /// #288: the parts-table rewrite loop. The byte floor alone predicted a
    /// 6 -> 3 shrink for six ~127 MB / ~9.8 KB-per-row fragments, but lance 11's
    /// fixed row cap made it re-emit six, so the identical task was re-planned
    /// every sync (~80 GiB/day rewritten for a 4.5 GiB table). lance 12 spreads
    /// rows evenly, so this task really shrinks and its outputs leave the pool.
    #[test]
    fn compaction_row_floor_matches_lance12_writer() {
        let settled_peer = || fragment(127_400_000, 13_000, 0);
        let loop_task: Vec<FragmentStat> = std::iter::repeat_with(settled_peer).take(6).collect();
        let target = derived_target_rows(&loop_task);
        let live_rows: u64 = loop_task.iter().map(|stat| stat.rows).sum();
        let bytes: u64 = loop_task.iter().map(|stat| stat.bytes.unwrap()).sum();
        assert_eq!((target, live_rows), (13_695, 78_000));
        // Ceil-by-rows predicted one output per input and vetoed the task; the
        // floor lance 12 actually writes predicts five, and bytes allow three,
        // so a real 6 -> 5 merge stands.
        assert_eq!(live_rows.div_ceil(target as u64), 6);
        assert_eq!((live_rows / target as u64).max(1), 5);
        assert_eq!(bytes.div_ceil(TARGET_FRAGMENT_BYTES), 3);
        assert!(task_is_kept(&loop_task, target));

        // Same row width, fragments small enough that the whole task fits one
        // output - still a merge worth planning.
        let mergeable: Vec<FragmentStat> =
            std::iter::repeat_with(|| fragment(44_900_000, 4_580, 0))
                .take(5)
                .collect();
        let mergeable_target = derived_target_rows(&mergeable);
        let mergeable_rows: u64 = mergeable.iter().map(|stat| stat.rows).sum();
        assert_eq!((mergeable_rows / mergeable_target as u64).max(1), 1);
        assert!(task_is_kept(&mergeable, mergeable_target));
    }

    /// #288: the absorb veto measured the remainder as total-minus-largest, so a
    /// task of several settled peers plus a few MB of appends looked like a
    /// productive merge - the peers counted as the remainder.
    #[test]
    fn compaction_veto_weighs_appends_against_all_settled_peers() {
        let settled_peer = || fragment(100_000_000, 10_200, 0);
        let append = || fragment(3_000_000, 320, 0);
        let peers_plus_tail: Vec<FragmentStat> = std::iter::repeat_with(settled_peer)
            .take(2)
            .chain(std::iter::repeat_with(append).take(3))
            .collect();
        let total: u128 = peers_plus_tail
            .iter()
            .map(|stat| u128::from(stat.bytes.unwrap()))
            .sum();
        let largest = u128::from(settled_peer().bytes.unwrap());
        // total-minus-largest read the second peer as data worth merging in.
        assert!((total - largest) * u128::from(COMPACTION_ABSORB_FACTOR) >= largest);
        assert_eq!(
            task_veto_reason(
                &peers_plus_tail,
                64,
                0.1,
                derived_target_rows(&peers_plus_tail),
                TARGET_FRAGMENT_BYTES,
            ),
            Some("absorb_veto"),
        );

        // Once the tail is worth the copy it merges, so appends are deferred,
        // not stranded.
        let peers_plus_grown_tail: Vec<FragmentStat> = std::iter::repeat_with(settled_peer)
            .take(2)
            .chain(std::iter::once(fragment(60_000_000, 6_120, 0)))
            .collect();
        assert!(task_is_kept(
            &peers_plus_grown_tail,
            derived_target_rows(&peers_plus_grown_tail),
        ));
    }

    #[test]
    fn parse_manifest_version_handles_all_naming_schemes() {
        // V1: plain version.
        assert_eq!(parse_manifest_version("5.manifest"), Some(5));
        assert_eq!(parse_manifest_version("0.manifest"), Some(0));
        // V2: 20-digit `u64::MAX - version`. u64::MAX renders as version 0.
        assert_eq!(
            parse_manifest_version("18446744073709551615.manifest"),
            Some(0)
        );
        assert_eq!(
            parse_manifest_version("18446744073709551610.manifest"),
            Some(5)
        );
        // Detached (`d`-prefixed) manifests are skipped.
        assert_eq!(parse_manifest_version("d123.manifest"), None);
        // Prior quarantines and Lance staging leftovers are skipped (not `.manifest`).
        assert_eq!(parse_manifest_version("5.manifest.corrupt"), None);
        assert_eq!(
            parse_manifest_version(".tmp_7.manifest_9c100374-3298-4537-afc6-f5ee7913666d"),
            None
        );
        // Unrelated files.
        assert_eq!(parse_manifest_version("data.lance"), None);
        assert_eq!(parse_manifest_version("notanumber.manifest"), None);
    }

    #[tokio::test]
    async fn scan_verify_rejects_zeroed_column_add_data_file() {
        // A column-update commit (embed's write shape) puts the new column in
        // its own per-fragment data file; a narrow projection would declare the
        // version healthy while that file is crash-zeroed.
        let temp = tempfile::tempdir().unwrap();
        let uri_owned = temp.path().join("t.lance");
        let uri = uri_owned.to_str().unwrap();
        let schema = Arc::new(lance::deps::arrow_schema::Schema::new(vec![
            lance::deps::arrow_schema::Field::new(
                "id",
                lance::deps::arrow_schema::DataType::Utf8,
                false,
            ),
        ]));
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![Arc::new(StringArray::from(vec!["a", "b", "c"]))],
        )
        .unwrap();
        let reader = RecordBatchIterator::new([Ok(batch)], schema);
        let mut dataset = Dataset::write(
            reader,
            uri,
            Some(crate::sessions::write_params_for_create()),
        )
        .await
        .unwrap();

        let data_files = || -> std::collections::BTreeSet<PathBuf> {
            std::fs::read_dir(uri_owned.join("data"))
                .unwrap()
                .map(|entry| entry.unwrap().path())
                .collect()
        };
        let before = data_files();
        dataset
            .add_columns(
                lance::dataset::NewColumnTransform::SqlExpressions(vec![(
                    "extra".to_string(),
                    "id".to_string(),
                )]),
                None,
                None,
            )
            .await
            .unwrap();
        let column_add_file = data_files()
            .difference(&before)
            .next()
            .cloned()
            .expect("add_columns writes a new per-fragment data file");
        let version = dataset.version().version;
        drop(dataset);

        // Fresh session per probe so nothing is served from cache.
        let fresh = || Arc::new(Session::new(0, 0, Arc::new(ObjectStoreRegistry::default())));
        scan_verify_version(uri, version, &fresh(), &HashMap::new(), &None)
            .await
            .expect("intact version must pass scan-verify");
        std::fs::write(&column_add_file, b"").unwrap();
        let verdict = scan_verify_version(uri, version, &fresh(), &HashMap::new(), &None).await;
        assert!(
            verdict.is_err(),
            "zeroed column-add data file must fail scan-verify",
        );
    }

    #[test]
    fn cleanup_due_gates_on_version_interval() {
        // interval <= 1 always cleans (pond optimize / pond copy / tests).
        assert!(cleanup_due(0, 1));
        assert!(cleanup_due(7, 1));
        assert!(cleanup_due(5, 0));
        // interval N: only on multiples (the amortized pond sync path).
        assert!(cleanup_due(0, 8));
        assert!(cleanup_due(8, 8));
        assert!(cleanup_due(24, 8));
        assert!(!cleanup_due(7, 8));
        assert!(!cleanup_due(9, 8));
        assert!(!cleanup_due(15, 8));

        // From version 0 with a CONSTANT step `s`, the first firing is after
        // `interval / gcd(interval, s)` runs. That cadence holds only under both
        // premises - already on a multiple, and a fixed step - neither of which
        // a real table guarantees.
        let runs_to_clean = |step: u64| {
            (1..)
                .find(|run| cleanup_due(run * step, DEFAULT_SYNC_CLEANUP_INTERVAL))
                .unwrap()
        };
        assert_eq!(runs_to_clean(3), DEFAULT_SYNC_CLEANUP_INTERVAL);
        assert_eq!(runs_to_clean(2), DEFAULT_SYNC_CLEANUP_INTERVAL / 2);
        assert_eq!(runs_to_clean(4), DEFAULT_SYNC_CLEANUP_INTERVAL / 4);

        // The gate needs an exact multiple, so an even step from an odd version
        // never fires: pacing, not a bound (durable fix: persist last-cleaned).
        assert!((1..=100).all(|run| !cleanup_due(101 + run * 2, DEFAULT_SYNC_CLEANUP_INTERVAL)));
    }

    #[test]
    fn derived_target_rows_tracks_row_size_and_byte_cap() {
        // ~1.3 KiB rows -> ~100k-row target (half the byte budget, for freeze
        // headroom over the 256 MiB output cap).
        let parts_like = [FragmentStat {
            bytes: Some(665_000_000),
            rows: 511_000,
            deleted_rows: 0,
        }];
        let target = derived_target_rows(&parts_like);
        assert!((80_000..150_000).contains(&target), "{target}");
        // No usable sizes -> Lance default.
        let unknown = [FragmentStat {
            bytes: None,
            rows: 511_000,
            deleted_rows: 0,
        }];
        assert_eq!(
            derived_target_rows(&unknown),
            MAX_TARGET_ROWS_PER_FRAGMENT as usize
        );
        // Tiny rows clamp at the ceiling.
        let tiny = [FragmentStat {
            bytes: Some(1_000_000),
            rows: 100_000,
            deleted_rows: 0,
        }];
        assert_eq!(
            derived_target_rows(&tiny),
            MAX_TARGET_ROWS_PER_FRAGMENT as usize
        );

        let incident_parts = [FragmentStat {
            bytes: Some(1_027_449_798),
            rows: 105_087,
            deleted_rows: 0,
        }];
        let incident_target = derived_target_rows(&incident_parts);
        assert_eq!(incident_target, 13_727);
        assert!(
            u128::from(incident_parts[0].bytes.unwrap()) * incident_target as u128 * 2
                <= u128::from(incident_parts[0].rows) * u128::from(TARGET_FRAGMENT_BYTES)
        );

        // A row larger than the half-cap still needs a usable target.
        let huge = [FragmentStat {
            bytes: Some(1_000_000_000),
            rows: 1,
            deleted_rows: 0,
        }];
        assert_eq!(derived_target_rows(&huge), 1);
    }

    #[test]
    fn namespace_error_code_walks_wrapped_chain() {
        let direct = lance::Error::namespace_source(Box::new(NamespaceError::TableNotFound {
            message: "missing".into(),
        }));
        assert!(is_namespace_error_code(&direct, ErrorCode::TableNotFound));

        let wrapped = lance::Error::namespace_source(Box::new(direct));
        assert!(is_namespace_error_code(&wrapped, ErrorCode::TableNotFound));

        let other_code =
            lance::Error::namespace_source(Box::new(NamespaceError::NamespaceNotFound {
                message: "nope".into(),
            }));
        assert!(!is_namespace_error_code(
            &other_code,
            ErrorCode::TableNotFound
        ));

        let not_namespace = lance::Error::internal("unrelated");
        assert!(!is_namespace_error_code(
            &not_namespace,
            ErrorCode::TableNotFound
        ));
    }

    /// Round-trip: opening a fresh data dir through `lance-namespace`
    /// produces all three tables, and `Handle::scan` returns an empty batch
    /// for each (no spurious schema mismatch, no namespace error).
    #[tokio::test]
    async fn store_opens_via_namespace_and_scan_works() -> Result<()> {
        let temp = TempDir::new()?;
        let url = Url::from_directory_path(temp.path())
            .map_err(|()| anyhow::anyhow!("temp path is not absolute"))?;
        let handle = Handle::open(&url).await?;
        // Each table has its own PK column; project the canonical one so the
        // scan is exercised end-to-end (catalog -> dataset -> scanner -> batch).
        let cases: [(Table, &[&str]); 3] = [
            (Table::Sessions, &["id"]),
            (Table::Messages, &["id"]),
            (Table::Parts, &["id"]),
        ];
        for (table, projection) in cases {
            let scanner = handle
                .scan(table, ScanOpts::project_only(projection))
                .await?;
            let batch = scanner.try_into_batch().await?;
            assert_eq!(batch.num_rows(), 0, "fresh table should be empty");
        }
        Ok(())
    }
}
