use axum::{
    extract::{Path, Query, State},
    http::{HeaderMap, StatusCode},
    response::{Html, IntoResponse},
    routing::{get, post},
    Json, Router,
};
use scraper::{Html as ParsedHtml, Selector};
use serde::{Deserialize, Serialize};
use serde_json::json;
use std::{
    collections::{BTreeMap, BTreeSet, HashMap, HashSet, VecDeque},
    net::IpAddr,
    path::{Path as FsPath, PathBuf},
    sync::Arc,
    time::{Duration, SystemTime, UNIX_EPOCH},
};
use texting_robots::Robot;
use tokio::{fs, sync::RwLock};
use tower_http::{cors::CorsLayer, trace::TraceLayer};
use tracing::{info, warn};
use url::{Host, Url};

const DEFAULT_TEXT_LIMIT: usize = 24_000;
const DEFAULT_BODY_BYTES: usize = 2_000_000;

#[derive(Clone)]
struct AppState {
    config: Arc<Config>,
    client: reqwest::Client,
    corpus: Arc<RwLock<Corpus>>,
    jobs: Arc<RwLock<BTreeMap<String, CrawlJob>>>,
}

#[derive(Clone, Debug)]
struct Config {
    bind: String,
    data_dir: PathBuf,
    corpus_path: PathBuf,
    seeds: Vec<String>,
    max_pages: usize,
    max_depth: usize,
    follow_offsite: bool,
    body_bytes: usize,
    user_agent: String,
    write_token: Option<String>,
}

impl Config {
    fn from_env() -> Self {
        let bind = std::env::var("RUSTYWEB_BIND")
            .ok()
            .or_else(|| {
                std::env::var("PORT")
                    .ok()
                    .map(|port| format!("0.0.0.0:{port}"))
            })
            .unwrap_or_else(|| "127.0.0.1:8080".to_string());
        let data_dir = std::env::var("RUSTYWEB_DATA_DIR")
            .map(PathBuf::from)
            .unwrap_or_else(|_| PathBuf::from("./data"));
        let corpus_path = data_dir.join("corpus.json");
        let seeds = std::env::var("RUSTYWEB_SEEDS")
            .unwrap_or_default()
            .split(',')
            .map(str::trim)
            .filter(|seed| !seed.is_empty())
            .map(str::to_string)
            .collect::<Vec<_>>();

        Self {
            bind,
            corpus_path,
            data_dir,
            seeds,
            max_pages: env_usize("RUSTYWEB_MAX_PAGES", 40),
            max_depth: env_usize("RUSTYWEB_MAX_DEPTH", 1),
            follow_offsite: env_bool("RUSTYWEB_FOLLOW_OFFSITE", false),
            body_bytes: env_usize("RUSTYWEB_BODY_BYTES", DEFAULT_BODY_BYTES),
            user_agent: std::env::var("RUSTYWEB_USER_AGENT").unwrap_or_else(|_| {
                "RustyWeb/0.1 (+https://github.com/Travis-Gilbert/RustyWeb)".to_string()
            }),
            write_token: std::env::var("RUSTYWEB_WRITE_TOKEN")
                .ok()
                .map(|value| value.trim().to_string())
                .filter(|value| !value.is_empty()),
        }
    }
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
struct Corpus {
    pages: BTreeMap<String, PageRecord>,
    links: BTreeMap<String, LinkRecord>,
    updated_at_unix_ms: u64,
}

impl Corpus {
    fn upsert_page(&mut self, page: PageRecord, links: Vec<LinkRecord>) {
        let page_id = page.id.clone();
        self.links.retain(|_, link| link.from_page_id != page_id);
        for link in links {
            self.links.insert(link.id.clone(), link);
        }
        self.pages.insert(page.id.clone(), page);
        self.updated_at_unix_ms = now_ms();
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
struct PageRecord {
    id: String,
    url: String,
    domain: String,
    title: String,
    description: String,
    text: String,
    status: u16,
    fetched_at_unix_ms: u64,
    content_hash: String,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
struct LinkRecord {
    id: String,
    from_page_id: String,
    to_page_id: String,
    from_url: String,
    to_url: String,
    anchor_text: String,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
struct CrawlJob {
    run_id: String,
    status: String,
    started_at_unix_ms: u64,
    finished_at_unix_ms: Option<u64>,
    receipt: Option<CrawlReceipt>,
    error: Option<String>,
}

#[derive(Clone, Debug, Deserialize)]
struct CrawlBody {
    #[serde(default)]
    seeds: Vec<String>,
    #[serde(default)]
    max_pages: Option<usize>,
    #[serde(default)]
    max_depth: Option<usize>,
    #[serde(default)]
    follow_offsite: Option<bool>,
}

#[derive(Clone, Debug)]
struct CrawlPlan {
    seeds: Vec<String>,
    max_pages: usize,
    max_depth: usize,
    follow_offsite: bool,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
struct CrawlReceipt {
    run_id: String,
    seeds: Vec<String>,
    fetched_pages: usize,
    discovered_links: usize,
    skipped: Vec<CrawlSkip>,
    graph_delta_hash: String,
    finished_at_unix_ms: u64,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
struct CrawlSkip {
    url: String,
    reason: String,
}

#[derive(Debug, Deserialize)]
struct SearchQuery {
    #[serde(default)]
    q: String,
    #[serde(default)]
    limit: Option<usize>,
}

#[derive(Clone, Debug, Serialize)]
struct SearchResponse {
    query: String,
    total_pages: usize,
    hits: Vec<SearchHit>,
    graph: SearchGraph,
}

#[derive(Clone, Debug, Serialize)]
struct SearchHit {
    page_id: String,
    url: String,
    title: String,
    description: String,
    score: f64,
    snippet: String,
}

#[derive(Clone, Debug, Default, Serialize)]
struct SearchGraph {
    nodes: Vec<SearchNode>,
    links: Vec<SearchLink>,
}

#[derive(Clone, Debug, Serialize)]
struct SearchNode {
    id: String,
    url: String,
    title: String,
    kind: String,
}

#[derive(Clone, Debug, Serialize)]
struct SearchLink {
    source: String,
    target: String,
    anchor_text: String,
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| "rustyweb=info,tower_http=info".into()),
        )
        .init();

    let config = Arc::new(Config::from_env());
    fs::create_dir_all(&config.data_dir).await?;
    let corpus = load_corpus(&config.corpus_path).await?;
    let client = reqwest::Client::builder()
        .user_agent(config.user_agent.clone())
        .redirect(reqwest::redirect::Policy::limited(8))
        .timeout(Duration::from_secs(20))
        .build()?;
    let state = AppState {
        config: config.clone(),
        client,
        corpus: Arc::new(RwLock::new(corpus)),
        jobs: Arc::new(RwLock::new(BTreeMap::new())),
    };

    maybe_bootstrap_crawl(state.clone()).await;

    let app = Router::new()
        .route("/", get(search_page))
        .route("/search", get(search_page))
        .route("/search.json", get(search_json))
        .route("/crawl", post(start_crawl))
        .route("/crawl/:run_id", get(crawl_status))
        .route("/health", get(health))
        .route("/ready", get(ready))
        .layer(CorsLayer::permissive())
        .layer(TraceLayer::new_for_http())
        .with_state(state);

    let listener = tokio::net::TcpListener::bind(&config.bind).await?;
    info!("RustyWeb listening on {}", config.bind);
    axum::serve(listener, app)
        .with_graceful_shutdown(async {
            let _ = tokio::signal::ctrl_c().await;
        })
        .await?;
    Ok(())
}

async fn health() -> impl IntoResponse {
    Json(json!({"ok": true, "status": "healthy"}))
}

async fn ready(State(state): State<AppState>) -> impl IntoResponse {
    let corpus = state.corpus.read().await;
    Json(json!({
        "ok": true,
        "status": "ready",
        "pages": corpus.pages.len(),
        "links": corpus.links.len(),
        "data_path": state.config.corpus_path
    }))
}

async fn search_page(
    State(state): State<AppState>,
    Query(query): Query<SearchQuery>,
) -> impl IntoResponse {
    let response = run_search(&state, &query.q, query.limit.unwrap_or(10)).await;
    Html(render_search_html(&response))
}

async fn search_json(
    State(state): State<AppState>,
    Query(query): Query<SearchQuery>,
) -> impl IntoResponse {
    let response = run_search(&state, &query.q, query.limit.unwrap_or(10)).await;
    Json(response)
}

async fn start_crawl(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(body): Json<CrawlBody>,
) -> impl IntoResponse {
    if let Err(status) = require_write_token(&state, &headers) {
        return status.into_response();
    }

    let seeds = if body.seeds.is_empty() {
        state.config.seeds.clone()
    } else {
        body.seeds
    };
    if seeds.is_empty() {
        return (
            StatusCode::BAD_REQUEST,
            Json(json!({
                "error": "empty_seeds",
                "message": "provide seeds in the request body or RUSTYWEB_SEEDS"
            })),
        )
            .into_response();
    }

    let run_id = format!("crawl-{}", now_ms());
    let plan = CrawlPlan {
        seeds,
        max_pages: body.max_pages.unwrap_or(state.config.max_pages).max(1),
        max_depth: body.max_depth.unwrap_or(state.config.max_depth),
        follow_offsite: body.follow_offsite.unwrap_or(state.config.follow_offsite),
    };
    let job = CrawlJob {
        run_id: run_id.clone(),
        status: "running".to_string(),
        started_at_unix_ms: now_ms(),
        finished_at_unix_ms: None,
        receipt: None,
        error: None,
    };
    state.jobs.write().await.insert(run_id.clone(), job);

    let crawl_state = state.clone();
    let crawl_run_id = run_id.clone();
    tokio::spawn(async move {
        let result = crawl_web(crawl_state.clone(), crawl_run_id.clone(), plan).await;
        let mut jobs = crawl_state.jobs.write().await;
        if let Some(job) = jobs.get_mut(&crawl_run_id) {
            job.finished_at_unix_ms = Some(now_ms());
            match result {
                Ok(receipt) => {
                    job.status = "finished".to_string();
                    job.receipt = Some(receipt);
                }
                Err(error) => {
                    job.status = "failed".to_string();
                    job.error = Some(error);
                }
            }
        }
    });

    (
        StatusCode::ACCEPTED,
        Json(json!({
            "ok": true,
            "run_id": run_id,
            "status": "running",
            "status_url": format!("/crawl/{run_id}")
        })),
    )
        .into_response()
}

async fn crawl_status(
    State(state): State<AppState>,
    Path(run_id): Path<String>,
) -> impl IntoResponse {
    let jobs = state.jobs.read().await;
    match jobs.get(&run_id) {
        Some(job) => Json(json!({"ok": true, "job": job})).into_response(),
        None => (
            StatusCode::NOT_FOUND,
            Json(json!({"ok": false, "error": "unknown_run_id"})),
        )
            .into_response(),
    }
}

async fn maybe_bootstrap_crawl(state: AppState) {
    if state.config.seeds.is_empty() {
        return;
    }
    if !state.corpus.read().await.pages.is_empty() {
        return;
    }
    let plan = CrawlPlan {
        seeds: state.config.seeds.clone(),
        max_pages: state.config.max_pages,
        max_depth: state.config.max_depth,
        follow_offsite: state.config.follow_offsite,
    };
    let run_id = format!("boot-{}", now_ms());
    info!("starting boot crawl {run_id}");
    tokio::spawn(async move {
        if let Err(error) = crawl_web(state, run_id.clone(), plan).await {
            warn!("boot crawl {run_id} failed: {error}");
        }
    });
}

async fn crawl_web(
    state: AppState,
    run_id: String,
    plan: CrawlPlan,
) -> Result<CrawlReceipt, String> {
    let mut queue = VecDeque::new();
    let mut seed_domains = BTreeSet::new();
    let mut skipped = Vec::new();

    for seed in &plan.seeds {
        match canonicalize_url(seed).and_then(|url| guard_url(url).map(|url| url.to_string())) {
            Ok(url) => {
                if let Ok(parsed) = Url::parse(&url) {
                    if let Some(domain) = parsed.host_str() {
                        seed_domains.insert(domain.to_ascii_lowercase());
                    }
                }
                queue.push_back((url, 0usize));
            }
            Err(reason) => skipped.push(CrawlSkip {
                url: seed.clone(),
                reason,
            }),
        }
    }

    let mut visited = HashSet::new();
    let mut fetched_pages = 0usize;
    let mut discovered_links = 0usize;
    let mut delta_hashes = Vec::new();

    while let Some((url, depth)) = queue.pop_front() {
        if fetched_pages >= plan.max_pages {
            break;
        }
        if depth > plan.max_depth || !visited.insert(url.clone()) {
            continue;
        }

        let allowed = robots_allowed(&state.client, &url, &state.config.user_agent).await;
        if let Err(reason) = allowed {
            skipped.push(CrawlSkip { url, reason });
            continue;
        }

        let fetched = match fetch_page(&state, &url).await {
            Ok(page) => page,
            Err(reason) => {
                skipped.push(CrawlSkip { url, reason });
                continue;
            }
        };

        let current_page_id = page_id(&fetched.url);
        let page = PageRecord {
            id: current_page_id.clone(),
            url: fetched.url.clone(),
            domain: fetched.domain.clone(),
            title: fetched.title,
            description: fetched.description,
            text: fetched.text,
            status: fetched.status,
            fetched_at_unix_ms: now_ms(),
            content_hash: content_hash(&fetched.body_hash_input),
        };

        let mut links = Vec::new();
        for discovered in fetched.links {
            discovered_links += 1;
            if let Ok(target_url) = canonicalize_url(&discovered.url)
                .and_then(|url| guard_url(url).map(|url| url.to_string()))
            {
                let target_id = page_id(&target_url);
                links.push(LinkRecord {
                    id: link_id(&current_page_id, &target_id),
                    from_page_id: current_page_id.clone(),
                    to_page_id: target_id,
                    from_url: page.url.clone(),
                    to_url: target_url.clone(),
                    anchor_text: discovered.anchor_text,
                });
                if depth < plan.max_depth
                    && (plan.follow_offsite || host_allowed(&target_url, &seed_domains))
                    && !visited.contains(&target_url)
                {
                    queue.push_back((target_url, depth + 1));
                }
            }
        }

        delta_hashes.push(page.content_hash.clone());
        {
            let mut corpus = state.corpus.write().await;
            corpus.upsert_page(page, links);
        }
        persist_corpus(&state)
            .await
            .map_err(|error| error.to_string())?;
        fetched_pages += 1;
    }

    delta_hashes.sort();
    let graph_delta_hash = content_hash(&delta_hashes.join("\n"));
    Ok(CrawlReceipt {
        run_id,
        seeds: plan.seeds,
        fetched_pages,
        discovered_links,
        skipped,
        graph_delta_hash,
        finished_at_unix_ms: now_ms(),
    })
}

struct FetchedPage {
    url: String,
    domain: String,
    status: u16,
    title: String,
    description: String,
    text: String,
    links: Vec<DiscoveredLink>,
    body_hash_input: String,
}

struct DiscoveredLink {
    url: String,
    anchor_text: String,
}

async fn fetch_page(state: &AppState, url: &str) -> Result<FetchedPage, String> {
    let response = state
        .client
        .get(url)
        .header(reqwest::header::USER_AGENT, state.config.user_agent.clone())
        .send()
        .await
        .map_err(|error| format!("fetch failed: {error}"))?;
    let status = response.status();
    if !status.is_success() {
        return Err(format!("status {}", status.as_u16()));
    }
    let content_type = response
        .headers()
        .get(reqwest::header::CONTENT_TYPE)
        .and_then(|value| value.to_str().ok())
        .unwrap_or_default()
        .to_ascii_lowercase();
    if !content_type.is_empty()
        && !content_type.contains("text/html")
        && !content_type.contains("application/xhtml")
    {
        return Err(format!("unsupported content-type {content_type}"));
    }
    let bytes = response
        .bytes()
        .await
        .map_err(|error| format!("body failed: {error}"))?;
    if bytes.len() > state.config.body_bytes {
        return Err(format!(
            "body limit exceeded: {} > {} bytes",
            bytes.len(),
            state.config.body_bytes
        ));
    }
    let body = String::from_utf8_lossy(&bytes).to_string();
    let base = Url::parse(url).map_err(|error| error.to_string())?;
    let domain = base.host_str().unwrap_or_default().to_ascii_lowercase();
    let parsed = ParsedHtml::parse_document(&body);
    let title = select_text(&parsed, "title")
        .filter(|value| !value.is_empty())
        .unwrap_or_else(|| url.to_string());
    let description = select_meta_description(&parsed).unwrap_or_default();
    let text = normalized_text(&parsed.root_element().text().collect::<Vec<_>>().join(" "));
    let text = truncate_chars(&text, DEFAULT_TEXT_LIMIT);
    let links = extract_links(&parsed, &base);

    Ok(FetchedPage {
        url: base.to_string(),
        domain,
        status: status.as_u16(),
        title,
        description,
        text,
        links,
        body_hash_input: body,
    })
}

async fn robots_allowed(
    client: &reqwest::Client,
    url: &str,
    user_agent: &str,
) -> Result<(), String> {
    let robots_url =
        texting_robots::get_robots_url(url).map_err(|error| format!("robots url: {error}"))?;
    let response = match client.get(&robots_url).send().await {
        Ok(response) => response,
        Err(error) => {
            return Ok(warn!("robots fetch failed for {url}: {error}"));
        }
    };
    let status = response.status().as_u16();
    if matches!(status, 401 | 403) {
        return Err(format!("robots.txt status {status} disallows crawl"));
    }
    if status == 404 || !response.status().is_success() {
        return Ok(());
    }
    let bytes = response
        .bytes()
        .await
        .map_err(|error| format!("robots body: {error}"))?;
    match Robot::new(user_agent, &bytes) {
        Ok(robot) if robot.allowed(url) => Ok(()),
        Ok(_) => Err("robots disallowed".to_string()),
        Err(error) => {
            warn!("malformed robots.txt for {url}: {error}");
            Ok(())
        }
    }
}

fn run_search_sync(corpus: &Corpus, query: &str, limit: usize) -> SearchResponse {
    let total_pages = corpus.pages.len();
    let tokens = tokenize(query);
    let hits = if tokens.is_empty() {
        recent_pages(corpus, limit)
    } else {
        ranked_pages(corpus, &tokens, limit)
    };
    let graph = build_search_graph(corpus, &hits);
    SearchResponse {
        query: query.to_string(),
        total_pages,
        hits,
        graph,
    }
}

async fn run_search(state: &AppState, query: &str, limit: usize) -> SearchResponse {
    let corpus = state.corpus.read().await;
    run_search_sync(&corpus, query, limit.clamp(1, 50))
}

fn recent_pages(corpus: &Corpus, limit: usize) -> Vec<SearchHit> {
    let mut pages = corpus.pages.values().collect::<Vec<_>>();
    pages.sort_by_key(|page| std::cmp::Reverse(page.fetched_at_unix_ms));
    pages
        .into_iter()
        .take(limit)
        .map(|page| SearchHit {
            page_id: page.id.clone(),
            url: page.url.clone(),
            title: page.title.clone(),
            description: page.description.clone(),
            score: 0.0,
            snippet: snippet(&page.text, &[]),
        })
        .collect()
}

fn ranked_pages(corpus: &Corpus, tokens: &[String], limit: usize) -> Vec<SearchHit> {
    let mut doc_freq = HashMap::<String, usize>::new();
    for page in corpus.pages.values() {
        let unique = tokenize(&format!("{} {} {}", page.title, page.url, page.text))
            .into_iter()
            .collect::<BTreeSet<_>>();
        for token in unique {
            *doc_freq.entry(token).or_default() += 1;
        }
    }

    let corpus_len = corpus.pages.len().max(1) as f64;
    let mut scored = corpus
        .pages
        .values()
        .filter_map(|page| {
            let haystack = tokenize(&format!("{} {} {}", page.title, page.url, page.text));
            let mut counts = HashMap::<&str, usize>::new();
            for token in &haystack {
                *counts.entry(token.as_str()).or_default() += 1;
            }
            let mut score = 0.0f64;
            for token in tokens {
                let tf = *counts.get(token.as_str()).unwrap_or(&0) as f64;
                if tf == 0.0 {
                    continue;
                }
                let df = *doc_freq.get(token).unwrap_or(&0) as f64;
                let idf = ((corpus_len + 1.0) / (df + 1.0)).ln() + 1.0;
                score += (1.0 + tf.ln()) * idf;
                if page.title.to_ascii_lowercase().contains(token) {
                    score += 2.0 * idf;
                }
                if page.url.to_ascii_lowercase().contains(token) {
                    score += 0.7 * idf;
                }
            }
            (score > 0.0).then(|| SearchHit {
                page_id: page.id.clone(),
                url: page.url.clone(),
                title: page.title.clone(),
                description: page.description.clone(),
                score,
                snippet: snippet(&page.text, tokens),
            })
        })
        .collect::<Vec<_>>();
    scored.sort_by(|left, right| {
        right
            .score
            .partial_cmp(&left.score)
            .unwrap_or(std::cmp::Ordering::Equal)
            .then_with(|| left.url.cmp(&right.url))
    });
    scored.truncate(limit);
    scored
}

fn build_search_graph(corpus: &Corpus, hits: &[SearchHit]) -> SearchGraph {
    let mut node_ids = BTreeSet::<String>::new();
    for hit in hits {
        node_ids.insert(hit.page_id.clone());
    }
    for link in corpus.links.values() {
        if node_ids.contains(&link.from_page_id) || node_ids.contains(&link.to_page_id) {
            node_ids.insert(link.from_page_id.clone());
            node_ids.insert(link.to_page_id.clone());
        }
    }

    let nodes = node_ids
        .iter()
        .filter_map(|id| corpus.pages.get(id))
        .map(|page| SearchNode {
            id: page.id.clone(),
            url: page.url.clone(),
            title: page.title.clone(),
            kind: if hits.iter().any(|hit| hit.page_id == page.id) {
                "hit".to_string()
            } else {
                "neighbor".to_string()
            },
        })
        .collect::<Vec<_>>();
    let node_ids = nodes
        .iter()
        .map(|node| node.id.clone())
        .collect::<BTreeSet<_>>();
    let links = corpus
        .links
        .values()
        .filter(|link| node_ids.contains(&link.from_page_id) && node_ids.contains(&link.to_page_id))
        .map(|link| SearchLink {
            source: link.from_page_id.clone(),
            target: link.to_page_id.clone(),
            anchor_text: link.anchor_text.clone(),
        })
        .collect();
    SearchGraph { nodes, links }
}

async fn load_corpus(path: &FsPath) -> Result<Corpus, Box<dyn std::error::Error>> {
    match fs::read(path).await {
        Ok(bytes) => Ok(serde_json::from_slice(&bytes)?),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(Corpus::default()),
        Err(error) => Err(Box::new(error)),
    }
}

async fn persist_corpus(state: &AppState) -> Result<(), Box<dyn std::error::Error>> {
    fs::create_dir_all(&state.config.data_dir).await?;
    let corpus = state.corpus.read().await.clone();
    let bytes = serde_json::to_vec_pretty(&corpus)?;
    let tmp_path = state.config.corpus_path.with_extension("json.tmp");
    fs::write(&tmp_path, bytes).await?;
    fs::rename(tmp_path, &state.config.corpus_path).await?;
    Ok(())
}

fn extract_links(parsed: &ParsedHtml, base: &Url) -> Vec<DiscoveredLink> {
    let selector = Selector::parse("a[href]").expect("valid selector");
    let mut seen = BTreeSet::new();
    let mut links = Vec::new();
    for element in parsed.select(&selector) {
        let Some(href) = element.value().attr("href") else {
            continue;
        };
        let Ok(url) = base.join(href) else {
            continue;
        };
        if !matches!(url.scheme(), "http" | "https") {
            continue;
        }
        let anchor_text = normalized_text(&element.text().collect::<Vec<_>>().join(" "));
        let url = url.to_string();
        if seen.insert(url.clone()) {
            links.push(DiscoveredLink {
                url,
                anchor_text: truncate_chars(&anchor_text, 160),
            });
        }
    }
    links
}

fn select_text(parsed: &ParsedHtml, selector: &str) -> Option<String> {
    let selector = Selector::parse(selector).ok()?;
    parsed
        .select(&selector)
        .next()
        .map(|element| normalized_text(&element.text().collect::<Vec<_>>().join(" ")))
}

fn select_meta_description(parsed: &ParsedHtml) -> Option<String> {
    let selector =
        Selector::parse(r#"meta[name="description"], meta[property="og:description"]"#).ok()?;
    parsed
        .select(&selector)
        .find_map(|element| element.value().attr("content"))
        .map(normalized_text)
        .filter(|value| !value.is_empty())
}

fn canonicalize_url(raw: &str) -> Result<Url, String> {
    let mut url = Url::parse(raw).map_err(|error| error.to_string())?;
    if !matches!(url.scheme(), "http" | "https") {
        return Err("only http and https URLs are crawlable".to_string());
    }
    url.set_fragment(None);
    let _ = url.set_username("");
    let _ = url.set_password(None);
    Ok(url)
}

fn guard_url(url: Url) -> Result<Url, String> {
    let host = url
        .host()
        .ok_or_else(|| "URL is missing host".to_string())?;
    match host {
        Host::Ipv4(ip) if private_ip(IpAddr::V4(ip)) => {
            Err("private or loopback IPv4 URL blocked".to_string())
        }
        Host::Ipv6(ip) if private_ip(IpAddr::V6(ip)) => {
            Err("private or loopback IPv6 URL blocked".to_string())
        }
        Host::Domain(domain) if matches!(domain, "localhost" | "metadata.google.internal") => {
            Err("local metadata host blocked".to_string())
        }
        _ => Ok(url),
    }
}

fn private_ip(ip: IpAddr) -> bool {
    match ip {
        IpAddr::V4(ip) => {
            ip.is_private()
                || ip.is_loopback()
                || ip.is_link_local()
                || ip.is_broadcast()
                || ip.is_documentation()
                || ip.octets()[0] == 0
        }
        IpAddr::V6(ip) => ip.is_loopback() || ip.is_unspecified() || ip.is_unique_local(),
    }
}

fn host_allowed(raw: &str, seed_domains: &BTreeSet<String>) -> bool {
    Url::parse(raw)
        .ok()
        .and_then(|url| url.host_str().map(|host| host.to_ascii_lowercase()))
        .is_some_and(|host| seed_domains.contains(&host))
}

fn require_write_token(state: &AppState, headers: &HeaderMap) -> Result<(), StatusCode> {
    let Some(token) = state.config.write_token.as_deref() else {
        return Ok(());
    };
    let header = headers
        .get(axum::http::header::AUTHORIZATION)
        .and_then(|value| value.to_str().ok())
        .ok_or(StatusCode::UNAUTHORIZED)?;
    let supplied = header
        .strip_prefix("Bearer ")
        .ok_or(StatusCode::UNAUTHORIZED)?;
    if supplied == token {
        Ok(())
    } else {
        Err(StatusCode::FORBIDDEN)
    }
}

fn render_search_html(response: &SearchResponse) -> String {
    let graph_json = serde_json::to_string(&response.graph)
        .unwrap_or_else(|_| "{}".to_string())
        .replace("</", "<\\/");
    let mut hits = String::new();
    for hit in &response.hits {
        hits.push_str(&format!(
            r#"<article class="result"><a href="{url}">{title}</a><p class="url">{url}</p><p>{snippet}</p></article>"#,
            url = escape_html(&hit.url),
            title = escape_html(&hit.title),
            snippet = escape_html(&hit.snippet),
        ));
    }
    if hits.is_empty() {
        hits.push_str(
            r#"<p class="empty">No pages matched. Add seeds with <code>POST /crawl</code>.</p>"#,
        );
    }

    format!(
        r#"<!doctype html>
<html lang="en">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>RustyWeb Search</title>
<style>
:root {{ color-scheme: light dark; font-family: Inter, ui-sans-serif, system-ui, -apple-system, BlinkMacSystemFont, "Segoe UI", sans-serif; }}
body {{ margin: 0; background: #f6f7f2; color: #181a1f; }}
main {{ max-width: 1080px; margin: 0 auto; padding: 32px 20px 56px; }}
h1 {{ font-size: clamp(2rem, 5vw, 4.4rem); line-height: .9; margin: 0 0 20px; letter-spacing: 0; }}
form {{ display: flex; gap: 8px; margin: 0 0 24px; }}
input {{ flex: 1; min-width: 0; padding: 14px 16px; border: 1px solid #b7bdc7; border-radius: 6px; font: inherit; background: #fff; color: #181a1f; }}
button {{ padding: 14px 18px; border: 0; border-radius: 6px; background: #155d55; color: white; font: inherit; font-weight: 700; cursor: pointer; }}
.meta {{ color: #4f5867; margin: 0 0 20px; }}
.layout {{ display: grid; grid-template-columns: minmax(0, 1.2fr) minmax(280px, .8fr); gap: 22px; align-items: start; }}
.result {{ padding: 16px 0; border-top: 1px solid #d5d9df; }}
.result a {{ color: #0c3f78; font-weight: 800; font-size: 1.08rem; text-decoration-thickness: 1px; }}
.result p {{ margin: 6px 0 0; line-height: 1.55; }}
.url {{ color: #247045; font-size: .9rem; overflow-wrap: anywhere; }}
.graph {{ min-height: 360px; border: 1px solid #d5d9df; border-radius: 8px; background: #fff; padding: 14px; }}
.node {{ display: block; border-top: 1px solid #e6e8ed; padding: 10px 0; color: #1f2937; text-decoration: none; }}
.node strong {{ display: block; }}
.node span {{ color: #6b7280; font-size: .84rem; overflow-wrap: anywhere; }}
.empty {{ padding: 20px; background: #fff; border: 1px solid #d5d9df; border-radius: 8px; }}
@media (max-width: 760px) {{ .layout {{ grid-template-columns: 1fr; }} form {{ flex-direction: column; }} }}
@media (prefers-color-scheme: dark) {{
  body {{ background: #111318; color: #f5f7fb; }}
  input, .graph, .empty {{ background: #191d24; color: #f5f7fb; border-color: #333b49; }}
  .result {{ border-color: #333b49; }}
  .result a {{ color: #8cc8ff; }}
  .url {{ color: #7ee2a0; }}
  .meta, .node span {{ color: #aab3c2; }}
  .node {{ color: #f5f7fb; border-color: #333b49; }}
}}
</style>
</head>
<body>
<main>
<h1>RustyWeb</h1>
<form action="/search" method="get">
<input name="q" value="{query}" placeholder="Search the crawled web">
<button type="submit">Search</button>
</form>
<p class="meta">{count} pages indexed. Query: <strong>{query_label}</strong></p>
<section class="layout">
<div>{hits}</div>
<aside class="graph"><h2>Result Graph</h2><div id="graph"></div></aside>
</section>
</main>
<script id="graph-data" type="application/json">{graph_json}</script>
<script>
const data = JSON.parse(document.getElementById('graph-data').textContent);
const root = document.getElementById('graph');
if (!data.nodes || data.nodes.length === 0) {{
  root.textContent = 'No graph yet.';
}} else {{
  for (const node of data.nodes) {{
    const a = document.createElement('a');
    a.className = 'node';
    a.href = node.url;
    const title = document.createElement('strong');
    title.textContent = node.title || node.url;
    const url = document.createElement('span');
    url.textContent = node.url;
    a.append(title, url);
    root.append(a);
  }}
}}
</script>
</body>
</html>"#,
        query = escape_html(&response.query),
        query_label = if response.query.trim().is_empty() {
            "browse".to_string()
        } else {
            escape_html(&response.query)
        },
        count = response.total_pages,
        hits = hits,
        graph_json = graph_json,
    )
}

fn tokenize(value: &str) -> Vec<String> {
    value
        .split(|ch: char| !ch.is_alphanumeric())
        .map(str::trim)
        .filter(|part| part.len() >= 2)
        .map(|part| part.to_ascii_lowercase())
        .collect()
}

fn snippet(text: &str, tokens: &[String]) -> String {
    if tokens.is_empty() {
        return truncate_chars(text, 220);
    }
    let lower = text.to_ascii_lowercase();
    let start = tokens
        .iter()
        .filter_map(|token| lower.find(token))
        .min()
        .unwrap_or(0);
    let start = start.saturating_sub(80);
    truncate_chars(&text[start..], 260)
}

fn normalized_text(value: &str) -> String {
    value.split_whitespace().collect::<Vec<_>>().join(" ")
}

fn truncate_chars(value: &str, limit: usize) -> String {
    value.chars().take(limit).collect()
}

fn escape_html(value: &str) -> String {
    value
        .replace('&', "&amp;")
        .replace('<', "&lt;")
        .replace('>', "&gt;")
        .replace('"', "&quot;")
        .replace('\'', "&#39;")
}

fn page_id(url: &str) -> String {
    format!("page:{}", blake3::hash(url.as_bytes()).to_hex())
}

fn link_id(from: &str, to: &str) -> String {
    format!(
        "link:{}",
        blake3::hash(format!("{from}->{to}").as_bytes()).to_hex()
    )
}

fn content_hash(value: &str) -> String {
    format!("blake3:{}", blake3::hash(value.as_bytes()).to_hex())
}

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|duration| duration.as_millis().min(u128::from(u64::MAX)) as u64)
        .unwrap_or_default()
}

fn env_usize(key: &str, default: usize) -> usize {
    std::env::var(key)
        .ok()
        .and_then(|value| value.parse::<usize>().ok())
        .unwrap_or(default)
}

fn env_bool(key: &str, default: bool) -> bool {
    std::env::var(key)
        .ok()
        .map(|value| {
            matches!(
                value.to_ascii_lowercase().as_str(),
                "1" | "true" | "yes" | "on"
            )
        })
        .unwrap_or(default)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn private_urls_are_blocked() {
        let url = canonicalize_url("http://127.0.0.1/private").unwrap();
        assert!(guard_url(url).is_err());
    }

    #[test]
    fn search_scores_title_matches() {
        let mut corpus = Corpus::default();
        corpus.upsert_page(
            PageRecord {
                id: "page:a".to_string(),
                url: "https://example.com/a".to_string(),
                domain: "example.com".to_string(),
                title: "Civic Search Systems".to_string(),
                description: String::new(),
                text: "A note about local search.".to_string(),
                status: 200,
                fetched_at_unix_ms: 1,
                content_hash: "hash:a".to_string(),
            },
            Vec::new(),
        );
        let out = run_search_sync(&corpus, "civic", 10);
        assert_eq!(out.hits.len(), 1);
        assert_eq!(out.hits[0].url, "https://example.com/a");
    }
}
