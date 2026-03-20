use std::fs;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::time::{SystemTime, UNIX_EPOCH};

use flate2::Compression;
use flate2::write::GzEncoder;
use serde_json::Value;

fn bin() -> PathBuf {
    std::env::var_os("CARGO_BIN_EXE_arcana")
        .map(PathBuf::from)
        .expect("CARGO_BIN_EXE_arcana is not set")
}

fn unique_temp_dir(name: &str) -> PathBuf {
    let nonce = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let path = std::env::temp_dir().join(format!("arcana-it-{name}-{nonce}"));
    fs::create_dir_all(&path).unwrap();
    path
}

fn write_gz_shard_from_fixture(fixture_name: &str, output_path: &Path) {
    let fixture_path = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("tests")
        .join("fixtures")
        .join(fixture_name);
    let contents = fs::read(&fixture_path).unwrap();
    let file = fs::File::create(output_path).unwrap();
    let mut encoder = GzEncoder::new(file, Compression::default());
    use std::io::Write;
    encoder.write_all(&contents).unwrap();
    encoder.finish().unwrap();
}

fn write_gz_shard_lines(output_path: &Path, lines: &[String]) {
    let file = fs::File::create(output_path).unwrap();
    let mut encoder = GzEncoder::new(file, Compression::default());
    use std::io::Write;

    for line in lines {
        writeln!(encoder, "{line}").unwrap();
    }

    encoder.finish().unwrap();
}

fn run_ok(args: &[&str]) -> String {
    let output = Command::new(bin()).args(args).output().unwrap();
    assert!(
        output.status.success(),
        "command failed: {:?}\nstdout:\n{}\nstderr:\n{}",
        args,
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    String::from_utf8(output.stdout).unwrap()
}

fn run_ok_with_env(args: &[&str], envs: &[(&str, &str)], remove_envs: &[&str]) -> String {
    let mut command = Command::new(bin());
    command.args(args);
    for (key, value) in envs {
        command.env(key, value);
    }
    for key in remove_envs {
        command.env_remove(key);
    }

    let output = command.output().unwrap();
    assert!(
        output.status.success(),
        "command failed: {:?}\nstdout:\n{}\nstderr:\n{}",
        args,
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    String::from_utf8(output.stdout).unwrap()
}

#[test]
fn ingest_and_activate_corpus_generation_cli_end_to_end() {
    let root = unique_temp_dir("ingest-corpus");
    let workspace = root.join("workspace");
    let shard = root.join("aarecords__0.json.gz");
    write_gz_shard_from_fixture("sample_records.ndjson", &shard);

    let ingest_out = run_ok(&[
        "ingest",
        "aa",
        "--use",
        "--input",
        root.to_str().unwrap(),
        "--workspace",
        workspace.to_str().unwrap(),
        "--corpus",
        "library",
    ]);
    assert!(ingest_out.contains("ingested corpus generation"));
    assert!(ingest_out.contains("active: true"));

    let generations_dir = workspace.join("corpora/library/generations");
    let generation = fs::read_dir(&generations_dir)
        .unwrap()
        .next()
        .unwrap()
        .unwrap()
        .path();
    let generation_name = generation
        .file_name()
        .unwrap()
        .to_string_lossy()
        .into_owned();

    let current = workspace.join("corpora/library/current");
    let target = fs::read_link(&current).unwrap();
    assert_eq!(target, generation);

    let workspace_current = workspace.join("current-corpus");
    let workspace_target = fs::read_link(&workspace_current).unwrap();
    assert_eq!(workspace_target, generation);

    let status_out = run_ok(&["status", "--workspace", workspace.to_str().unwrap()]);
    assert!(status_out.contains("current_corpus.generation_id:"));
    assert!(status_out.contains("current_index: (unset)"));

    let status_json = run_ok(&[
        "status",
        "--json",
        "--workspace",
        workspace.to_str().unwrap(),
    ]);
    let status_value: Value = serde_json::from_str(&status_json).unwrap();
    assert_eq!(status_value["kind"], "status_report");
    assert_eq!(
        status_value["current_corpus"]["generation_id"],
        generation_name.clone()
    );
    assert!(status_value["current_index"].is_null());

    let list_out = run_ok(&["corpus", "list", "--workspace", workspace.to_str().unwrap()]);
    assert!(list_out.contains("corp_"));

    let show_out = run_ok(&[
        "corpus",
        "show",
        &generation_name,
        "--workspace",
        workspace.to_str().unwrap(),
    ]);
    assert!(show_out.contains("generation_id:"));
    assert!(show_out.contains("document_count:"));

    let show_current_out = run_ok(&[
        "corpus",
        "show",
        "--current",
        "--workspace",
        workspace.to_str().unwrap(),
    ]);
    assert!(show_current_out.contains("generation_id:"));

    let show_latest_out = run_ok(&[
        "corpus",
        "show",
        "--latest",
        "--workspace",
        workspace.to_str().unwrap(),
    ]);
    assert!(show_latest_out.contains("generation_id:"));

    let use_explicit_out = run_ok(&[
        "corpus",
        "use",
        &generation_name,
        "--workspace",
        workspace.to_str().unwrap(),
    ]);
    assert!(use_explicit_out.contains("active corpus generation"));

    let use_latest_out = run_ok(&[
        "corpus",
        "use",
        "--latest",
        "--workspace",
        workspace.to_str().unwrap(),
    ]);
    assert!(use_latest_out.contains("active corpus generation"));

    let _ = fs::remove_dir_all(root);
}

#[test]
fn ingest_parallel_shards_keeps_snapshot_inventory_stable() {
    let root = unique_temp_dir("ingest-parallel-order");
    let workspace = root.join("workspace");

    for (index, record_id) in [(0, "123"), (1, "456")] {
        let shard = root.join(format!("aarecords__{index}.json.gz"));
        write_gz_shard_lines(
            &shard,
            &[serde_json::json!({
                "_source": {
                    "id": record_id,
                    "search_only_fields": {
                        "search_title": format!("Title {record_id}")
                    },
                    "file_unified_data": {
                        "identifiers_unified": {}
                    }
                }
            })
            .to_string()],
        );
    }

    run_ok(&[
        "ingest",
        "aa",
        "--input",
        root.to_str().unwrap(),
        "--workspace",
        workspace.to_str().unwrap(),
        "--corpus",
        "library",
        "--jobs",
        "2",
        "--snapshot-max-documents",
        "1",
    ]);

    let generation = fs::read_dir(workspace.join("corpora/library/generations"))
        .unwrap()
        .next()
        .unwrap()
        .unwrap()
        .path();
    let manifest: serde_yaml::Value =
        serde_yaml::from_str(&fs::read_to_string(generation.join("manifest.yaml")).unwrap())
            .unwrap();

    let snapshot_paths: Vec<_> = manifest["snapshots"]
        .as_sequence()
        .unwrap()
        .iter()
        .map(|entry| entry["path"].as_str().unwrap().to_string())
        .collect();
    assert_eq!(
        snapshot_paths,
        vec![
            "snapshots/shard-00000-part-00000.ndjson".to_string(),
            "snapshots/shard-00001-part-00000.ndjson".to_string(),
        ]
    );

    let _ = fs::remove_dir_all(root);
}

#[test]
fn build_activate_and_search_index_cli_end_to_end() {
    let root = unique_temp_dir("index-build");
    let workspace = root.join("workspace");
    let shard = root.join("aarecords__0.json.gz");
    write_gz_shard_from_fixture("sample_records.ndjson", &shard);

    run_ok(&[
        "ingest",
        "aa",
        "--use",
        "--input",
        root.to_str().unwrap(),
        "--workspace",
        workspace.to_str().unwrap(),
        "--corpus",
        "library",
    ]);

    let corpus_generations_dir = workspace.join("corpora/library/generations");
    let corpus_generation = fs::read_dir(&corpus_generations_dir)
        .unwrap()
        .next()
        .unwrap()
        .unwrap()
        .path();
    let corpus_generation_name = corpus_generation
        .file_name()
        .unwrap()
        .to_string_lossy()
        .into_owned();

    let build_out = run_ok(&[
        "index",
        "build",
        "--from",
        &corpus_generation_name,
        "--use",
        "--workspace",
        workspace.to_str().unwrap(),
    ]);
    assert!(build_out.contains("built index generation"));
    assert!(build_out.contains("active: true"));

    let index_generations_dir =
        workspace.join("indexes/library/tantivy/document_lexical/generations");
    let index_generation = fs::read_dir(&index_generations_dir)
        .unwrap()
        .next()
        .unwrap()
        .unwrap()
        .path();
    assert!(index_generation.join("manifest.yaml").exists());
    assert!(index_generation.join("index/meta.json").exists());

    let index_generation_name = index_generation
        .file_name()
        .unwrap()
        .to_string_lossy()
        .into_owned();
    let use_out = run_ok(&[
        "index",
        "use",
        "--latest",
        "--workspace",
        workspace.to_str().unwrap(),
        "--corpus",
        "library",
        "--engine",
        "tantivy",
        "--kind",
        "document_lexical",
    ]);
    assert!(use_out.contains("active index generation"));

    let current = workspace.join("indexes/library/tantivy/document_lexical/current");
    let target = fs::read_link(&current).unwrap();
    assert_eq!(target, index_generation);

    let workspace_current = workspace.join("current-index");
    let workspace_target = fs::read_link(&workspace_current).unwrap();
    assert_eq!(workspace_target, index_generation);

    let status_json = run_ok(&[
        "status",
        "--json",
        "--workspace",
        workspace.to_str().unwrap(),
    ]);
    let status_value: Value = serde_json::from_str(&status_json).unwrap();
    assert_eq!(status_value["kind"], "status_report");
    assert_eq!(
        status_value["current_index"]["generation_id"],
        index_generation_name.clone()
    );
    assert_eq!(
        status_value["current_index"]["built_from_corpus_generation_id"],
        corpus_generation_name.clone()
    );

    std::thread::sleep(std::time::Duration::from_secs(1));
    let second_build_out = run_ok(&[
        "index",
        "build",
        "--from",
        &corpus_generation_name,
        "--workspace",
        workspace.to_str().unwrap(),
    ]);
    assert!(second_build_out.contains("built index generation"));

    let mut index_generations: Vec<_> = fs::read_dir(&index_generations_dir)
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .collect();
    index_generations.sort();
    assert_eq!(index_generations.len(), 2);
    let latest_index_generation = index_generations.pop().unwrap();
    let latest_index_generation_name = latest_index_generation
        .file_name()
        .unwrap()
        .to_string_lossy()
        .into_owned();

    let list_out = run_ok(&[
        "index",
        "list",
        "--workspace",
        workspace.to_str().unwrap(),
        "--corpus",
        "library",
        "--engine",
        "tantivy",
        "--kind",
        "document_lexical",
    ]);
    assert!(list_out.contains("idx_"));

    let show_out = run_ok(&[
        "index",
        "show",
        &index_generation_name,
        "--workspace",
        workspace.to_str().unwrap(),
    ]);
    assert!(show_out.contains("generation_id:"));
    assert!(show_out.contains("index_schema_marker:"));

    let show_current_out = run_ok(&[
        "index",
        "show",
        "--current",
        "--workspace",
        workspace.to_str().unwrap(),
    ]);
    assert!(show_current_out.contains(&index_generation_name));

    let show_latest_out = run_ok(&[
        "index",
        "show",
        "--latest",
        "--workspace",
        workspace.to_str().unwrap(),
    ]);
    assert!(show_latest_out.contains(&latest_index_generation_name));
    assert!(show_latest_out.contains("index_schema_marker:"));

    let inspect_out = run_ok(&[
        "inspect",
        "doc",
        "aa:aa-llm-1",
        "--workspace",
        workspace.to_str().unwrap(),
    ]);
    assert!(inspect_out.contains("document_id: aa:aa-llm-1"));
    assert!(inspect_out.contains("title: Large Language Models in Practice"));

    let inspect_json = run_ok(&[
        "inspect",
        "--json",
        "doc",
        "aa:aa-llm-1",
        "--workspace",
        workspace.to_str().unwrap(),
    ]);
    let inspect_value: Value = serde_json::from_str(&inspect_json).unwrap();
    assert_eq!(inspect_value["kind"], "inspect_document_report");
    assert_eq!(inspect_value["document"]["document_id"], "aa:aa-llm-1");

    let doc_out = run_ok(&[
        "doc",
        "aa:aa-llm-1",
        "--workspace",
        workspace.to_str().unwrap(),
    ]);
    assert!(doc_out.contains("document_id: aa:aa-llm-1"));

    let doc_json = run_ok(&[
        "doc",
        "--json",
        "aa:aa-llm-1",
        "--workspace",
        workspace.to_str().unwrap(),
    ]);
    let doc_value: Value = serde_json::from_str(&doc_json).unwrap();
    assert_eq!(doc_value["kind"], "inspect_document_report");
    assert_eq!(doc_value["document"]["document_id"], "aa:aa-llm-1");

    let search_out = run_ok(&[
        "search",
        "--workspace",
        workspace.to_str().unwrap(),
        "large language models",
    ]);
    assert!(search_out.contains("Large Language Models in Practice"));

    let search_explicit_index_out = run_ok(&[
        "search",
        "--workspace",
        workspace.to_str().unwrap(),
        "--index",
        &index_generation_name,
        "large language models",
    ]);
    assert!(search_explicit_index_out.contains("Large Language Models in Practice"));

    let search_prefix_out = run_ok(&[
        "search",
        "--workspace",
        workspace.to_str().unwrap(),
        "isbn:9780131103627",
    ]);
    assert!(search_prefix_out.contains("Large Language Models in Practice"));

    let search_show_doc_out = run_ok(&[
        "search",
        "--workspace",
        workspace.to_str().unwrap(),
        "--show-doc",
        "large language models",
    ]);
    assert!(search_show_doc_out.contains("document_id: aa:aa-llm-1"));
    assert!(search_show_doc_out.contains("generation_id: corp_"));
    assert!(search_show_doc_out.contains("title: Large Language Models in Practice"));

    let search_json = run_ok(&[
        "search",
        "--workspace",
        workspace.to_str().unwrap(),
        "--json",
        "isbn:9780131103627",
    ]);
    let search_value: Value = serde_json::from_str(&search_json).unwrap();
    assert_eq!(search_value["report_version"], 1);
    assert_eq!(search_value["kind"], "search_report");
    assert_eq!(search_value["request"]["mode"], "isbn");
    assert_eq!(search_value["result_count"], 1);

    let search_show_doc_json = run_ok(&[
        "search",
        "--workspace",
        workspace.to_str().unwrap(),
        "--json",
        "--show-doc",
        "isbn:9780131103627",
    ]);
    let search_show_doc_value: Value = serde_json::from_str(&search_show_doc_json).unwrap();
    assert_eq!(search_show_doc_value["kind"], "search_report");
    assert_eq!(search_show_doc_value["result_count"], 1);
    assert_eq!(
        search_show_doc_value["documents"][0]["document_id"],
        "aa:aa-llm-1"
    );
    assert!(
        search_show_doc_value["inspected_corpus_generation_id"]
            .as_str()
            .unwrap()
            .starts_with("corp_")
    );

    let corpus_old = workspace.join("corpora/library/generations/corp_old_manual");
    fs::create_dir_all(&corpus_old).unwrap();
    fs::write(
        corpus_old.join("manifest.yaml"),
        "manifest_kind: corpus_generation\ngenerated_at: 2026-03-18T12:00:00Z\ngeneration_id: corp_old_manual\ncorpus: library\nsource_adapter: aa\nstats:\n  document_count: 1\n  identifier_count: 0\n  input_record_count: 1\n  dropped_record_count: 0\n  warning_count: 0\nsnapshots:\n  - path: snapshots/part-00000.ndjson\n    format: ndjson\n    compression: null\n    document_count: 1\n",
    )
    .unwrap();
    let corpus_rm_out = run_ok(&[
        "corpus",
        "rm",
        "corp_old_manual",
        "--workspace",
        workspace.to_str().unwrap(),
    ]);
    assert!(corpus_rm_out.contains("removed corpus generation"));
    assert!(!corpus_old.exists());

    let index_old =
        workspace.join("indexes/library/tantivy/document_lexical/generations/idx_old_manual");
    fs::create_dir_all(index_old.join("index")).unwrap();
    fs::write(
        index_old.join("manifest.yaml"),
        "manifest_kind: index_generation\nmanifest_schema: arcana.manifest/index-generation\ngenerated_at: 2026-03-18T12:00:00Z\ngeneration_id: idx_old_manual\ncorpus: library\ncreated_by:\n  arcana_build: test\n  command: test\nengine: tantivy\nindex_kind: document_lexical\nbuilt_from:\n  corpus_generation_id: corp_test\n  source_adapter: aa\n  document_schema_marker: normalized-document/books-papers\nindex_policy:\n  index_schema_marker: tantivy/document_lexical/v1\n  analyzer_marker: tantivy/default\n  ranking_marker: bm25/default\nstats:\n  document_count: 1\n  snapshot_count: 1\n",
    )
    .unwrap();
    let index_rm_out = run_ok(&[
        "index",
        "rm",
        "idx_old_manual",
        "--workspace",
        workspace.to_str().unwrap(),
    ]);
    assert!(index_rm_out.contains("removed index generation"));
    assert!(!index_old.exists());

    let use_out = run_ok(&[
        "index",
        "use",
        "--latest",
        "--workspace",
        workspace.to_str().unwrap(),
    ]);
    assert!(use_out.contains("active index generation"));

    let current = fs::read_link(&current).unwrap();
    assert_eq!(current, latest_index_generation);

    let _ = fs::remove_dir_all(root);
}

#[test]
fn config_cli_supports_path_init_and_json() {
    let root = unique_temp_dir("config-cli");
    let home = root.join("home");
    fs::create_dir_all(&home).unwrap();

    let path_out = run_ok_with_env(
        &["config", "path"],
        &[("HOME", home.to_str().unwrap())],
        &["XDG_CONFIG_HOME", "XDG_DOWNLOAD_DIR"],
    );
    let expected_path = home.join(".config/arcana/config.yaml");
    assert_eq!(path_out.trim(), expected_path.display().to_string());

    let path_json_out = run_ok_with_env(
        &["config", "--json", "path"],
        &[("HOME", home.to_str().unwrap())],
        &["XDG_CONFIG_HOME", "XDG_DOWNLOAD_DIR"],
    );
    let path_json: Value = serde_json::from_str(&path_json_out).unwrap();
    assert_eq!(path_json["report_version"], 1);
    assert_eq!(path_json["kind"], "config_path_report");
    assert_eq!(path_json["path"], expected_path.display().to_string());
    assert_eq!(path_json["exists"], false);

    let init_out = run_ok_with_env(
        &["config", "init"],
        &[("HOME", home.to_str().unwrap())],
        &["XDG_CONFIG_HOME", "XDG_DOWNLOAD_DIR"],
    );
    assert!(init_out.contains("wrote config"));
    assert!(expected_path.is_file());

    let config_text = fs::read_to_string(&expected_path).unwrap();
    assert!(config_text.contains("workspace_path:"));
    assert!(config_text.contains("download_dir:"));
    assert!(config_text.contains("secret_key_env:"));

    let json_out = run_ok_with_env(
        &["config", "--json"],
        &[("HOME", home.to_str().unwrap())],
        &["XDG_CONFIG_HOME", "XDG_DOWNLOAD_DIR"],
    );
    let json: Value = serde_json::from_str(&json_out).unwrap();
    assert_eq!(json["report_version"], 1);
    assert_eq!(json["kind"], "config_report");
    assert_eq!(json["config_exists"], true);
    assert_eq!(json["values"]["workspace_path"]["source"], "config_file");
    assert_eq!(
        json["values"]["secret_key_env"]["value"],
        "ANNAS_ARCHIVE_SECRET_KEY"
    );

    let _ = fs::remove_dir_all(root);
}

#[test]
fn source_aa_download_cli_supports_document_and_exact_lookup() {
    use std::sync::mpsc;
    use std::thread;
    use tiny_http::{Method, Response, Server};

    let root = unique_temp_dir("source-aa-download");
    let workspace = root.join("workspace");
    let downloads = root.join("downloads");
    let shard = root.join("aarecords__0.json.gz");
    write_gz_shard_from_fixture("sample_records.ndjson", &shard);

    run_ok(&[
        "ingest",
        "aa",
        "--use",
        "--input",
        root.to_str().unwrap(),
        "--workspace",
        workspace.to_str().unwrap(),
        "--corpus",
        "library",
    ]);

    run_ok(&[
        "index",
        "build",
        "--use",
        "--workspace",
        workspace.to_str().unwrap(),
    ]);

    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap();
    drop(listener);

    let server = Server::http(address).unwrap();
    let (tx, rx) = mpsc::channel();
    let file_bytes = b"not-the-real-book".to_vec();

    let handle = thread::spawn(move || {
        for _ in 0..4 {
            let request = server.recv().unwrap();
            match request.url() {
                "/dyn/api/fast_download.json?md5=c84811df7468e86be9e2b9e325326fd0&key=test-key" => {
                    assert_eq!(request.method(), &Method::Get);
                    let response = Response::from_string(format!(
                        "{{\"download_url\":\"http://{address}/files/book.pdf\",\"error\":null}}"
                    ))
                    .with_status_code(200);
                    request.respond(response).unwrap();
                }
                "/files/book.pdf" => {
                    assert_eq!(request.method(), &Method::Get);
                    request
                        .respond(Response::from_data(file_bytes.clone()).with_status_code(200))
                        .unwrap();
                }
                other => panic!("unexpected request path: {other}"),
            }
        }
        tx.send(()).unwrap();
    });

    let api_url = format!("http://{address}/dyn/api/fast_download.json");
    let download_out = run_ok_with_env(
        &[
            "source",
            "aa",
            "download",
            "aa:aa-nof1-1",
            "--workspace",
            workspace.to_str().unwrap(),
            "--output-dir",
            downloads.to_str().unwrap(),
            "--api-url",
            &api_url,
        ],
        &[("ANNAS_ARCHIVE_SECRET_KEY", "test-key")],
        &[],
    );
    assert!(download_out.contains("downloaded:"));
    assert!(download_out.contains("document_id: aa:aa-nof1-1"));

    let mut downloaded_files: Vec<_> = fs::read_dir(&downloads)
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .collect();
    downloaded_files.sort();
    assert_eq!(downloaded_files.len(), 1);
    assert_eq!(
        fs::read(&downloaded_files[0]).unwrap(),
        b"not-the-real-book"
    );

    let download_json = run_ok_with_env(
        &[
            "source",
            "aa",
            "download",
            "isbn:9789401771993",
            "--json",
            "--workspace",
            workspace.to_str().unwrap(),
            "--output-dir",
            downloads.to_str().unwrap(),
            "--output-name",
            "second.pdf",
            "--api-url",
            &api_url,
        ],
        &[("ANNAS_ARCHIVE_SECRET_KEY", "test-key")],
        &[],
    );
    let download_value: Value = serde_json::from_str(&download_json).unwrap();
    assert_eq!(download_value["kind"], "source_download_report");
    assert_eq!(download_value["document"]["document_id"], "aa:aa-nof1-1");
    assert_eq!(download_value["outcome"]["status"], "downloaded");

    let second_file = downloads.join("second.pdf");
    assert_eq!(fs::read(&second_file).unwrap(), b"not-the-real-book");

    rx.recv().unwrap();
    handle.join().unwrap();
    let _ = fs::remove_dir_all(root);
}

#[test]
fn source_aa_mirrors_reports_resolved_api_urls() {
    use std::io::{Read, Write};
    use std::thread;

    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap();

    let handle = thread::spawn(move || {
        let (mut stream, _) = listener.accept().unwrap();
        let mut buffer = [0u8; 4096];
        let read = stream.read(&mut buffer).unwrap();
        let request = String::from_utf8_lossy(&buffer[..read]);
        assert!(request.starts_with("GET /wiki-raw HTTP/1.1\r\n"));

        let body = "{{Infobox website\n| url = {{plainlist |\n* {{URL | https://annas-archive.gl/}}\n* {{URL | https://annas-archive.pk/}}\n* {{URL | https://annas-archive.gd/}}\n}}\n| commercial = No\n}}";
        write!(
            stream,
            "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nContent-Type: text/plain\r\nConnection: close\r\n\r\n{}",
            body.len(),
            body,
        )
        .unwrap();
    });

    let wikipedia_raw_url = format!("http://{address}/wiki-raw");
    let mirrors_json = run_ok(&[
        "source",
        "aa",
        "mirrors",
        "--json",
        "--wikipedia-raw-url",
        &wikipedia_raw_url,
    ]);
    let mirrors_value: Value = serde_json::from_str(&mirrors_json).unwrap();
    assert_eq!(mirrors_value["kind"], "source_aa_mirrors_report");
    assert_eq!(mirrors_value["mode"], "wikipedia");
    assert_eq!(mirrors_value["wikipedia_raw_url"], wikipedia_raw_url);
    assert_eq!(mirrors_value["base_urls"][0], "https://annas-archive.gl");
    assert_eq!(
        mirrors_value["api_urls"][2],
        "https://annas-archive.gd/dyn/api/fast_download.json"
    );

    handle.join().unwrap();

    let override_out = run_ok(&[
        "source",
        "aa",
        "mirrors",
        "--api-url",
        "https://example.invalid/dyn/api/fast_download.json",
    ]);
    assert!(override_out.contains("mode: explicit_api_url"));
    assert!(override_out.contains("api_url: https://example.invalid/dyn/api/fast_download.json"));
}
