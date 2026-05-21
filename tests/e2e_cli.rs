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

fn test_env(root: &Path) -> Vec<(String, String)> {
    let home = root.join("home");
    let xdg_config = home.join(".config");
    let xdg_state = home.join(".local/state");
    fs::create_dir_all(&xdg_config).unwrap();
    fs::create_dir_all(&xdg_state).unwrap();

    vec![
        ("HOME".to_string(), home.display().to_string()),
        (
            "XDG_CONFIG_HOME".to_string(),
            xdg_config.display().to_string(),
        ),
        (
            "XDG_STATE_HOME".to_string(),
            xdg_state.display().to_string(),
        ),
    ]
}

fn run_ok(args: &[&str], envs: &[(String, String)], extra_envs: &[(&str, &str)]) -> String {
    let mut command = Command::new(bin());
    command.args(args);
    for (key, value) in envs {
        command.env(key, value);
    }
    for (key, value) in extra_envs {
        command.env(key, value);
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

fn run_fail(args: &[&str], envs: &[(String, String)], extra_envs: &[(&str, &str)]) -> String {
    let mut command = Command::new(bin());
    command.args(args);
    for (key, value) in envs {
        command.env(key, value);
    }
    for (key, value) in extra_envs {
        command.env(key, value);
    }

    let output = command.output().unwrap();
    assert!(
        !output.status.success(),
        "command unexpectedly succeeded: {:?}\nstdout:\n{}\nstderr:\n{}",
        args,
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    String::from_utf8_lossy(&output.stderr).into_owned()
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

fn write_multishard_fixture(root: &Path) {
    write_gz_shard_from_fixture(
        "multishard_records_0.ndjson",
        &root.join("aarecords__0.json.gz"),
    );
    write_gz_shard_from_fixture(
        "multishard_records_1.ndjson",
        &root.join("aarecords__1.json.gz"),
    );
}

#[test]
fn config_cli_supports_init_and_json() {
    let root = unique_temp_dir("config");
    let envs = test_env(&root);

    let init_out = run_ok(&["config", "init"], &envs, &[]);
    assert!(init_out.contains("wrote config:"));

    let config_json = run_ok(&["config", "--json"], &envs, &[]);
    let value: Value = serde_json::from_str(&config_json).unwrap();
    assert_eq!(value["kind"], "config_report");
    assert!(
        value["values"]["state_path"]["value"]
            .as_str()
            .unwrap()
            .contains("arcana")
    );
    assert!(
        value["values"]["corpus_store_path"]["value"]
            .as_str()
            .unwrap()
            .contains("corpora")
    );
    assert!(
        value["values"]["index_store_path"]["value"]
            .as_str()
            .unwrap()
            .contains("indexes")
    );
}

#[test]
fn source_aa_refresh_search_doc_status_and_reindex_end_to_end() {
    let root = unique_temp_dir("refresh-search");
    let envs = test_env(&root);
    run_ok(&["config", "init"], &envs, &[]);

    let shard = root.join("aarecords__0.json.gz");
    write_gz_shard_from_fixture("sample_records.ndjson", &shard);

    let refresh_out = run_ok(
        &[
            "source",
            "aa",
            "refresh",
            "--input",
            root.to_str().unwrap(),
            "--max-shards",
            "1",
            "--max-records",
            "2",
        ],
        &envs,
        &[],
    );
    assert!(refresh_out.contains("refresh source aa"));
    assert!(refresh_out.contains("document_count: 2"));

    let status_json = run_ok(&["status", "--json"], &envs, &[]);
    let status_value: Value = serde_json::from_str(&status_json).unwrap();
    assert_eq!(status_value["kind"], "status_report");
    assert_eq!(status_value["aa"]["source"], "aa");
    assert_eq!(status_value["aa"]["document_count"], 2);

    let show_json = run_ok(&["source", "aa", "show", "--json"], &envs, &[]);
    let show_value: Value = serde_json::from_str(&show_json).unwrap();
    assert_eq!(show_value["kind"], "source_show_report");
    assert_eq!(show_value["state"]["document_count"], 2);

    let search_out = run_ok(&["search", "large language models"], &envs, &[]);
    assert!(search_out.contains("aa:aa-llm-1"));

    let exact_json = run_ok(&["search", "isbn:9780131103627", "--json"], &envs, &[]);
    let exact_value: Value = serde_json::from_str(&exact_json).unwrap();
    assert_eq!(exact_value["results"][0]["document_id"], "aa:aa-llm-1");

    let show_doc_out = run_ok(
        &["search", "--show-doc", "n-of-1 trials in health"],
        &envs,
        &[],
    );
    assert!(show_doc_out.contains("doc 1:"));
    assert!(show_doc_out.contains("document_id: aa:aa-nof1-1"));

    let doc_out = run_ok(&["doc", "aa:aa-llm-1"], &envs, &[]);
    assert!(doc_out.contains("document_id: aa:aa-llm-1"));
    assert!(doc_out.contains("title:"));

    let reindex_out = run_ok(&["source", "aa", "reindex"], &envs, &[]);
    assert!(reindex_out.contains("reindex source aa"));

    let search_after_reindex = run_ok(&["search", "large language models"], &envs, &[]);
    assert!(search_after_reindex.contains("aa:aa-llm-1"));
}

#[test]
fn source_aa_refresh_supports_language_subset_and_sharded_corpus() {
    let root = unique_temp_dir("subset-sharded");
    let envs = test_env(&root);
    run_ok(&["config", "init"], &envs, &[]);
    write_multishard_fixture(&root);

    let refresh_out = run_ok(
        &[
            "source",
            "aa",
            "refresh",
            "--input",
            root.to_str().unwrap(),
            "--language",
            "en",
            "--language",
            "fr",
        ],
        &envs,
        &[],
    );
    assert!(refresh_out.contains("subset.languages_any: en, fr"));
    assert!(refresh_out.contains("shard_count: 2"));
    assert!(refresh_out.contains("parsed_document_count: 4"));
    assert!(refresh_out.contains("document_count: 2"));
    assert!(refresh_out.contains("filtered_out_document_count: 2"));

    let show_json = run_ok(&["source", "aa", "show", "--json"], &envs, &[]);
    let show_value: Value = serde_json::from_str(&show_json).unwrap();
    assert_eq!(show_value["state"]["shard_count"], 2);
    assert_eq!(show_value["state"]["parsed_document_count"], 4);
    assert_eq!(show_value["state"]["document_count"], 2);
    assert_eq!(show_value["state"]["filtered_out_document_count"], 2);
    assert_eq!(show_value["state"]["subset"]["languages_any"][0], "en");
    assert_eq!(show_value["state"]["subset"]["languages_any"][1], "fr");

    let corpus_path = PathBuf::from(show_value["state"]["corpus_path"].as_str().unwrap());
    assert!(corpus_path.is_dir());
    assert!(corpus_path.join("manifest.yaml").exists());
    assert!(corpus_path.join("router.sqlite").exists());
    assert!(corpus_path.join("shards/00000.sqlite").exists());
    assert!(corpus_path.join("shards/00001.sqlite").exists());

    let status_json = run_ok(&["status", "--json"], &envs, &[]);
    let status_value: Value = serde_json::from_str(&status_json).unwrap();
    assert_eq!(status_value["aa"]["subset"]["languages_any"][0], "en");
    assert_eq!(status_value["aa"]["document_count"], 2);

    let keyword_out = run_ok(&["search", "English Search Handbook"], &envs, &[]);
    assert!(keyword_out.contains("aa:aa-en-1"));

    let show_doc_out = run_ok(&["search", "--show-doc", "Traité Français"], &envs, &[]);
    assert!(show_doc_out.contains("document_id: aa:aa-fr-1"));

    let isbn_json = run_ok(&["search", "isbn:9780000000001", "--json"], &envs, &[]);
    let isbn_value: Value = serde_json::from_str(&isbn_json).unwrap();
    assert_eq!(isbn_value["results"][0]["document_id"], "aa:aa-en-1");

    let doi_json = run_ok(&["search", "doi:10.1000/fr-search", "--json"], &envs, &[]);
    let doi_value: Value = serde_json::from_str(&doi_json).unwrap();
    assert_eq!(doi_value["results"][0]["document_id"], "aa:aa-fr-1");

    let no_language_json = run_ok(&["search", "doi:10.1000/no-language", "--json"], &envs, &[]);
    let no_language_value: Value = serde_json::from_str(&no_language_json).unwrap();
    assert_eq!(no_language_value["result_count"], 0);

    let doc_err = run_fail(&["doc", "aa:aa-de-1"], &envs, &[]);
    assert!(doc_err.contains("document not found: aa:aa-de-1"));

    let reindex_out = run_ok(&["source", "aa", "reindex"], &envs, &[]);
    assert!(reindex_out.contains("shard_count: 2"));
    assert!(reindex_out.contains("document_count: 2"));
}

#[test]
fn source_aa_refresh_can_publish_corpus_without_index_then_reindex() {
    let root = unique_temp_dir("refresh-no-index");
    let envs = test_env(&root);
    run_ok(&["config", "init"], &envs, &[]);

    let shard = root.join("aarecords__0.json.gz");
    write_gz_shard_from_fixture("sample_records.ndjson", &shard);

    let refresh_out = run_ok(
        &[
            "source",
            "aa",
            "refresh",
            "--input",
            root.to_str().unwrap(),
            "--max-shards",
            "1",
            "--max-records",
            "2",
            "--no-index",
        ],
        &envs,
        &[],
    );
    assert!(refresh_out.contains("index_built: false"));
    assert!(refresh_out.contains("document_count: 2"));

    let show_json = run_ok(&["source", "aa", "show", "--json"], &envs, &[]);
    let show_value: Value = serde_json::from_str(&show_json).unwrap();
    assert_eq!(show_value["state"]["index_built"], false);
    assert_eq!(show_value["index_size_bytes"], 0);

    let exact_json = run_ok(&["search", "isbn:9780131103627", "--json"], &envs, &[]);
    let exact_value: Value = serde_json::from_str(&exact_json).unwrap();
    assert_eq!(exact_value["results"][0]["document_id"], "aa:aa-llm-1");

    let keyword_err = run_fail(&["search", "large language models"], &envs, &[]);
    assert!(keyword_err.contains("live index does not exist"));
    assert!(keyword_err.contains("source aa reindex"));

    let reindex_out = run_ok(&["source", "aa", "reindex"], &envs, &[]);
    assert!(reindex_out.contains("index_built: true"));

    let search_after_reindex = run_ok(&["search", "large language models"], &envs, &[]);
    assert!(search_after_reindex.contains("aa:aa-llm-1"));
}

#[test]
fn old_malformed_corpus_layout_is_rejected() {
    let root = unique_temp_dir("old-layout");
    let envs = test_env(&root);
    run_ok(&["config", "init"], &envs, &[]);

    let corpus_path = root
        .join("home")
        .join(".local/state")
        .join("arcana/corpora/aa/corpus");
    fs::create_dir_all(corpus_path.parent().unwrap()).unwrap();
    fs::write(&corpus_path, b"old-layout").unwrap();

    let error = run_fail(&["doc", "aa:anything"], &envs, &[]);
    assert!(error.contains("old incompatible file layout"));
    assert!(error.contains("source aa refresh"));
}

#[test]
fn source_aa_download_cli_supports_document_and_exact_lookup() {
    let root = unique_temp_dir("download");
    let envs = test_env(&root);
    run_ok(&["config", "init"], &envs, &[]);

    let shard = root.join("aarecords__0.json.gz");
    write_gz_shard_from_fixture("sample_records.ndjson", &shard);
    run_ok(
        &[
            "source",
            "aa",
            "refresh",
            "--input",
            root.to_str().unwrap(),
            "--max-shards",
            "1",
            "--max-records",
            "2",
        ],
        &envs,
        &[],
    );

    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap();
    let server = tiny_http::Server::from_listener(listener, None).unwrap();
    let file_bytes = b"not-the-real-book".to_vec();
    let handle = std::thread::spawn(move || {
        for _ in 0..4 {
            let request = server.recv().unwrap();
            match request.url() {
                "/dyn/api/fast_download.json?md5=c84811df7468e86be9e2b9e325326fd0&key=test-key" => {
                    request
                        .respond(
                            tiny_http::Response::from_string(format!(
                                "{{\"download_url\":\"http://{address}/files/book.pdf\",\"error\":null}}"
                            ))
                            .with_status_code(200),
                        )
                        .unwrap();
                }
                "/files/book.pdf" => {
                    request
                        .respond(
                            tiny_http::Response::from_data(file_bytes.clone())
                                .with_status_code(200),
                        )
                        .unwrap();
                }
                other => panic!("unexpected request path: {other}"),
            }
        }
    });

    let api_url = format!("http://{address}/dyn/api/fast_download.json");
    let download_out = run_ok(
        &[
            "source",
            "aa",
            "download",
            "aa:aa-nof1-1",
            "--api-url",
            &api_url,
            "--output-dir",
            root.join("downloads").to_str().unwrap(),
        ],
        &envs,
        &[("ANNAS_ARCHIVE_SECRET_KEY", "test-key")],
    );
    assert!(download_out.contains("downloaded:"));
    assert!(download_out.contains("document_id: aa:aa-nof1-1"));

    let download_json = run_ok(
        &[
            "source",
            "aa",
            "download",
            "isbn:9789401771993",
            "--api-url",
            &api_url,
            "--output-dir",
            root.join("downloads").to_str().unwrap(),
            "--output-name",
            "second.pdf",
            "--json",
        ],
        &envs,
        &[("ANNAS_ARCHIVE_SECRET_KEY", "test-key")],
    );
    let value: Value = serde_json::from_str(&download_json).unwrap();
    assert_eq!(value["kind"], "source_download_report");
    assert_eq!(value["document"]["document_id"], "aa:aa-nof1-1");
    assert_eq!(
        fs::read(root.join("downloads/second.pdf")).unwrap(),
        b"not-the-real-book"
    );

    handle.join().unwrap();
}

#[test]
fn source_aa_mirrors_reports_resolved_api_urls() {
    let root = unique_temp_dir("mirrors");
    let envs = test_env(&root);
    run_ok(&["config", "init"], &envs, &[]);

    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap();
    let handle = std::thread::spawn(move || {
        let (mut stream, _) = listener.accept().unwrap();
        use std::io::{Read, Write};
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
    let mirrors_json = run_ok(
        &[
            "source",
            "aa",
            "mirrors",
            "--json",
            "--wikipedia-raw-url",
            &wikipedia_raw_url,
        ],
        &envs,
        &[],
    );
    let value: Value = serde_json::from_str(&mirrors_json).unwrap();
    assert_eq!(value["kind"], "source_aa_mirrors_report");
    assert_eq!(value["mode"], "wikipedia");
    assert_eq!(value["base_urls"][0], "https://annas-archive.gl");
    assert_eq!(
        value["api_urls"][2],
        "https://annas-archive.gd/dyn/api/fast_download.json"
    );

    handle.join().unwrap();
}
