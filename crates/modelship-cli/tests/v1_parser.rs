use std::path::Path;

use modelship_cli::v1::{MetaKind, ParseOutcome, parse_from};
use modelship_core::v1::domain::ErrorCode;
use modelship_core::v1::request::{CommandRequest, ModelListState, TargetQueryMode};
use serde_json::{Value, json};
use tempfile::TempDir;

const CWD: &str = "/work/project";

fn request(arguments: &[&str]) -> modelship_core::v1::request::CliRequest {
    match parse_from(arguments, Path::new(CWD)).unwrap() {
        ParseOutcome::Request(request) => request,
        ParseOutcome::Meta(meta) => panic!("unexpected meta output: {:?}", meta.kind),
    }
}

fn request_json(arguments: &[&str]) -> Value {
    serde_json::to_value(request(arguments)).unwrap()
}

#[test]
#[allow(clippy::too_many_lines)]
fn snapshots_all_twelve_command_paths_and_defaults() {
    let cases: &[(&[&str], Value)] = &[
        (
            &["modelship"],
            json!({"output":"text","command":{"command":"overview"}}),
        ),
        (
            &[
                "modelship",
                "pull",
                "huggingface:Qwen/Qwen3@main",
                "--to",
                "../models",
                "--background",
                "--replace",
            ],
            json!({
                "output":"text",
                "command":{"command":"pull","request":{
                    "model":{"source":"huggingface","namespace":"Qwen","repository":"Qwen3","revision":"main"},
                    "storage_root":"/work/models","background":true,"replace":true
                }}
            }),
        ),
        (
            &[
                "modelship",
                "task",
                "--task-id",
                "tsk_01ARZ3NDEKTSV4RRFFQ69G5FAV",
                "--delete",
                "--yes",
                "--dry-run",
                "--json",
            ],
            json!({
                "output":"json",
                "command":{"command":"task_delete","request":{
                    "query":{"mode":"task_id_filter","raw":null,"normalized_name":null,
                        "model_id":null,"task_id":"tsk_01ARZ3NDEKTSV4RRFFQ69G5FAV","source_filter":null},
                    "yes":true,"dry_run":true
                }}
            }),
        ),
        (
            &[
                "modelship",
                "import",
                "./models/Qwen",
                "--name",
                "ＱWEN-Straße",
                "--label",
                "Local",
                "--to",
                "copies",
                "--background",
                "--replace",
            ],
            json!({
                "output":"text",
                "command":{"command":"import","request":{
                    "source_path":"/work/project/models/Qwen","recursive":false,
                    "name":{"display":"ＱWEN-Straße","normalized":"qwen-strasse"},
                    "label":"Local","copy":true,"storage_root":"/work/project/copies",
                    "background":true,"replace":true
                }}
            }),
        ),
        (
            &[
                "modelship",
                "--json",
                "list",
                "Qwen/Qwen3",
                "--source",
                "local",
            ],
            json!({
                "output":"json",
                "command":{"command":"list","request":{
                    "query":{"mode":"universal","raw":"Qwen/Qwen3","normalized_name":null,
                        "model_id":null,"task_id":null,"source_filter":"local"},
                    "state":"all","source":"local","limit":100,"cursor":null
                }}
            }),
        ),
        (
            &["modelship", "show", "tsk_01ARZ3NDEKTS"],
            json!({
                "output":"text",
                "command":{"command":"show","request":{
                    "query":{"mode":"universal","raw":"tsk_01ARZ3NDEKTS","normalized_name":null,
                        "model_id":null,"task_id":null,"source_filter":null}
                }}
            }),
        ),
        (
            &[
                "modelship",
                "remove",
                "qwen-local",
                "--all-revisions",
                "--yes",
            ],
            json!({
                "output":"text",
                "command":{"command":"remove","request":{
                    "query":{"mode":"universal","raw":"qwen-local","normalized_name":null,
                        "model_id":null,"task_id":null,"source_filter":null},
                    "all_revisions":true,"yes":true
                }}
            }),
        ),
        (
            &["modelship", "task"],
            json!({
                "output":"text",
                "command":{"command":"task_list","request":{
                    "state":"default","kind":null,"query":null,"limit":20,"cursor":null
                }}
            }),
        ),
        (
            &["modelship", "task", "Qwen/Qwen3", "--watch"],
            json!({
                "output":"text",
                "command":{"command":"task_watch","request":{
                    "query":{"mode":"universal","raw":"Qwen/Qwen3","normalized_name":null,
                        "model_id":null,"task_id":null,"source_filter":null}
                }}
            }),
        ),
        (
            &["modelship", "task", "tsk_01ARZ3NDEKTS", "--cancel"],
            json!({
                "output":"text",
                "command":{"command":"task_cancel","request":{
                    "query":{"mode":"universal","raw":"tsk_01ARZ3NDEKTS","normalized_name":null,
                        "model_id":null,"task_id":null,"source_filter":null}
                }}
            }),
        ),
        (
            &[
                "modelship",
                "task",
                "qwen-local",
                "--retry",
                "--fresh",
                "--background",
                "--json",
            ],
            json!({
                "output":"json",
                "command":{"command":"task_retry","request":{
                    "query":{"mode":"universal","raw":"qwen-local","normalized_name":null,
                        "model_id":null,"task_id":null,"source_filter":null},
                    "fresh":true,"background":true
                }}
            }),
        ),
        (
            &[
                "modelship",
                "config",
                "--storage",
                "../models",
                "--sources",
                "huggingface,modelscope",
                "--pull-concurrency",
                "12",
            ],
            json!({
                "output":"text",
                "command":{"command":"config","request":{"update":{
                    "storage":"/work/models","sources":["huggingface","modelscope"],
                    "pull_concurrency":12,"reset":null
                }}}
            }),
        ),
    ];

    for (arguments, expected) in cases {
        assert_eq!(
            request_json(arguments),
            *expected,
            "arguments: {arguments:?}"
        );
    }
}

#[test]
fn json_is_global_and_position_independent() {
    let before = request(&["modelship", "--json", "task", "--watch", "tsk_01ARZ3NDEKTS"]);
    let after = request(&["modelship", "task", "tsk_01ARZ3NDEKTS", "--watch", "--json"]);
    assert_eq!(before, after);
}

#[test]
fn help_and_version_are_plain_meta_operations_without_filesystem_effects() {
    let root = TempDir::new().unwrap();
    let help = parse_from(["modelship", "pull", "--json", "--help"], root.path()).unwrap();
    let ParseOutcome::Meta(help) = help else {
        panic!("help parsed as a request");
    };
    assert_eq!(help.kind, MetaKind::Help);
    assert!(help.text.contains("Usage: modelship pull"));
    assert!(!help.text.contains('\u{1b}'));

    let version = parse_from(["modelship", "task", "--version", "--json"], root.path()).unwrap();
    let ParseOutcome::Meta(version) = version else {
        panic!("version parsed as a request");
    };
    assert_eq!(version.kind, MetaKind::Version);
    assert!(version.text.starts_with("modelship "));
    assert!(!version.text.contains('\u{1b}'));
    assert_eq!(std::fs::read_dir(root.path()).unwrap().count(), 0);
}

#[test]
fn root_help_freezes_the_executable_user_flow_examples() {
    let root = TempDir::new().unwrap();
    let help = parse_from(["modelship", "--help"], root.path()).unwrap();
    let ParseOutcome::Meta(help) = help else {
        panic!("help parsed as a request");
    };
    let commands = help
        .text
        .lines()
        .map(str::trim)
        .filter(|line| *line == "modelship" || line.starts_with("modelship "))
        .collect::<Vec<_>>();
    assert_eq!(
        commands,
        [
            "modelship pull Qwen/Qwen3.6-27B",
            "modelship pull Qwen/Qwen3.6-27B --background",
            "modelship list",
            "modelship task Qwen/Qwen3.6-27B --watch",
            "modelship import ./Qwen3.6-27B",
            "modelship show qwen3.6-27b",
            "modelship import ./Qwen3.6-27B --copy",
            "modelship task",
            "modelship show Qwen/Qwen3.6-27B",
            "modelship task Qwen/Qwen3.6-27B --retry",
            "modelship task Qwen/Qwen3.6-27B --retry --fresh",
            "modelship task --task-id tsk_01ARZ3NDEKTSV4RRFFQ69G5FAV --delete --yes",
            "modelship remove modelscope:Qwen/Qwen3.6-27B@a17c9d1e",
        ]
    );
}

#[test]
fn p24_server_commands_freeze_defaults_paths_and_conflicts() {
    assert_eq!(
        request_json(&["modelship", "server", "start"]),
        json!({
            "output":"text",
            "command":{"command":"server_start","request":{
                "host":null,
                "port":null,
                "foreground":false,
                "bootstrap_key":null,
                "bootstrap_key_file":null,
                "tls_cert":null,
                "tls_key":null
            }}
        })
    );
    assert_eq!(
        request_json(&[
            "modelship",
            "server",
            "start",
            "--host",
            "127.0.0.1",
            "--port",
            "0",
            "--foreground",
            "--key-file",
            "secrets/bootstrap-key",
            "--tls-cert",
            "tls/server.pem",
            "--tls-key",
            "tls/server.key",
            "--json",
        ]),
        json!({
            "output":"json",
            "command":{"command":"server_start","request":{
                "host":"127.0.0.1",
                "port":0,
                "foreground":true,
                "bootstrap_key":null,
                "bootstrap_key_file":"/work/project/secrets/bootstrap-key",
                "tls_cert":"/work/project/tls/server.pem",
                "tls_key":"/work/project/tls/server.key"
            }}
        })
    );
    assert!(matches!(
        request(&["modelship", "server", "stop"]).command,
        CommandRequest::ServerStop
    ));
    assert!(matches!(
        request(&["modelship", "server", "status"]).command,
        CommandRequest::ServerStatus
    ));
    assert!(matches!(
        request(&["modelship", "server", "key", "show"]).command,
        CommandRequest::ServerKeyShow
    ));
    let rotate = request(&[
        "modelship",
        "server",
        "key",
        "rotate",
        "--key-file",
        "secrets/next-key",
    ]);
    let CommandRequest::ServerKeyRotate(rotate) = rotate.command else {
        panic!("server key rotate parsed as another command");
    };
    assert_eq!(
        rotate.bootstrap_key_file.unwrap().as_str(),
        "/work/project/secrets/next-key"
    );

    for arguments in [
        vec![
            "modelship",
            "server",
            "start",
            "--key",
            "secret",
            "--key-file",
            "secret-file",
        ],
        vec!["modelship", "server", "start", "--tls-cert", "cert.pem"],
        vec!["modelship", "server", "start", "--tls-key", "key.pem"],
        vec!["modelship", "server", "key", "show", "--json"],
    ] {
        assert_eq!(
            parse_from(arguments, Path::new(CWD)).unwrap_err().code,
            ErrorCode::InvalidArgument
        );
    }
}

#[test]
#[allow(clippy::too_many_lines)]
fn p25_remote_commands_freeze_inputs_defaults_and_conflicts() {
    assert_eq!(
        request_json(&[
            "modelship",
            "login",
            "models.example.com:42137",
            "--alias",
            "gpu-b",
            "--key-file",
            "secrets/bootstrap-key",
            "--fingerprint",
            "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb",
            "--json",
        ]),
        json!({
            "output":"json",
            "command":{"command":"auth_login","request":{
                "remote":"models.example.com:42137",
                "alias":"gpu-b",
                "bootstrap_key_file":"/work/project/secrets/bootstrap-key",
                "bootstrap_key_stdin":false,
                "fingerprint":"bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb",
                "ca_file":null
            }}
        })
    );
    assert_eq!(
        request_json(&["modelship", "logout", "gpu-b"]),
        json!({
            "output":"text",
            "command":{"command":"auth_logout","request":{"remote":"gpu-b","all":false}}
        })
    );
    assert_eq!(
        request_json(&["modelship", "logout", "--all"]),
        json!({
            "output":"text",
            "command":{"command":"auth_logout","request":{"remote":null,"all":true}}
        })
    );
    assert_eq!(
        request_json(&["modelship", "remote", "list"]),
        json!({
            "output":"text",
            "command":{"command":"remote_list","request":{"cursor":null,"limit":100}}
        })
    );
    assert_eq!(
        request_json(&["modelship", "remote", "show", "gpu-b"]),
        json!({
            "output":"text",
            "command":{"command":"remote_show","request":{"remote":"gpu-b"}}
        })
    );
    assert_eq!(
        request_json(&["modelship", "remote", "alias", "gpu-b", "archive-b"]),
        json!({
            "output":"text",
            "command":{"command":"remote_alias","request":{
                "remote":"gpu-b","alias":"archive-b"
            }}
        })
    );
    assert_eq!(
        request_json(&["modelship", "remote", "alias", "gpu-b", "--clear"]),
        json!({
            "output":"text",
            "command":{"command":"remote_alias","request":{"remote":"gpu-b","alias":null}}
        })
    );
    assert_eq!(
        request_json(&[
            "modelship",
            "remote",
            "set-url",
            "gpu-b",
            "https://models.example.com:42137",
            "--ca-file",
            "ca/private-ca.pem",
        ]),
        json!({
            "output":"text",
            "command":{"command":"remote_set_url","request":{
                "remote":"gpu-b",
                "url":"https://models.example.com:42137",
                "fingerprint":null,
                "ca_file":"/work/project/ca/private-ca.pem"
            }}
        })
    );

    for arguments in [
        vec![
            "modelship",
            "login",
            "gpu-b",
            "--key-file",
            "key",
            "--key-stdin",
        ],
        vec![
            "modelship",
            "login",
            "gpu-b",
            "--fingerprint",
            &"b".repeat(64),
            "--ca-file",
            "ca",
        ],
        vec!["modelship", "logout"],
        vec!["modelship", "logout", "gpu-b", "--all"],
        vec!["modelship", "remote", "alias", "gpu-b"],
        vec![
            "modelship",
            "remote",
            "alias",
            "gpu-b",
            "archive-b",
            "--clear",
        ],
        vec![
            "modelship",
            "remote",
            "set-url",
            "gpu-b",
            "http://models.example.com",
        ],
    ] {
        assert_eq!(
            parse_from(arguments, Path::new(CWD)).unwrap_err().code,
            ErrorCode::InvalidArgument
        );
    }
}

#[test]
#[allow(clippy::too_many_lines)]
fn p25_list_and_show_scopes_do_not_change_local_or_hub_grammar() {
    assert_eq!(
        request_json(&["modelship", "list", "--name", "Qwen/Exact"]),
        json!({
            "output":"text",
            "command":{"command":"list","request":{
                "query":{"mode":"name_filter","raw":"Qwen/Exact",
                    "normalized_name":"qwen/exact","model_id":null,"task_id":null,
                    "source_filter":null},
                "state":"all","source":null,"limit":null,"cursor":null
            }}
        })
    );
    assert_eq!(
        request_json(&["modelship", "list", "Qwen/Qwen3", "--remote", "gpu-b"]),
        json!({
            "output":"text",
            "command":{"command":"remote_model_list","request":{
                "remote":"gpu-b","query":"Qwen/Qwen3","cursor":null,"limit":null
            }}
        })
    );
    assert_eq!(
        request_json(&[
            "modelship",
            "list",
            "Qwen/Qwen3",
            "--remote",
            "gpu-b",
            "--json",
        ])["command"]["request"]["limit"],
        100
    );
    assert_eq!(
        request_json(&[
            "modelship",
            "list",
            "Qwen/Qwen3",
            "--remote",
            "gpu-b",
            "--limit",
            "7",
        ])["command"]["request"]["limit"],
        7
    );
    assert_eq!(
        request_json(&["modelship", "list", "--from", "gpu-b", "--json"]),
        json!({
            "output":"json",
            "command":{"command":"model_list_from","request":{
                "remote":"gpu-b",
                "list":{"query":null,"state":"all","source":"modelship","limit":100,"cursor":null}
            }}
        })
    );
    assert_eq!(
        request_json(&[
            "modelship",
            "list",
            "--name",
            "Qwen/Exact",
            "--from",
            "gpu-b",
        ])["command"]["request"]["list"]["query"],
        json!({
            "mode":"name_filter","raw":"Qwen/Exact","normalized_name":"qwen/exact",
            "model_id":null,"task_id":null,"source_filter":"modelship"
        })
    );
    assert_eq!(
        request_json(&[
            "modelship",
            "show",
            "--remote",
            "gpu-b",
            "--model-id",
            "mdl_01ARZ3NDEKTSV4RRFFQ69G5FAV",
        ]),
        json!({
            "output":"text",
            "command":{"command":"remote_model_show","request":{
                "remote":"gpu-b",
                "query":{"mode":"model_id_filter","raw":null,"normalized_name":null,
                    "model_id":"mdl_01ARZ3NDEKTSV4RRFFQ69G5FAV","task_id":null,"source_filter":null}
            }}
        })
    );
    let original = request_json(&["modelship", "pull", "Qwen/Qwen3"]);
    assert_eq!(
        original["command"]["request"]["model"],
        json!({
            "source": null,
            "namespace": "Qwen",
            "repository": "Qwen3",
            "revision": null
        })
    );

    for arguments in [
        vec!["modelship", "list", "--remote", "gpu-b", "--from", "gpu-c"],
        vec![
            "modelship",
            "list",
            "--remote",
            "gpu-b",
            "--source",
            "local",
        ],
        vec![
            "modelship",
            "list",
            "--from",
            "gpu-b",
            "--source",
            "modelship",
        ],
        vec![
            "modelship",
            "show",
            "--remote",
            "gpu-b",
            "--task-id",
            "tsk_01ARZ3NDEKTS",
        ],
        vec![
            "modelship",
            "show",
            "--remote",
            "gpu-b",
            "--source",
            "modelship",
            "Qwen/Qwen3",
        ],
    ] {
        assert_eq!(
            parse_from(arguments, Path::new(CWD)).unwrap_err().code,
            ErrorCode::InvalidArgument
        );
    }
}

#[test]
#[allow(clippy::too_many_lines)]
fn p33_remote_pull_forms_use_colon_peer_shorthand_and_keep_hub_refs() {
    let explicit = request_json(&[
        "modelship",
        "pull",
        "Qwen/Qwen3",
        "--remote",
        "gpu-b",
        "--to",
        "../models",
        "--background",
        "--replace",
    ]);
    assert_eq!(
        explicit,
        json!({
            "output":"text",
            "command":{"command":"remote_pull","request":{
                "model":"Qwen/Qwen3",
                "remote":"gpu-b",
                "alias_shorthand":false,
                "storage_root":"/work/models",
                "background":true,
                "replace":true
            }}
        })
    );

    for (model, remote, normalized_model, alias_shorthand) in [
        ("gpu-b:Qwen/Qwen3", "gpu-b", "Qwen/Qwen3", true),
        (
            "node_aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa:Qwen/Qwen3",
            "node_aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
            "Qwen/Qwen3",
            false,
        ),
        (
            "https://models.example.com/Qwen/Qwen3",
            "https://models.example.com",
            "Qwen/Qwen3",
            false,
        ),
    ] {
        let parsed = request_json(&["modelship", "pull", model]);
        assert_eq!(parsed["command"]["command"], "remote_pull", "{model}");
        assert_eq!(parsed["command"]["request"]["remote"], remote, "{model}");
        assert_eq!(
            parsed["command"]["request"]["model"], normalized_model,
            "{model}"
        );
        assert_eq!(
            parsed["command"]["request"]["alias_shorthand"], alias_shorthand,
            "{model}"
        );
    }

    let hub = request_json(&["modelship", "pull", "Qwen/Qwen3"]);
    assert_eq!(hub["command"]["command"], "pull");
    assert_eq!(
        hub["command"]["request"]["model"],
        json!({
            "source":null,
            "namespace":"Qwen",
            "repository":"Qwen3",
            "revision":null
        })
    );

    for arguments in [
        vec!["modelship", "pull", "https://user@host.example/Qwen/Qwen3"],
        vec!["modelship", "pull", "https://host.example/Qwen/Qwen3?x=1"],
        vec!["modelship", "pull", "https://host.example/Qwen/Qwen3/extra"],
        vec!["modelship", "pull", "host.example:bad/Qwen/Qwen3"],
        vec!["modelship", "pull", "host.example:/Qwen/Qwen3"],
        vec!["modelship", "pull", "gpu-b/Qwen/Qwen3/extra"],
    ] {
        assert_eq!(
            parse_from(arguments.clone(), Path::new(CWD))
                .unwrap_err()
                .code,
            ErrorCode::InvalidModelRef,
            "arguments: {arguments:?}"
        );
    }
    for arguments in [
        vec!["modelship", "pull", "gpu-b/Qwen/Qwen3", "--remote", "gpu-c"],
        vec!["modelship", "pull", "GPU/Qwen/Qwen3"],
    ] {
        assert_eq!(
            parse_from(arguments.clone(), Path::new(CWD))
                .unwrap_err()
                .code,
            ErrorCode::InvalidModelRef,
            "arguments: {arguments:?}"
        );
    }
}

#[test]
fn p27_push_parser_matches_the_frozen_target_grammar() {
    let positional = request(&["modelship", "push", "local-model", "gpu-b"]);
    let CommandRequest::Push(positional) = positional.command else {
        panic!("push parsed as another command");
    };
    assert_eq!(positional.query.mode, TargetQueryMode::Universal);
    assert_eq!(positional.query.selector_text(), "local-model");
    assert_eq!(positional.remote, "gpu-b");
    assert!(!positional.background);

    let exact = request(&[
        "modelship",
        "push",
        "--model-id",
        "mdl_01ARZ3NDEKTSV4RRFFQ69G5FAV",
        "node_aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
        "--background",
    ]);
    let CommandRequest::Push(exact) = exact.command else {
        panic!("exact push parsed as another command");
    };
    assert_eq!(exact.query.mode, TargetQueryMode::ModelIdFilter);
    assert_eq!(
        exact.query.selector_text(),
        "mdl_01ARZ3NDEKTSV4RRFFQ69G5FAV"
    );
    assert_eq!(
        exact.remote,
        "node_aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
    );
    assert!(exact.background);

    for arguments in [
        vec!["modelship", "push", "gpu-b"],
        vec!["modelship", "push", "local-model", "gpu-b", "extra"],
        vec![
            "modelship",
            "push",
            "local-model",
            "gpu-b",
            "--model-id",
            "mdl_01ARZ3NDEKTSV4RRFFQ69G5FAV",
        ],
    ] {
        assert_eq!(
            parse_from(arguments, Path::new(CWD)).unwrap_err().code,
            ErrorCode::InvalidArgument
        );
    }

    let ParseOutcome::Meta(help) = parse_from(["modelship", "--help"], Path::new(CWD)).unwrap()
    else {
        panic!("help parsed as a request");
    };
    assert!(help.text.contains("  push"));
}

#[test]
fn p30_push_remote_option_preserves_requests_and_option_ordering() {
    for remote in [
        "gpu-b",
        "node_aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
        "https://models.example.com:42137",
    ] {
        for target in ["local-model", "Qwen/Qwen3-0.6B", "mdl_01arz3ndekts"] {
            let positional = request(&["modelship", "push", target, remote]);
            assert_eq!(
                request(&["modelship", "push", target, "--remote", remote]),
                positional
            );
            assert_eq!(
                request(&["modelship", "push", "--remote", remote, target]),
                positional
            );
            assert_eq!(
                request(&[
                    "modelship",
                    "--json",
                    "push",
                    "--remote",
                    remote,
                    target,
                    "-b"
                ]),
                request(&[
                    "modelship",
                    "push",
                    target,
                    remote,
                    "--background",
                    "--json"
                ])
            );
        }
        for model_id in ["mdl_01ARZ3NDEKTSV4RRFFQ69G5FAV", "mdl_01arz3ndekts"] {
            let positional = request(&["modelship", "push", "--model-id", model_id, remote]);
            assert_eq!(
                request(&[
                    "modelship",
                    "push",
                    "--model-id",
                    model_id,
                    "--remote",
                    remote
                ]),
                positional
            );
            assert_eq!(
                request(&[
                    "modelship",
                    "push",
                    "--remote",
                    remote,
                    "--model-id",
                    model_id
                ]),
                positional
            );
            assert_eq!(
                request(&[
                    "modelship",
                    "--json",
                    "push",
                    "--remote",
                    remote,
                    "-b",
                    "--model-id",
                    model_id,
                ]),
                request(&[
                    "modelship",
                    "push",
                    "--model-id",
                    model_id,
                    remote,
                    "--background",
                    "--json",
                ])
            );
        }
    }
}

#[test]
fn p30_push_rejects_missing_duplicate_and_conflicting_selectors() {
    let model_id = "mdl_01ARZ3NDEKTSV4RRFFQ69G5FAV";
    let oversized_remote = "a".repeat(4097);
    let cases: &[&[&str]] = &[
        &[],
        &["--remote", "gpu-b"],
        &["--model-id", model_id],
        &["--model-id", model_id, "--remote"],
        &["local-model", "--remote"],
        &["local-model", "gpu-b", "--remote", "gpu-b"],
        &["local-model", "gpu-b", "--remote", "gpu-c"],
        &["--model-id", model_id, "gpu-b", "--remote", "gpu-b"],
        &["--model-id", model_id, "local-model", "--remote", "gpu-b"],
        &["local-model", "--remote", "gpu-b", "extra", "another"],
        &["local-model", "--remote", "gpu-b", "--remote", "gpu-b"],
        &[
            "--model-id",
            model_id,
            "--model-id",
            model_id,
            "--remote",
            "gpu-b",
        ],
        &["local-model", "--remote", ""],
        &["local-model", "--remote", "gpu b"],
        &["local-model", "--remote", &oversized_remote],
        &["--model-id", "invalid-id", "--remote", "gpu-b"],
    ];
    for arguments in cases {
        let arguments = ["modelship", "push"]
            .into_iter()
            .chain(arguments.iter().copied());
        assert_eq!(
            parse_from(arguments, Path::new(CWD)).unwrap_err().code,
            ErrorCode::InvalidArgument
        );
    }
}

#[test]
fn p30_push_help_documents_both_remote_forms_without_a_request() {
    let ParseOutcome::Meta(help) =
        parse_from(["modelship", "push", "--help"], Path::new(CWD)).unwrap()
    else {
        panic!("push help parsed as a request");
    };
    assert_eq!(help.kind, MetaKind::Help);
    for example in [
        "modelship push MODEL_TARGET --remote REMOTE",
        "modelship push --model-id MODEL_ID --remote REMOTE",
        "modelship push MODEL_TARGET REMOTE",
        "modelship push --model-id MODEL_ID REMOTE",
    ] {
        assert!(
            help.text.contains(example),
            "missing push example: {example}"
        );
    }
}

#[test]
fn p31_builtin_remotes_normalize_to_existing_explicit_hub_requests() {
    for source in ["modelscope", "huggingface"] {
        for model in [
            "Qwen/Qwen3-0.6B",
            "Qwen/Qwen3-0.6B@main",
            "Qwen/Qwen3@a17c9d1e",
            "Qwen/Qwen3@refs/main",
        ] {
            let prefixed = format!("{source}:{model}");
            assert_eq!(
                request(&["modelship", "pull", model, "--remote", source]),
                request(&["modelship", "pull", &prefixed])
            );
            assert_eq!(
                request(&[
                    "modelship",
                    "--json",
                    "pull",
                    "--remote",
                    source,
                    model,
                    "--to",
                    "../models",
                    "--replace",
                    "-b",
                ]),
                request(&[
                    "modelship",
                    "pull",
                    &prefixed,
                    "--to",
                    "../models",
                    "--replace",
                    "--background",
                    "--json",
                ])
            );
        }
        for revision in ["refs/main", "refs/pr/12"] {
            let model = format!("Qwen/Qwen3-0.6B@{revision}");
            let parsed = request_json(&["modelship", "pull", &model, "--remote", source]);
            assert_eq!(parsed["command"]["command"], "pull");
            assert_eq!(
                parsed["command"]["request"]["model"],
                json!({
                    "source":source,"namespace":"Qwen","repository":"Qwen3-0.6B",
                    "revision":revision
                })
            );
        }
    }
}

#[test]
fn p31_explicit_peers_keep_literal_names_ids_and_content_digests() {
    for remote in [
        "gpu-19",
        "node_aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
        "https://models.example.com:42137",
        "https://modelscope",
        "huggingface.example.com",
        "Modelscope",
    ] {
        for model in [
            "modelscope:Qwen/Qwen3-0.6B",
            "huggingface:Qwen/Qwen3-0.6B",
            "mdl_01ARZ3NDEKTSV4RRFFQ69G5FAV",
            "mdl_01arz3ndekts",
            "Qwen/Qwen3@aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
        ] {
            let parsed = request_json(&["modelship", "pull", model, "--remote", remote]);
            assert_eq!(parsed["command"]["command"], "remote_pull");
            assert_eq!(parsed["command"]["request"]["remote"], remote);
            assert_eq!(parsed["command"]["request"]["model"], model);
            assert_eq!(parsed["command"]["request"]["alias_shorthand"], false);
        }
    }
}

#[test]
fn p31_builtin_pull_rejects_duplicate_sources_and_invalid_models() {
    for remote in ["modelscope", "huggingface"] {
        for model in [
            "modelscope:Qwen/Qwen3",
            "huggingface:Qwen/Qwen3",
            "modelscope:Qwen/Qwen3@refs/main",
            "https://models.example.com/Qwen/Qwen3",
        ] {
            assert_eq!(
                parse_from(
                    ["modelship", "pull", model, "--remote", remote],
                    Path::new(CWD)
                )
                .unwrap_err()
                .code,
                ErrorCode::InvalidArgument,
                "{model} --remote {remote}"
            );
        }
        for model in [
            "",
            "Qwen",
            "Qwen/",
            "/Qwen3",
            "Qwen/Qwen 3",
            "Qwen/Qwen3@",
            "Qwen/Qwen3@main@other",
            "Qwen/Qwen3@refs//main",
            "gpu-19@Qwen/Qwen3",
        ] {
            assert_eq!(
                parse_from(
                    ["modelship", "pull", model, "--remote", remote],
                    Path::new(CWD)
                )
                .unwrap_err()
                .code,
                ErrorCode::InvalidModelRef,
                "{model} --remote {remote}"
            );
        }
    }
    for arguments in [
        vec!["modelship", "pull", "Qwen/Qwen3", "--from", "modelscope"],
        vec![
            "modelship",
            "pull",
            "Qwen/Qwen3",
            "--remote",
            "modelscope",
            "--remote",
            "modelscope",
        ],
        vec!["modelship", "pull", "Qwen/Qwen3", "--remote", ""],
        vec!["modelship", "pull", "Qwen/Qwen3", "--remote", "gpu 19"],
        vec![
            "modelship",
            "pull",
            "other:Qwen/Qwen3",
            "--remote",
            "modelscope",
        ],
    ] {
        assert_eq!(
            parse_from(arguments, Path::new(CWD)).unwrap_err().code,
            ErrorCode::InvalidArgument
        );
    }
}

#[test]
fn p34_peer_shorthand_preserves_the_same_targets_as_explicit_remote() {
    for remote in [
        "gpu-19",
        "node_aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
    ] {
        for target in [
            "Fun-ASR-Nano-2512",
            "语音模型-v1",
            "模型(实验)+v1",
            "Qwen/Qwen3-0.6B",
            "mdl_01ARZ3NDEKTSV4RRFFQ69G5FAV",
            "Fun-ASR-Nano-2512@aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
            "Qwen/Qwen3-0.6B@aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
        ] {
            let shorthand = format!("{remote}:{target}");
            let parsed = request_json(&[
                "modelship",
                "--json",
                "pull",
                "--to",
                "../models",
                "--replace",
                "-b",
                &shorthand,
            ]);
            let mut explicit = request_json(&[
                "modelship",
                "pull",
                target,
                "--remote",
                remote,
                "--to",
                "../models",
                "--replace",
                "--background",
                "--json",
            ]);
            explicit["command"]["request"]["alias_shorthand"] = json!(remote == "gpu-19");
            assert_eq!(parsed, explicit, "{shorthand}");
            assert_eq!(parsed["command"]["command"], "remote_pull");
            assert_eq!(parsed["command"]["request"]["model"], target);
        }
    }
}

#[test]
fn p34_peer_shorthand_keeps_revisions_with_slashes() {
    for target in ["Qwen/Qwen3-0.6B@refs/main", "123/Qwen3-0.6B@refs/main"] {
        let shorthand = format!("gpu-19:{target}");
        let parsed = request_json(&["modelship", "pull", &shorthand]);
        assert_eq!(parsed["command"]["command"], "remote_pull");
        assert_eq!(parsed["command"]["request"]["model"], target);
    }
}

#[test]
fn p34_peer_targets_preserve_source_and_endpoint_boundaries() {
    for target in [
        "gpu-19:",
        ":Fun-ASR-Nano-2512",
        "gpu-19:bad name",
        "gpu-19:bad\nname",
        "gpu-19:bad\u{200d}name",
        "gpu-19:modelscope:Qwen/Qwen3",
        "host.example:Fun-ASR-Nano-2512",
        "localhost:42137/Qwen/Qwen3",
        "https://models.example.com/Fun-ASR-Nano-2512",
        "gpu-19/Qwen/Qwen3",
        "gpu-19:team/models/voice-v1",
        "Fun-ASR-Nano-2512",
        "modelscope:Fun-ASR-Nano-2512",
        "huggingface:Fun-ASR-Nano-2512",
    ] {
        assert_eq!(
            parse_from(["modelship", "pull", target], Path::new(CWD))
                .unwrap_err()
                .code,
            ErrorCode::InvalidModelRef,
            "{target:?}"
        );
    }
    for remote in ["gpu-19", "modelscope", "huggingface"] {
        assert_eq!(
            parse_from(
                [
                    "modelship",
                    "pull",
                    "gpu-19:Fun-ASR-Nano-2512",
                    "--remote",
                    remote
                ],
                Path::new(CWD)
            )
            .unwrap_err()
            .code,
            ErrorCode::InvalidArgument,
            "{remote}"
        );
    }
    for remote in ["GPU", "local", "node_invalid"] {
        let target = format!("{remote}:Fun-ASR-Nano-2512");
        assert_eq!(
            parse_from(["modelship", "pull", &target], Path::new(CWD))
                .unwrap_err()
                .code,
            ErrorCode::InvalidArgument
        );
    }
}

#[test]
fn p33_peer_slash_shorthand_is_rejected_without_compatibility_fallback() {
    for arguments in [
        vec!["modelship", "pull", "gpu-19/Qwen/Qwen3"],
        vec![
            "modelship",
            "pull",
            "gpu-19/Qwen/Qwen3",
            "--remote",
            "gpu-19",
        ],
        vec!["modelship", "pull", "models.example.com:42137/Qwen/Qwen3"],
    ] {
        assert_eq!(
            parse_from(arguments, Path::new(CWD)).unwrap_err().code,
            ErrorCode::InvalidModelRef
        );
    }
}

#[test]
fn p31_all_push_forms_reject_builtin_hubs_before_submission() {
    for remote in ["modelscope", "huggingface"] {
        for arguments in [
            vec!["modelship", "push", "Qwen/Qwen3", remote],
            vec!["modelship", "push", "Qwen/Qwen3", "--remote", remote],
            vec![
                "modelship",
                "push",
                "--model-id",
                "mdl_01ARZ3NDEKTSV4RRFFQ69G5FAV",
                remote,
            ],
            vec![
                "modelship",
                "push",
                "--model-id",
                "mdl_01arz3ndekts",
                "--remote",
                remote,
            ],
        ] {
            let error = parse_from(arguments, Path::new(CWD)).unwrap_err();
            assert_eq!(error.code, ErrorCode::InvalidArgument);
            assert!(error.to_string().contains("ModelShip peer"));
        }
    }
}

#[test]
fn p33_pull_help_documents_remote_services_without_a_request() {
    let ParseOutcome::Meta(help) =
        parse_from(["modelship", "pull", "--help"], Path::new(CWD)).unwrap()
    else {
        panic!("pull help parsed as a request");
    };
    assert_eq!(help.kind, MetaKind::Help);
    for example in [
        "modelship pull Qwen/Qwen3-0.6B --remote modelscope",
        "modelship pull Qwen/Qwen3-0.6B --remote huggingface",
        "modelship pull Qwen/Qwen3-0.6B --remote gpu-19",
        "modelship pull gpu-19:Qwen/Qwen3-0.6B",
        "modelship pull gpu-19:Fun-ASR-Nano-2512",
    ] {
        assert!(
            help.text.contains(example),
            "missing pull example: {example}"
        );
    }
}

#[test]
fn task_delete_parser_accepts_short_ids_in_every_output_mode() {
    let full = request(&[
        "modelship",
        "task",
        "--task-id",
        "tsk_01ARZ3NDEKTSV4RRFFQ69G5FAV",
        "--delete",
        "--yes",
    ]);
    let CommandRequest::TaskDelete(full) = full.command else {
        panic!("full task deletion parsed as another command");
    };
    assert_eq!(full.query.mode, TargetQueryMode::TaskIdFilter);
    assert!(full.yes);
    assert!(!full.dry_run);

    let short = request(&[
        "modelship",
        "task",
        "--task-id",
        "tsk_01ARZ3NDEKTS",
        "--delete",
    ]);
    let CommandRequest::TaskDelete(short) = short.command else {
        panic!("short task deletion parsed as another command");
    };
    assert_eq!(short.query.mode, TargetQueryMode::TaskIdFilter);
    assert_eq!(
        short.query.task_id.as_ref().unwrap().as_str(),
        "tsk_01ARZ3NDEKTS"
    );

    for arguments in [
        vec![
            "modelship",
            "task",
            "--task-id",
            "tsk_01arz3ndekts",
            "--delete",
            "--yes",
            "--json",
        ],
        vec![
            "modelship",
            "task",
            "tsk_01ARZ3NDEKTS",
            "--delete",
            "--yes",
            "--json",
        ],
    ] {
        let parsed = request(&arguments);
        let CommandRequest::TaskDelete(delete) = parsed.command else {
            panic!("short task deletion parsed as another command");
        };
        assert!(delete.yes);
    }

    let invalid: &[&[&str]] = &[
        &[
            "modelship",
            "task",
            "tsk_01ARZ3NDEKTSV4RRFFQ69G5FAV",
            "--delete",
            "--retry",
        ],
        &["modelship", "task", "Qwen", "--yes"],
        &["modelship", "task", "Qwen", "--dry-run"],
        &["modelship", "task", "Qwen", "--delete", "--state", "failed"],
        &[
            "modelship",
            "task",
            "--task-id",
            "tsk_01ARZ3NDEKTS",
            "--source",
            "modelscope",
            "--delete",
        ],
    ];
    for arguments in invalid {
        assert_eq!(
            parse_from(*arguments, Path::new(CWD)).unwrap_err().code,
            ErrorCode::InvalidArgument,
            "{arguments:?}"
        );
    }
}

#[test]
fn duplicate_globals_unknowns_missing_values_and_duplicate_single_options_are_invalid() {
    let invalid: &[&[&str]] = &[
        &["modelship", "--json", "list", "--json"],
        &["modelship", "--help", "-h"],
        &["modelship", "-VV"],
        &["modelship", "unknown"],
        &["modelship", "pull"],
        &["modelship", "show", "a", "b"],
        &["modelship", "list", "--wat"],
        &["modelship", "list", "--limit", "1", "--limit", "2"],
        &[
            "modelship",
            "pull",
            "Qwen/Qwen3",
            "--background",
            "--background",
        ],
    ];
    for arguments in invalid {
        let error = parse_from(*arguments, Path::new(CWD)).unwrap_err();
        assert_eq!(error.code, ErrorCode::InvalidArgument, "{arguments:?}");
        assert_eq!(error.exit_code(), 2);
    }
}

#[test]
fn import_conflicts_and_to_copy_rules_are_frozen() {
    for arguments in [
        vec![
            "modelship",
            "import",
            "models",
            "--recursive",
            "--name",
            "x",
        ],
        vec![
            "modelship",
            "import",
            "models",
            "--recursive",
            "--label",
            "x",
        ],
    ] {
        assert_eq!(
            parse_from(arguments, Path::new(CWD)).unwrap_err().code,
            ErrorCode::InvalidArgument
        );
    }

    let implicit_copy = request(&["modelship", "import", "models", "--to", "copies"]);
    let CommandRequest::Import(import) = implicit_copy.command else {
        panic!("not import");
    };
    assert!(import.copy);
    assert_eq!(
        import.storage_root.unwrap().as_str(),
        "/work/project/copies"
    );

    let request = request(&["modelship", "import", "models", "--copy", "--to", "copies"]);
    let CommandRequest::Import(import) = request.command else {
        panic!("not import");
    };
    assert!(import.copy);
}

#[test]
fn list_and_task_limits_enforce_boundaries_and_defaults() {
    for command in ["list", "task"] {
        for value in ["0", "257", "nope"] {
            let arguments = ["modelship", command, "--limit", value];
            let error = parse_from(arguments, Path::new(CWD)).unwrap_err();
            assert_eq!(error.code, ErrorCode::InvalidArgument);
        }
        for value in ["1", "256"] {
            let arguments = ["modelship", command, "--limit", value];
            assert!(parse_from(arguments, Path::new(CWD)).is_ok());
        }
    }

    let list_request = request(&["modelship", "list"]);
    let CommandRequest::List(list) = list_request.command else {
        panic!("not list");
    };
    assert_eq!(list.limit, None);

    let request = request(&["modelship", "task", "--state", "completed"]);
    let CommandRequest::TaskList(task) = request.command else {
        panic!("not task list");
    };
    assert_eq!(task.limit, None);
}

#[test]
fn model_list_state_uses_availability_values_only() {
    for (value, expected) in [
        ("ready", ModelListState::Ready),
        ("pending", ModelListState::Pending),
        ("missing", ModelListState::Missing),
        ("all", ModelListState::All),
    ] {
        let parsed = request(&["modelship", "list", "--state", value]);
        let CommandRequest::List(list) = parsed.command else {
            panic!("not list")
        };
        assert_eq!(list.state, expected);
    }

    for legacy in ["unavailable", "active", "failed"] {
        let error =
            parse_from(["modelship", "list", "--state", legacy], Path::new(CWD)).unwrap_err();
        assert_eq!(error.code, ErrorCode::InvalidArgument);
    }
}

#[test]
fn positional_targets_remain_universal_and_explicit_filters_are_closed() {
    let model_id_request = request(&["modelship", "show", "mdl_01ARZ3NDEKTS"]);
    let CommandRequest::Show(show) = model_id_request.command else {
        panic!("not show");
    };
    assert_eq!(show.query.mode, TargetQueryMode::Universal);
    assert_eq!(show.query.raw.as_deref(), Some("mdl_01ARZ3NDEKTS"));

    let remote_request = request(&["modelship", "show", "huggingface:Qwen/Qwen3@main"]);
    let CommandRequest::Show(show) = remote_request.command else {
        panic!("not show");
    };
    assert_eq!(show.query.mode, TargetQueryMode::Universal);
    assert_eq!(
        show.query.raw.as_deref(),
        Some("huggingface:Qwen/Qwen3@main")
    );

    let unicode_request = request(&["modelship", "show", "ＱWEN"]);
    let CommandRequest::Show(show) = unicode_request.command else {
        panic!("not show");
    };
    assert_eq!(show.query.mode, TargetQueryMode::Universal);
    assert_eq!(show.query.raw.as_deref(), Some("ＱWEN"));

    for target in ["mdl_short", "tsk_short"] {
        assert!(parse_from(["modelship", "show", target], Path::new(CWD)).is_ok());
    }

    let model_id = request(&[
        "modelship",
        "show",
        "--model-id",
        "mdl_01ARZ3NDEKTSV4RRFFQ69G5FAV",
    ]);
    let CommandRequest::Show(show) = model_id.command else {
        panic!("not show");
    };
    assert_eq!(show.query.mode, TargetQueryMode::ModelIdFilter);

    let short = request(&["modelship", "show", "--model-id", "mdl_01arz3ndekts"]);
    let CommandRequest::Show(show) = short.command else {
        panic!("not show");
    };
    assert_eq!(show.query.mode, TargetQueryMode::ModelIdFilter);
    assert_eq!(
        show.query.model_id.as_ref().unwrap().as_str(),
        "mdl_01ARZ3NDEKTS"
    );

    let name = request(&[
        "modelship",
        "show",
        "--name",
        "Qwen/Qwen3",
        "--source",
        "local",
    ]);
    let CommandRequest::Show(show) = name.command else {
        panic!("not show");
    };
    assert_eq!(show.query.mode, TargetQueryMode::NameFilter);
    assert_eq!(show.query.normalized_name.as_deref(), Some("qwen/qwen3"));

    let sourced = request(&["modelship", "show", "mdl_01ARZ3NDEKTS", "--source", "local"]);
    let CommandRequest::Show(show) = sourced.command else {
        panic!("not show");
    };
    assert_eq!(show.query.mode, TargetQueryMode::Universal);
    assert_eq!(
        show.query.source_filter,
        Some(modelship_core::v1::domain::ModelSource::Local)
    );
}

#[test]
fn remove_all_revisions_accepts_revision_queries_but_rejects_exact_model_ids() {
    for target in ["Qwen/Qwen3@main", "modelscope:Qwen/Qwen3@main"] {
        let parsed = request(&["modelship", "remove", target, "--all-revisions", "--yes"]);
        let CommandRequest::Remove(remove) = parsed.command else {
            panic!("not remove");
        };
        assert!(remove.all_revisions);
    }

    let exact = parse_from(
        [
            "modelship",
            "remove",
            "--model-id",
            "mdl_01ARZ3NDEKTSV4RRFFQ69G5FAV",
            "--all-revisions",
        ],
        Path::new(CWD),
    )
    .unwrap_err();
    assert_eq!(exact.code, ErrorCode::InvalidArgument);

    let parsed = request(&["modelship", "remove", "Qwen/Qwen3", "--json"]);
    let CommandRequest::Remove(remove) = parsed.command else {
        panic!("not remove");
    };
    assert!(!remove.yes);

    let parsed = request(&["modelship", "remove", "Qwen/Qwen3", "--json", "--yes"]);
    let CommandRequest::Remove(remove) = parsed.command else {
        panic!("not remove");
    };
    assert_eq!(remove.query.mode, TargetQueryMode::Universal);
    assert!(remove.yes);

    let parsed = request(&[
        "modelship",
        "remove",
        "--name",
        "Qwen/Qwen3@main",
        "--source",
        "local",
        "--all-revisions",
        "--yes",
    ]);
    let CommandRequest::Remove(remove) = parsed.command else {
        panic!("not remove");
    };
    assert_eq!(remove.query.mode, TargetQueryMode::NameFilter);
    assert_eq!(remove.query.raw.as_deref(), Some("Qwen/Qwen3@main"));
    assert_eq!(
        remove.query.source_filter,
        Some(modelship_core::v1::domain::ModelSource::Local)
    );
    assert!(remove.all_revisions);
}

#[test]
#[allow(clippy::too_many_lines)]
fn task_uses_one_query_surface_and_mutually_exclusive_action_options() {
    let list = request(&[
        "modelship",
        "task",
        "Qwen3",
        "--source",
        "huggingface",
        "--state",
        "all",
        "--kind",
        "pull",
        "--limit",
        "7",
    ]);
    let CommandRequest::TaskList(list) = list.command else {
        panic!("not task list");
    };
    assert_eq!(
        list.query.as_ref().unwrap().mode,
        TargetQueryMode::Universal
    );
    assert_eq!(list.limit, Some(7));

    for (arguments, mode, command) in [
        (
            vec!["modelship", "task", "--name", "Qwen/Qwen3", "--watch"],
            TargetQueryMode::NameFilter,
            "watch",
        ),
        (
            vec![
                "modelship",
                "task",
                "--model-id",
                "mdl_01ARZ3NDEKTSV4RRFFQ69G5FAV",
                "--cancel",
            ],
            TargetQueryMode::ModelIdFilter,
            "cancel",
        ),
        (
            vec![
                "modelship",
                "task",
                "--task-id",
                "tsk_01ARZ3NDEKTSV4RRFFQ69G5FAV",
                "--retry",
                "--fresh",
                "--background",
            ],
            TargetQueryMode::TaskIdFilter,
            "retry",
        ),
    ] {
        let parsed = request(&arguments);
        let (actual_mode, actual_command) = match parsed.command {
            CommandRequest::TaskWatch(request) => (request.query.mode, "watch"),
            CommandRequest::TaskCancel(request) => (request.query.mode, "cancel"),
            CommandRequest::TaskRetry(request) => (request.query.mode, "retry"),
            other => panic!("unexpected task command: {other:?}"),
        };
        assert_eq!(actual_mode, mode);
        assert_eq!(actual_command, command);
    }

    let watch_word = request(&["modelship", "task", "watch"]);
    let CommandRequest::TaskList(watch_word) = watch_word.command else {
        panic!("watch must remain a query word");
    };
    assert_eq!(watch_word.query.unwrap().raw.as_deref(), Some("watch"));

    let invalid: &[&[&str]] = &[
        &["modelship", "task", "--watch"],
        &["modelship", "task", "Qwen", "--watch", "--cancel"],
        &["modelship", "task", "Qwen", "--watch", "--state", "active"],
        &["modelship", "task", "Qwen", "--cancel", "--kind", "pull"],
        &["modelship", "task", "Qwen", "--retry", "--limit", "1"],
        &["modelship", "task", "Qwen", "--fresh"],
        &["modelship", "task", "Qwen", "--background"],
        &["modelship", "task", "--source", "local"],
        &[
            "modelship",
            "task",
            "--task-id",
            "tsk_01ARZ3NDEKTSV4RRFFQ69G5FAV",
            "--source",
            "local",
        ],
    ];
    for arguments in invalid {
        assert_eq!(
            parse_from(*arguments, Path::new(CWD)).unwrap_err().code,
            ErrorCode::InvalidArgument,
            "{arguments:?}"
        );
    }
}

#[test]
fn explicit_id_options_share_the_frozen_selector_syntax() {
    for arguments in [
        vec!["modelship", "show", "--task-id", "tsk_01ARZ3NDEKTS"],
        vec![
            "modelship",
            "show",
            "--task-id",
            "tsk_01arz3ndektsv4rrffq69g5fav",
        ],
        vec!["modelship", "remove", "--model-id", "mdl_01ARZ3NDEKTS"],
        vec![
            "modelship",
            "remove",
            "--model-id",
            "mdl_01arz3ndektsv4rrffq69g5fav",
        ],
        vec!["modelship", "task", "--model-id", "mdl_01ARZ3NDEKTS"],
        vec![
            "modelship",
            "task",
            "--task-id",
            "tsk_01ARZ3NDEKTS",
            "--watch",
        ],
    ] {
        assert!(
            parse_from(arguments.clone(), Path::new(CWD)).is_ok(),
            "rejected {arguments:?}"
        );
    }

    for (option, value) in [
        ("--model-id", "mdl_01ARZ3NDEKT"),
        ("--model-id", "tsk_01ARZ3NDEKTS"),
        ("--model-id", "mdl_81ARZ3NDEKTS"),
        ("--model-id", "mdl_01ARZ3NDEKTI"),
        ("--task-id", "tsk_01ARZ3NDEKT"),
        ("--task-id", "mdl_01ARZ3NDEKTS"),
        ("--task-id", "tsk_81ARZ3NDEKTS"),
        ("--task-id", "tsk_01ARZ3NDEKTI"),
        ("--task-id", "tsk_01ARZ3NDEKTSV4RRFFQ69G5FAV0"),
    ] {
        let error = parse_from(["modelship", "show", option, value], Path::new(CWD)).unwrap_err();
        assert_eq!(error.code, ErrorCode::InvalidArgument, "accepted {value}");
    }
}

#[test]
fn old_task_shapes_are_rejected_with_migration_guidance() {
    for arguments in [
        vec!["modelship", "task", "--model", "Qwen"],
        vec!["modelship", "task", "--model-name", "Qwen"],
        vec!["modelship", "task", "watch", "Qwen"],
        vec![
            "modelship",
            "task",
            "cancel",
            "--task-id",
            "tsk_01ARZ3NDEKTSV4RRFFQ69G5FAV",
        ],
        vec!["modelship", "task", "retry", "Qwen", "--fresh"],
    ] {
        let error = parse_from(arguments.clone(), Path::new(CWD)).unwrap_err();
        assert_eq!(error.code, ErrorCode::InvalidArgument);
        assert!(
            error.message.contains("P16 syntax"),
            "{arguments:?}: {error}"
        );
    }
}

#[test]
fn universal_queries_reject_invisible_input_before_daemon_start() {
    for value in ["", "two words", "line\nbreak", "a\u{00ad}b", "\u{3164}"] {
        let error = parse_from(["modelship", "show", value], Path::new(CWD)).unwrap_err();
        assert_eq!(error.code, ErrorCode::InvalidArgument, "{value:?}");
    }
    assert!(parse_from(["modelship", "show", "中文😀"], Path::new(CWD)).is_ok());
}

#[test]
fn config_reset_matrix_and_sources_are_validated_atomically() {
    let invalid: &[&[&str]] = &[
        &[
            "modelship",
            "config",
            "--reset",
            "storage",
            "--storage",
            "/models",
        ],
        &[
            "modelship",
            "config",
            "--reset",
            "sources",
            "--sources",
            "huggingface",
        ],
        &[
            "modelship",
            "config",
            "--reset",
            "all",
            "--storage",
            "/models",
        ],
        &[
            "modelship",
            "config",
            "--reset",
            "all",
            "--sources",
            "huggingface",
        ],
    ];
    for arguments in invalid {
        assert_eq!(
            parse_from(*arguments, Path::new(CWD)).unwrap_err().code,
            ErrorCode::InvalidArgument
        );
    }

    for sources in [
        "",
        "local",
        "modelship",
        "modelscope,modelscope",
        "bad peer",
    ] {
        let error = parse_from(
            ["modelship", "config", "--sources", sources],
            Path::new(CWD),
        )
        .unwrap_err();
        assert_eq!(error.code, ErrorCode::InvalidSource);
    }

    assert!(
        parse_from(
            [
                "modelship",
                "config",
                "--reset",
                "storage",
                "--sources",
                "huggingface",
            ],
            Path::new(CWD),
        )
        .is_ok()
    );
    assert!(
        parse_from(
            [
                "modelship",
                "config",
                "--reset",
                "sources",
                "--storage",
                "/models",
            ],
            Path::new(CWD),
        )
        .is_ok()
    );
}

#[test]
fn config_accepts_ordered_peer_source_selectors_for_daemon_resolution() {
    let parsed = request(&[
        "modelship",
        "config",
        "--sources",
        "gpu-19,modelscope,huggingface",
    ]);
    assert_eq!(
        serde_json::to_value(parsed).unwrap()["command"]["request"]["update"]["sources"],
        json!(["gpu-19", "modelscope", "huggingface"])
    );
}

#[test]
fn pull_concurrency_reset_and_range_are_validated() {
    for arguments in [
        [
            "modelship",
            "config",
            "--reset",
            "pull-concurrency",
            "--pull-concurrency",
            "7",
        ],
        [
            "modelship",
            "config",
            "--reset",
            "all",
            "--pull-concurrency",
            "7",
        ],
    ] {
        assert_eq!(
            parse_from(arguments, Path::new(CWD)).unwrap_err().code,
            ErrorCode::InvalidArgument
        );
    }

    for value in ["0", "65536", "invalid"] {
        let error = parse_from(
            ["modelship", "config", "--pull-concurrency", value],
            Path::new(CWD),
        )
        .unwrap_err();
        assert_eq!(error.code, ErrorCode::InvalidArgument);
    }

    assert!(
        parse_from(
            [
                "modelship",
                "config",
                "--reset",
                "pull-concurrency",
                "--sources",
                "huggingface",
            ],
            Path::new(CWD),
        )
        .is_ok()
    );
}

#[test]
fn relative_paths_are_lexically_absolute_at_submission() {
    let request = request(&[
        "modelship",
        "import",
        "../data/./model",
        "--to",
        "../storage/./models",
    ]);
    let CommandRequest::Import(import) = request.command else {
        panic!("not import");
    };
    assert_eq!(import.source_path.as_str(), "/work/data/model");
    assert_eq!(
        import.storage_root.unwrap().as_str(),
        "/work/storage/models"
    );
}
