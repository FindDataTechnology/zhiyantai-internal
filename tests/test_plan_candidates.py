import json
import subprocess
import sys
from pathlib import Path

from src.bench.model_flywheel.plan_candidates import (
    TASK_PLAN_CANDIDATE_REPORT_SCHEMA,
    evaluate_candidate_generator,
    generate_candidate_report,
    generate_candidates,
    load_abilities,
    plan_hash_for,
    render_candidate_eval_markdown,
)
from src.bench.model_flywheel.task_plan import validate_decision_snapshot

REPO_ROOT = Path(__file__).resolve().parents[1]


def _manifest(ability_id, *, version="1.0.0", domain="law-workbench", name="", description="", **extra):
    data = {
        "schema": "ability/1",
        "id": ability_id,
        "name": name or ability_id,
        "description": description,
        "owner": "test-owner",
        "domain": domain,
        "version": version,
        "contract": {"input": "task text", "output": "review result"},
        "permissions": ["read:documents"],
        "verification_policy": {"tier": "manual"},
    }
    data.update(extra)
    return data


def _write_manifest(root, folder, manifest):
    directory = root / folder
    directory.mkdir(parents=True, exist_ok=True)
    path = directory / "ability.json"
    path.write_text(json.dumps(manifest, ensure_ascii=False), encoding="utf-8")
    return path


def _catalog(tmp_path):
    _write_manifest(
        tmp_path,
        "contract-review",
        _manifest(
            "contract-review",
            name="合同审查",
            description="审查采购合同中的付款、违约与交付条款，给出风险清单。",
        ),
    )
    _write_manifest(
        tmp_path,
        "lesson-plan",
        _manifest(
            "lesson-plan",
            domain="education",
            name="备课助手",
            description="生成课堂教学大纲、练习与作业反馈。",
        ),
    )
    _write_manifest(
        tmp_path,
        "case-lookup",
        _manifest(
            "case-lookup",
            name="类案检索",
            description="检索相似裁判文书与法律依据。",
        ),
    )


def test_lexical_candidates_pick_relevant_ability_and_validate(tmp_path):
    _catalog(tmp_path)
    report = generate_candidate_report(
        {"goal": "帮我审查采购合同的付款与违约条款"},
        [tmp_path],
        domain="law-workbench",
        top_k=3,
    )
    assert report["schema"] == TASK_PLAN_CANDIDATE_REPORT_SCHEMA
    assert report["catalog"]["eligible_count"] == 2
    assert report["catalog"]["embedding_used"] is False
    assert report["empty_reason"] is None
    assert report["candidates"]
    assert report["ranked"][0]["ability_id"] == "contract-review"
    assert report["candidates"][0]["abilities"] == ["contract-review@1.0.0"]
    assert report["candidates"][0]["generation_source"] == "rule"
    assert report["candidates"][0]["eligible"] is True
    assert report["candidates"][0]["plan_hash"].startswith("sha256:")
    assert all(c["abilities"][0].split("@")[0] != "lesson-plan" for c in report["candidates"])


def test_generated_candidates_can_be_used_in_decision_snapshot(tmp_path):
    _catalog(tmp_path)
    report = generate_candidate_report({"goal": "审查采购合同付款条款"}, [tmp_path], domain="law-workbench")
    top = report["candidates"][0]
    event = {
        "schema": "task_plan_event/1",
        "event_id": "tpe_candidates_001",
        "task_id": "task_001",
        "tenant_id": "default",
        "domain": "law-workbench",
        "occurred_at": "2027-01-02T00:00:00Z",
        "source": "facet.work",
        "catalog_snapshot": {"digest": "sha256:" + "1" * 64, "ability_count": 3},
        "task": {
            "goal": "审查采购合同付款条款",
            "acceptance_ids": ["acc_1"],
            "constraints": {"risk": "low"},
            "split_group": "task:task_001",
        },
        "candidates": report["candidates"],
        "decision": {
            "plan_id": top["plan_id"],
            "selector_source": "rule",
            "model_id": "plan-candidates:rule-v0",
            "confidence": 0.5,
            "fallback_required": False,
        },
    }
    assert validate_decision_snapshot(event) == []


def test_empty_when_domain_has_no_abilities(tmp_path):
    _catalog(tmp_path)
    report = generate_candidate_report({"goal": "审查合同"}, [tmp_path], domain="unknown-domain")
    assert report["candidates"] == []
    assert report["ranked"] == []
    assert report["empty_reason"] == "no_abilities_in_domain"


def test_empty_when_no_lexical_match(tmp_path):
    _catalog(tmp_path)
    report = generate_candidate_report({"goal": "zzzz_unrelated_token_xyz"}, [tmp_path], domain="law-workbench")
    assert report["candidates"] == []
    assert report["empty_reason"] == "no_lexical_match"


def test_top_k_and_stable_plan_hash(tmp_path):
    _catalog(tmp_path)
    first = generate_candidate_report({"goal": "合同 付款 违约 条款 裁判 检索"}, [tmp_path], domain="law-workbench", top_k=2)
    second = generate_candidate_report({"goal": "合同 付款 违约 条款 裁判 检索"}, [tmp_path], domain="law-workbench", top_k=2)
    assert len(first["candidates"]) == 2
    assert [c["plan_id"] for c in first["candidates"]] == [c["plan_id"] for c in second["candidates"]]
    assert [c["plan_hash"] for c in first["candidates"]] == [c["plan_hash"] for c in second["candidates"]]
    assert first["candidates"][0]["plan_hash"] == plan_hash_for(first["candidates"][0]["abilities"], [])


def test_duplicate_ids_pick_highest_version_and_skip_deprecated(tmp_path):
    _write_manifest(tmp_path / "a", "review", _manifest("contract-review", version="1.2.0", description="合同审查 付款 违约"))
    _write_manifest(tmp_path / "b", "review", _manifest("contract-review", version="1.10.0", description="合同审查 付款 违约"))
    _write_manifest(tmp_path / "c", "old", _manifest("old-ability", version="9.0.0", deprecated=True, description="合同审查"))
    abilities = load_abilities([tmp_path])
    assert [a["id"] for a in abilities] == ["contract-review"]
    assert abilities[0]["version"] == "1.10.0"


def test_model_pack_scope_overrides_manifest_domain(tmp_path):
    _catalog(tmp_path / "catalog")
    # Manifest domain differs from model-pack domain; pack membership must win.
    pack = tmp_path / "pack.yaml"
    pack.write_text(
        "schema: domain_pack.v1\n"
        "domain_id: law-workbench\n"
        "abilities:\n"
        "- ability_id: contract-review\n"
        "  version: 1.0.0\n"
        "- ability_id: case-lookup\n"
        "  version: 1.0.0\n",
        encoding="utf-8",
    )
    report = generate_candidate_report(
        {"goal": "审查采购合同付款与违约条款"},
        [tmp_path / "catalog"],
        domain="law-workbench",
        model_pack=pack,
        top_k=5,
    )
    assert report["catalog"]["scope"] == "model_pack"
    assert report["catalog"]["eligible_count"] == 2
    assert report["ranked"][0]["ability_id"] == "contract-review"
    assert all(c["abilities"][0].split("@")[0] != "lesson-plan" for c in report["candidates"])


def test_cli_writes_report(tmp_path):
    _catalog(tmp_path / "catalog")
    out = tmp_path / "report.json"
    proc = subprocess.run(
        [
            sys.executable,
            str(REPO_ROOT / "scripts" / "plan_candidates.py"),
            "--abilities-dir", str(tmp_path / "catalog"),
            "--goal", "审查采购合同违约条款",
            "--domain", "law-workbench",
            "--top-k", "2",
            "--out", str(out),
        ],
        capture_output=True,
        text=True,
        check=True,
    )
    summary = json.loads(proc.stdout)
    assert summary["ok"] is True
    assert summary["candidate_count"] >= 1
    assert summary["top_ability"] == "contract-review"
    report = json.loads(out.read_text(encoding="utf-8"))
    assert report["ok"] is True
    assert len(report["candidates"]) <= 2


def test_evaluate_candidate_generator_on_plan_examples(tmp_path):
    _catalog(tmp_path / "catalog")
    pack = tmp_path / "pack.yaml"
    pack.write_text(
        "schema: domain_pack.v1\n"
        "domain_id: law-workbench\n"
        "abilities:\n"
        "  - ability_id: contract-review\n"
        "  - ability_id: case-lookup\n",
        encoding="utf-8",
    )
    dataset = tmp_path / "dataset"
    dataset.mkdir()
    examples = [
        {
            "event_id": "e1",
            "domain": "law-workbench",
            "goal": "审查采购合同付款与违约条款",
            "label": "pass",
            "plan": {"plan_id": "p1", "abilities": ["contract-review@1.0.0"]},
        },
        {
            "event_id": "e2",
            "domain": "law-workbench",
            "goal": "检索相似裁判文书",
            "label": "pass",
            "plan": {"plan_id": "p2", "abilities": ["case-lookup@1.0.0", "contract-review@1.0.0"]},
        },
        {
            "event_id": "e3",
            "domain": "education",
            "goal": "备一节数学课",
            "label": "pass",
            "plan": {"plan_id": "p3", "abilities": ["lesson-plan@1.0.0"]},
        },
        {
            "event_id": "e4",
            "domain": "law-workbench",
            "goal": "审查合同",
            "label": "fail",
            "plan": {"plan_id": "p4", "abilities": ["contract-review@1.0.0"]},
        },
    ]
    (dataset / "plan_examples.jsonl").write_text(
        "\n".join(json.dumps(row, ensure_ascii=False) for row in examples) + "\n",
        encoding="utf-8",
    )
    report = evaluate_candidate_generator(
        dataset,
        [tmp_path / "catalog"],
        model_pack=pack,
        top_k=5,
        ks=(1, 3),
    )
    assert report["examples_total"] == 3
    assert report["skipped_other_domain"] == 1
    assert report["labels"] == {"pass": 2, "fail": 1}
    assert report["pass_plan_shape"]["single_ability"] == 1
    assert report["pass_plan_shape"]["multi_ability"] == 1
    assert report["selected_plan_recall_at_k"]["1"] == 1.0
    assert report["selected_plan_recall_at_k"]["5"] == 1.0
    assert report["coverage"]["rate"] == 1.0


def test_candidate_eval_cli(tmp_path):
    _catalog(tmp_path / "catalog")
    dataset = tmp_path / "dataset"
    dataset.mkdir()
    (dataset / "plan_examples.jsonl").write_text(
        json.dumps({
            "event_id": "e1",
            "domain": "law-workbench",
            "goal": "审查采购合同付款与违约条款",
            "label": "pass",
            "plan": {"abilities": ["contract-review@1.0.0"]},
        }, ensure_ascii=False) + "\n",
        encoding="utf-8",
    )
    out = tmp_path / "out"
    proc = subprocess.run(
        [
            sys.executable,
            str(REPO_ROOT / "scripts" / "plan_candidate_eval.py"),
            "--dataset-dir", str(dataset),
            "--abilities-dir", str(tmp_path / "catalog"),
            "--out", str(out),
            "--top-k", "5",
        ],
        capture_output=True,
        text=True,
        check=True,
    )
    summary = json.loads(proc.stdout)
    assert summary["ok"] is True
    assert summary["selected_plan_recall_at_k"]["5"] == 1.0
    assert (out / "candidate_eval_report.json").exists()
    assert "候选生成器离线召回报告" in (out / "candidate_eval_report.md").read_text(encoding="utf-8")


def test_catalog_json_source_supports_live_rows(tmp_path):
    catalog = tmp_path / "catalog.json"
    catalog.write_text(json.dumps({
        "schema": "facet.abilities/1",
        "abilities": [
            {
                "id": "contract-review",
                "name": "合同审查",
                "description": "审查采购合同付款与违约条款",
                "domain": "serious-text",
                "stableVersion": "1.2.0",
                "lifecycle": "published",
            },
            {
                "id": "old-ability",
                "name": "旧能力",
                "description": "审查合同",
                "domain": "serious-text",
                "stableVersion": "1.0.0",
                "deprecated": True,
            },
        ],
    }, ensure_ascii=False), encoding="utf-8")
    report = generate_candidate_report(
        {"goal": "审查采购合同的付款和违约条款"},
        catalog_json=catalog,
        domain="serious-text",
    )
    assert report["catalog"]["ability_count"] == 1
    assert report["ranked"][0]["ability_id"] == "contract-review"
    assert report["ranked"][0]["version"] == "1.2.0"


def test_template_and_graph_sources_generate_multi_ability_candidates(tmp_path):
    _catalog(tmp_path)
    history = tmp_path / "history.jsonl"
    history.write_text(
        "\n".join(
            json.dumps(row, ensure_ascii=False)
            for row in [
                {
                    "event_id": "h1",
                    "domain": "law-workbench",
                    "goal": "审查采购合同付款与违约条款",
                    "label": "pass",
                    "plan": {"abilities": ["contract-review@1.0.0"]},
                },
                {
                    "event_id": "h2",
                    "domain": "law-workbench",
                    "goal": "审查采购合同的付款违约并检索相似裁判文书",
                    "label": "pass",
                    "plan": {
                        "abilities": ["contract-review@1.0.0", "case-lookup@1.0.0"],
                    },
                },
                {
                    "event_id": "h3",
                    "domain": "law-workbench",
                    "goal": "采购合同付款违约审查并检索类案",
                    "label": "pass",
                    "plan": {"abilities": ["contract-review@1.0.0", "case-lookup@1.0.0"]},
                },
                {
                    "event_id": "h4",
                    "domain": "law-workbench",
                    "goal": "审查采购合同条款",
                    "label": "fail",
                    "plan": {"abilities": ["contract-review@1.0.0"]},
                },
            ]
        )
        + "\n",
        encoding="utf-8",
    )
    report = generate_candidate_report(
        {"goal": "请审查采购合同的付款与违约条款并检索相似类案"},
        [tmp_path],
        domain="law-workbench",
        top_k=6,
        history_examples=history,
    )
    assert report["catalog"]["sources"] == ["rule", "template", "graph_search"]
    assert report["catalog"]["history"]["pass_templates"] == 3
    assert report["catalog"]["embedding_used"] is False
    sources = {c["generation_source"] for c in report["candidates"]}
    assert "rule" in sources
    assert "template" in sources
    assert "graph_search" in sources
    template_candidates = [c for c in report["candidates"] if c["generation_source"] == "template"]
    assert any(len(c["abilities"]) == 2 for c in template_candidates)
    assert all(c["plan_hash"].startswith("sha256:") for c in report["candidates"])
    graph_candidates = [c for c in report["candidates"] if c["generation_source"] == "graph_search"]
    assert graph_candidates and all(c["edges"] for c in graph_candidates)
    assert set(report["source_counts"]) == {"rule", "template", "graph_search"}


def test_history_sources_without_history_are_empty_not_fabricated(tmp_path):
    _catalog(tmp_path)
    report = generate_candidate_report(
        {"goal": "审查采购合同付款条款"},
        [tmp_path],
        domain="law-workbench",
        sources=("template", "graph_search"),
    )
    assert report["candidates"] == []
    assert report["empty_reason"] == "no_candidates_from_enabled_sources"
    assert report["source_empty_reasons"] == {"template": "no_templates", "graph_search": "no_templates"}
    assert report["source_counts"] == {"template": 0, "graph_search": 0}


def test_evaluation_leave_one_out_does_not_reuse_own_template(tmp_path):
    _catalog(tmp_path)
    dataset = tmp_path / "dataset"
    dataset.mkdir()
    examples_path = dataset / "plan_examples.jsonl"
    single_row = {
        "event_id": "e1",
        "domain": "law-workbench",
        "goal": "审查采购合同并检索相似裁判文书",
        "label": "pass",
        "plan": {"abilities": ["contract-review@1.0.0", "case-lookup@1.0.0"]},
    }
    examples_path.write_text(json.dumps(single_row, ensure_ascii=False) + "\n", encoding="utf-8")
    alone = evaluate_candidate_generator(dataset, [tmp_path], top_k=5, ks=(1, 5))
    assert alone["history_sources"]["pass_templates"] == 1
    assert alone["history_sources"]["leave_one_out"] is True
    # With only one pass row, leave-one-out removes its own template; rule-only
    # cannot represent the two-Ability plan, so multi recall must be zero.
    assert alone["history_sources"]["multi_ability_recall_at_k"]["5"] == 0.0

    second_row = {
        "event_id": "e2",
        "domain": "law-workbench",
        "goal": "请审查采购合同付款条款并检索类似裁判文书",
        "label": "pass",
        "plan": {"abilities": ["contract-review@1.0.0", "case-lookup@1.0.0"]},
    }
    examples_path.write_text(
        "\n".join(json.dumps(row, ensure_ascii=False) for row in [single_row, second_row]) + "\n",
        encoding="utf-8",
    )
    paired = evaluate_candidate_generator(dataset, [tmp_path], top_k=5, ks=(1, 5))
    assert paired["history_sources"]["pass_plans_evaluated"] == 2
    assert paired["history_sources"]["multi_ability_recall_at_k"]["5"] == 1.0
    assert paired["history_sources"]["hit_by_source_at_k"]["template"]["5"] >= 1
    assert "含历史来源" in render_candidate_eval_markdown({"ok": True, **paired})


def test_candidate_cli_with_history_examples(tmp_path):
    _catalog(tmp_path / "catalog")
    history = tmp_path / "history.jsonl"
    history.write_text(json.dumps({
        "event_id": "h1",
        "domain": "law-workbench",
        "goal": "审查采购合同付款违约条款",
        "label": "pass",
        "plan": {"abilities": ["contract-review@1.0.0"]},
    }, ensure_ascii=False) + "\n", encoding="utf-8")
    out = tmp_path / "report.json"
    proc = subprocess.run(
        [
            sys.executable,
            str(REPO_ROOT / "scripts" / "plan_candidates.py"),
            "--abilities-dir", str(tmp_path / "catalog"),
            "--history-examples", str(history),
            "--goal", "审查采购合同违约条款",
            "--domain", "law-workbench",
            "--top-k", "4",
            "--out", str(out),
        ],
        capture_output=True,
        text=True,
        check=True,
    )
    summary = json.loads(proc.stdout)
    assert summary["ok"] is True
    assert summary["sources"] == ["rule", "template", "graph_search"]
    assert set(summary["source_counts"]) == {"rule", "template", "graph_search"}
    report = json.loads(out.read_text(encoding="utf-8"))
    assert report["catalog"]["history"]["pass_templates"] == 1


def _fake_contract_embedder(texts):
    vectors = []
    for text in texts:
        if "审查采购合同" in text or "合同审查" in text:
            vectors.append([1.0, 0.0, 0.0])
        elif "检索" in text or "类案" in text:
            vectors.append([0.0, 1.0, 0.0])
        else:
            vectors.append([0.0, 0.0, 1.0])
    return vectors


def test_embedding_source_ranks_by_cosine_and_marks_used(tmp_path):
    _catalog(tmp_path)
    report = generate_candidate_report(
        {"goal": "帮我审查采购合同的付款与违约条款"},
        [tmp_path],
        domain="law-workbench",
        top_k=5,
        sources=["embedding"],
        embedder=_fake_contract_embedder,
        embedding_model="Qwen/Qwen3-Embedding-8B",
    )
    assert report["catalog"]["embedding_used"] is True
    assert report["catalog"]["embedding_model"] == "Qwen/Qwen3-Embedding-8B"
    assert report["catalog"]["embedding"]["used"] is True
    assert report["catalog"]["embedding"]["dimensions"] == 3
    assert report["ranked"][0]["generation_source"] == "embedding"
    assert report["ranked"][0]["ability_id"] == "contract-review"
    assert report["ranked"][0]["score"] == 1.0
    assert report["source_counts"] == {"embedding": 1}
    assert report["source_empty_reasons"]["embedding"] is None
    assert report["candidates"][0]["generation_source"] == "embedding"
    assert report["candidates"][0]["abilities"] == ["contract-review@1.0.0"]


def test_embedding_source_without_embedder_is_empty_not_fabricated(tmp_path):
    _catalog(tmp_path)
    report = generate_candidate_report(
        {"goal": "帮我审查采购合同的付款与违约条款"},
        [tmp_path],
        domain="law-workbench",
        sources=["embedding"],
    )
    assert report["catalog"]["embedding_used"] is False
    assert report["candidates"] == []
    assert report["empty_reason"] == "no_candidates_from_enabled_sources"
    assert report["source_empty_reasons"]["embedding"] == "embedding_unavailable"
    assert report["catalog"]["embedding"]["reason"] == "embedding_unavailable"


def test_embedding_source_failure_is_reported_not_faked(tmp_path):
    _catalog(tmp_path)

    def broken(_texts):
        raise RuntimeError("gateway key missing")

    report = generate_candidate_report(
        {"goal": "帮我审查采购合同的付款与违约条款"},
        [tmp_path],
        domain="law-workbench",
        sources=["embedding"],
        embedder=broken,
    )
    assert report["catalog"]["embedding_used"] is False
    assert report["candidates"] == []
    assert report["source_empty_reasons"]["embedding"].startswith("embedding_failed:RuntimeError:gateway key missing")


def test_embedding_http_client_and_cli_against_local_endpoint(tmp_path):
    import threading
    from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

    records = []

    class Handler(BaseHTTPRequestHandler):
        def log_message(self, *args):  # noqa: D401 - silence test server
            return

        def do_POST(self):  # noqa: N802 - stdlib handler name
            length = int(self.headers.get("Content-Length") or "0")
            body = json.loads(self.rfile.read(length).decode("utf-8"))
            records.append({"body": body, "auth": self.headers.get("Authorization"), "path": self.path})
            data = []
            for index, text in enumerate(body.get("input") or []):
                if "审查采购合同" in text or "合同审查" in text:
                    vector = [1.0, 0.0, 0.0]
                elif "检索" in text or "类案" in text:
                    vector = [0.0, 1.0, 0.0]
                else:
                    vector = [0.0, 0.0, 1.0]
                data.append({"index": index, "embedding": vector})
            payload = json.dumps({"data": data}).encode("utf-8")
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(payload)))
            self.end_headers()
            self.wfile.write(payload)

    server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    endpoint = f"http://127.0.0.1:{server.server_address[1]}/v1/embeddings"
    try:
        from src.bench.model_flywheel.plan_embedding import make_http_embedder

        embedder = make_http_embedder(endpoint, model="Qwen/Qwen3-Embedding-8B", api_key="test-key", dimensions=3)
        vectors = embedder(["帮我审查采购合同", "合同审查", "类案检索"])
        assert vectors == [[1.0, 0.0, 0.0], [1.0, 0.0, 0.0], [0.0, 1.0, 0.0]]
        assert records[0]["auth"] == "Bearer test-key"
        assert records[0]["body"]["model"] == "Qwen/Qwen3-Embedding-8B"
        assert records[0]["body"]["dimensions"] == 3

        _catalog(tmp_path / "catalog")
        out = tmp_path / "emb-report.json"
        proc = subprocess.run(
            [
                sys.executable,
                str(REPO_ROOT / "scripts" / "plan_candidates.py"),
                "--abilities-dir", str(tmp_path / "catalog"),
                "--goal", "帮我审查采购合同付款条款",
                "--domain", "law-workbench",
                "--sources", "embedding,rule",
                "--embedding-endpoint", endpoint,
                "--embedding-model", "Qwen/Qwen3-Embedding-8B",
                "--embedding-api-key", "test-key",
                "--embedding-dimensions", "3",
                "--out", str(out),
            ],
            capture_output=True,
            text=True,
            check=True,
        )
        summary = json.loads(proc.stdout)
        assert summary["ok"] is True
        assert summary["embedding_used"] is True
        assert summary["top_source"] == "embedding"
        report = json.loads(out.read_text(encoding="utf-8"))
        assert report["catalog"]["embedding_used"] is True
        assert report["ranked"][0]["generation_source"] == "embedding"
        assert report["source_counts"]["embedding"] >= 1
    finally:
        server.shutdown()
        server.server_close()


def test_evaluation_history_sources_can_include_embedding(tmp_path):
    _catalog(tmp_path / "catalog")
    dataset = tmp_path / "dataset"
    dataset.mkdir()
    (dataset / "plan_examples.jsonl").write_text(json.dumps({
        "event_id": "e-emb",
        "domain": "law-workbench",
        "goal": "审查采购合同付款条款",
        "label": "pass",
        "plan": {"abilities": ["contract-review@1.0.0"]},
    }, ensure_ascii=False) + "\n", encoding="utf-8")
    report = evaluate_candidate_generator(
        dataset,
        [tmp_path / "catalog"],
        top_k=5,
        ks=(1,),
        history_sources=["embedding"],
        embedder=_fake_contract_embedder,
        embedding_model="fake-embedding",
    )
    history = report["history_sources"]
    assert history["sources"] == ["embedding"]
    assert history["embedding"]["rows_used"] == 1
    assert history["embedding"]["model"] == "fake-embedding"
    assert history["selected_plan_recall_at_k"]["1"] == 1.0
    assert history["hit_by_source_at_k"]["embedding"]["1"] == 1
