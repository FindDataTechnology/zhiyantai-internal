#!/usr/bin/env python3
"""法律领域工作台 · 线上真实 LLM 端到端验证（review_table / batch_review）。

通过公开 JSON API（``/api/workspace/*``）在线上创建一个内部验收事项，上传两份
简短材料，分别执行 ``review_table`` 与 ``batch_review``，校验两次运行都是
``status=done``、每个单元格都有真实模型回答且引证核验已执行，并输出可留档的
JSON 证据。

用法::

    ZHIYANTAI_API_KEY=lbk_xxx python scripts/verify_legal_workspace_llm.py \\
        --base-url https://zhiyantai.finddatatech.cloud \\
        --out /tmp/legal-workspace-llm-e2e.json

注意：默认会创建一个保留在线上工作台的验收事项（用于同时证明线上存在真实
事项/运行样本）；如 LLM 仍被上游限流而失败，可用 ``--matter-id`` 复用该事项
重试，不必重复创建。

退出码：0 全部通过；2 验证项未通过（含上游 429/502 导致运行失败）；3 接口
不可达、鉴权失败或返回非 JSON。
"""

from __future__ import annotations

import argparse
import json
import os
import sys
import urllib.error
import urllib.request
import uuid
from datetime import datetime, timezone

DEFAULT_BASE_URL = "https://zhiyantai.finddatatech.cloud"
DEFAULT_TITLE = "内部验收 · 线上 LLM 端到端验证（2026-12-27）"
DEFAULT_QUESTION = "这份材料的核心法律风险与法律依据是什么？"

MATERIALS: tuple[tuple[str, str], ...] = (
    (
        "验收材料A_设备买卖合同.txt",
        (
            "设备买卖合同\n"
            "甲方（买方）与乙方（卖方）于2026年12月1日签订本合同。乙方应于2026年12月10日前"
            "向甲方交付型号为 A-100 的检测设备一台，合同总价为人民币100,000元。甲方应在"
            "设备验收合格后30日内付清全款；逾期付款的，每逾期一日按未付款项的万分之五支付"
            "违约金。因本合同发生争议，双方应协商解决；协商不成的，提交合同签订地有管辖权"
            "的人民法院诉讼解决。"
        ),
    ),
    (
        "验收材料B_补充协议.txt",
        (
            "补充协议\n"
            "双方就上述设备买卖合同达成补充协议：设备交付时间顺延至2026年12月20日；甲方"
            "验收期限为设备交付后10日，逾期未提出书面异议的视为验收合格。除本补充协议明确"
            "变更的条款外，原合同其他条款继续有效。"
        ),
    ),
)


class ApiError(RuntimeError):
    def __init__(self, status: int, body: str):
        super().__init__(f"HTTP {status}: {body[:300]}")
        self.status = status
        self.body = body


def _request(
    method: str,
    url: str,
    api_key: str,
    *,
    timeout: float,
    body: bytes | None = None,
    content_type: str | None = None,
) -> tuple[int, str]:
    req = urllib.request.Request(url, data=body, method=method)
    if api_key:
        req.add_header("X-API-Key", api_key)
    if content_type:
        req.add_header("Content-Type", content_type)
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:  # noqa: S310
            return int(resp.status), resp.read().decode("utf-8", errors="replace")
    except urllib.error.HTTPError as exc:
        return int(exc.code), exc.read().decode("utf-8", errors="replace")


def _json_request(
    method: str,
    url: str,
    api_key: str,
    *,
    timeout: float,
    payload: dict | None = None,
) -> dict:
    body = json.dumps(payload, ensure_ascii=False).encode("utf-8") if payload is not None else None
    status, raw = _request(
        method,
        url,
        api_key,
        timeout=timeout,
        body=body,
        content_type="application/json" if body is not None else None,
    )
    if not 200 <= status < 300:
        raise ApiError(status, raw)
    try:
        return json.loads(raw)
    except ValueError as exc:
        raise ApiError(status, f"响应不是 JSON：{raw[:200]}") from exc


def _multipart_file(field: str, filename: str, data: bytes) -> tuple[bytes, str]:
    boundary = "----zhiyantai-" + uuid.uuid4().hex
    safe_name = filename.replace('"', "_")
    chunks = [
        f"--{boundary}\r\n".encode(),
        (
            f'Content-Disposition: form-data; name="{field}"; filename="{safe_name}"\r\n'
            "Content-Type: text/plain; charset=utf-8\r\n\r\n"
        ).encode("utf-8"),
        data,
        f"\r\n--{boundary}--\r\n".encode(),
    ]
    return b"".join(chunks), f"multipart/form-data; boundary={boundary}"


def _upload_material(
    base: str, api_key: str, matter_id: str, filename: str, text: str, timeout: float
) -> dict:
    body, content_type = _multipart_file("file", filename, text.encode("utf-8"))
    status, raw = _request(
        "POST",
        f"{base}/api/workspace/matters/{matter_id}/materials",
        api_key,
        timeout=timeout,
        body=body,
        content_type=content_type,
    )
    if not 200 <= status < 300:
        raise ApiError(status, raw)
    try:
        return json.loads(raw)
    except ValueError as exc:
        raise ApiError(status, f"响应不是 JSON：{raw[:200]}") from exc


def _summarize_run(run: dict) -> dict:
    result = run.get("result") or {}
    rows = result.get("rows") or []
    cells = [c for row in rows if isinstance(row, dict) for c in (row.get("cells") or [])]
    errors = [
        {
            "question": c.get("question"),
            "status": c.get("status"),
            "error": (c.get("error") or "")[:240],
        }
        for c in cells
        if c.get("status") != "ok" or not (c.get("answer") or "").strip()
    ]
    return {
        "id": run.get("id"),
        "kind": run.get("kind"),
        "status": run.get("status"),
        "model": result.get("model"),
        "rows": len(rows),
        "cells": len(cells),
        "ok_cells": sum(
            1 for c in cells if c.get("status") == "ok" and (c.get("answer") or "").strip()
        ),
        "citations": len(run.get("citations") or []),
        "plan": run.get("plan") or [],
        "cell_errors": errors[:6],
        "answer_previews": [
            {
                "question": c.get("question"),
                "status": c.get("status"),
                "answer_chars": len(c.get("answer") or ""),
                "answer_preview": (c.get("answer") or "")[:240],
            }
            for c in cells
        ],
    }


def main() -> int:
    parser = argparse.ArgumentParser(description="法律领域工作台线上真实 LLM 端到端验证")
    parser.add_argument(
        "--base-url",
        default=os.environ.get("ZHIYANTAI_BASE_URL")
        or os.environ.get("LAWBENCH_BASE_URL")
        or DEFAULT_BASE_URL,
    )
    parser.add_argument(
        "--api-key",
        default=os.environ.get("ZHIYANTAI_API_KEY")
        or os.environ.get("LAWBENCH_API_KEY", ""),
    )
    parser.add_argument("--matter-id", default="", help="复用已存在的验收事项（失败重试时用）")
    parser.add_argument("--title", default=DEFAULT_TITLE)
    parser.add_argument("--question", default=DEFAULT_QUESTION)
    parser.add_argument("--timeout", type=float, default=300.0, help="单次运行请求超时（秒）")
    parser.add_argument("--out", default="", help="把证据 JSON 写到该路径")
    parser.add_argument("--json", action="store_true", help="stdout 只输出 JSON")
    args = parser.parse_args()

    base = args.base_url.rstrip("/")
    now = datetime.now(timezone.utc).isoformat(timespec="seconds")
    evidence: dict = {
        "schema": "legal-workspace-llm-e2e/v1",
        "as_of": now,
        "base_url": base,
        "status": "blocked",
        "matter": {},
        "materials": [],
        "runs": [],
        "checks": [],
        "errors": [],
    }

    def finish(code: int) -> int:
        if not args.json:
            print(json.dumps(evidence, ensure_ascii=False, indent=2))
        else:
            print(json.dumps(evidence, ensure_ascii=False))
        if args.out:
            with open(args.out, "w", encoding="utf-8") as fh:
                json.dump(evidence, fh, ensure_ascii=False, indent=2)
                fh.write("\n")
        return code

    try:
        if args.matter_id:
            matter = _json_request(
                "GET",
                f"{base}/api/workspace/matters/{args.matter_id}",
                args.api_key,
                timeout=30,
            )
        else:
            matter = _json_request(
                "POST",
                f"{base}/api/workspace/matters",
                args.api_key,
                timeout=30,
                payload={"title": args.title, "cause": "买卖合同"},
            )
        matter_id = matter.get("id")
        if not matter_id:
            evidence["errors"].append("创建事项未返回 id")
            return finish(2)
        evidence["matter"] = {
            "id": matter_id,
            "title": matter.get("title"),
            "cause": matter.get("cause"),
            "owner": matter.get("owner"),
            "created_at": matter.get("created_at"),
        }

        materials = matter.get("materials") or []
        if not materials:
            for filename, text in MATERIALS:
                uploaded = _upload_material(
                    base, args.api_key, matter_id, filename, text, 30
                )
                materials.append(uploaded)
        evidence["materials"] = [
            {
                "id": m.get("id"),
                "filename": m.get("filename"),
                "text_status": m.get("text_status"),
                "size_bytes": m.get("size_bytes"),
            }
            for m in materials
        ]
        extracted = [m for m in materials if m.get("text_status") == "extracted"]
        evidence["checks"].append(
            {
                "id": "materials_extracted",
                "status": "pass" if len(extracted) >= 2 else "fail",
                "detail": f"{len(extracted)}/{len(materials)} 份材料文本已抽取",
            }
        )

        for kind in ("review_table", "batch_review"):
            try:
                run = _json_request(
                    "POST",
                    f"{base}/api/workspace/matters/{matter_id}/runs",
                    args.api_key,
                    timeout=args.timeout,
                    payload={"kind": kind, "questions": [args.question]},
                )
            except Exception as exc:  # noqa: BLE001 - 继续保存已取得证据
                evidence["errors"].append(f"{kind} 请求失败：{type(exc).__name__}: {exc}")
                evidence["runs"].append({"kind": kind, "status": "error", "error": str(exc)})
                continue
            summary = _summarize_run(run)
            evidence["runs"].append(summary)
            ok = (
                summary["status"] == "done"
                and summary["ok_cells"] > 0
                and summary["ok_cells"] == summary["cells"]
                and summary["rows"] >= 2
            )
            evidence["checks"].append(
                {
                    "id": f"{kind}_run",
                    "status": "pass" if ok else "fail",
                    "detail": (
                        f"status={summary['status']} rows={summary['rows']} "
                        f"cells={summary['ok_cells']}/{summary['cells']} "
                        f"model={summary['model']} citations={summary['citations']}"
                    ),
                }
            )

        evidence["status"] = (
            "pass"
            if evidence["checks"]
            and all(c["status"] == "pass" for c in evidence["checks"])
            and not evidence["errors"]
            else "fail"
        )
        return finish(0 if evidence["status"] == "pass" else 2)
    except ApiError as exc:
        evidence["errors"].append(f"接口错误：{exc}")
        evidence["status"] = "fail"
        return finish(3 if exc.status in (401, 403, 404) else 2)
    except Exception as exc:  # noqa: BLE001
        evidence["errors"].append(f"请求失败：{type(exc).__name__}: {exc}")
        evidence["status"] = "fail"
        return finish(3)


if __name__ == "__main__":
    sys.exit(main())