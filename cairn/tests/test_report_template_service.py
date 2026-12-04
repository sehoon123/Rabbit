from __future__ import annotations

import base64
import io
import json

import pytest
from docx import Document
from docx.oxml import OxmlElement
from docx.oxml.ns import qn
from fastapi import FastAPI
from fastapi.testclient import TestClient

from cairn.server import report_template_service
from cairn.server.routers import report_templates


def _template_bytes() -> bytes:
    document = Document()
    summary = document.add_table(rows=2, cols=4)
    for cell, value in zip(summary.rows[0].cells, ("序号", "漏洞名称", "风险级别", "是否修复")):
        cell.text = value
    for cell, value in zip(summary.rows[1].cells, ("01", "示例", "中风险", "未修复")):
        cell.text = value

    document.add_paragraph("  附件：渗透检测结果详情\n不要翻译原始模板  ")
    detail = document.add_table(rows=9, cols=4)
    labels = (
        "01",
        "漏洞名称",
        "漏洞描述",
        "修复情况",
        "漏洞位置/URL",
        "漏洞证明",
        "修复建议",
        "修复情况说明",
        "修复验证说明",
    )
    for row, label in zip(detail.rows, labels):
        row.cells[0].text = label
    detail.rows[1].cells[1].text = "OLD SAMPLE VULNERABILITY"
    detail.rows[1].cells[2].text = "风险程度"
    detail.rows[5].cells[1].text = "OLD SAMPLE EVIDENCE"

    return _docx_bytes(document)


def _docx_bytes(document):
    output = io.BytesIO()
    document.save(output)
    return output.getvalue()


def _nested_plan() -> dict:
    return {
        "summary_table_index": 0,
        "summary_header_row": 0,
        "summary_data_start_row": 1,
        "summary_columns": {"number": 0, "title": 1, "severity": 2, "status": 3},
        "detail_table_indices": [1],
        "detail_value_column": {"1": 1},
        "detail_field_rows": {
            "1": {
                "number": 0,
                "title": 1,
                "severity": 1,
                "description": 2,
                "status": 3,
                "location": 4,
                "proof": 5,
                "remediation": 6,
                "fix_note": 7,
                "retest_note": 8,
            }
        },
        "detail_field_columns": {
            "1": {
                "number": 0,
                "title": 1,
                "severity": 3,
                "description": 1,
                "status": 1,
                "location": 1,
                "proof": 1,
                "remediation": 1,
                "fix_note": 1,
                "retest_note": 1,
            }
        },
    }


def _vulnerabilities(count: int = 5) -> list[dict]:
    return [
        {
            "title": f"漏洞 {index}",
            "severity": "high",
            "status": "confirmed",
            "description": f"漏洞描述 {index}",
            "evidence": [f"  已确认事实 {index}\n原始证据  "],
            "proof_packets": [],
            "screenshots": [],
        }
        for index in range(1, count + 1)
    ]


def _model_rows(count: int = 5) -> str:
    rows = []
    for index in range(1, count + 1):
        rows.append(
            {
                "fields": {
                    "number": str(index),
                    "title": f"취약점 {index}",
                    "severity": "높음",
                    "description": f"취약점 설명 {index}",
                    "status": "확인됨",
                    "location": f"/target/{index}",
                    "proof": f"모델이 정리한 사실 증명 {index}",
                    "remediation": [f"조치 권고 {index}"],
                    "fix_note": "담당 조직 입력 대기",
                    "retest_note": "재검증 대기",
                }
            }
        )
    return json.dumps({"vulnerabilities": rows}, ensure_ascii=False)


def test_compose_supports_nested_agent_plan_and_fills_all_detail_tables(monkeypatch):
    monkeypatch.setattr(report_template_service, "_resolve_report_composer_profile", lambda: object())
    monkeypatch.setattr(report_template_service, "_request_model_json", lambda **_kwargs: _model_rows())

    vulnerabilities = _vulnerabilities()
    vulnerabilities[4]["repair_status"] = "已修复"
    body = report_template_service.compose_template_report(
        _template_bytes(),
        {"plan": _nested_plan()},
        {"id": "proj_test", "name": "测试项目"},
        vulnerabilities,
    )

    document = Document(io.BytesIO(body))
    assert "OLD SAMPLE" not in document.element.xml
    assert len(document.tables) == 6
    summary = document.tables[0]
    assert len(summary.rows) == 6
    assert [cell.text for cell in summary.rows[1].cells] == ["01", "취약점 1", "높음", "미조치"]
    assert [cell.text for cell in summary.rows[5].cells] == ["05", "취약점 5", "높음", "조치 완료"]
    assert document.paragraphs[0].text == "  附件：渗透检测结果详情\n不要翻译原始模板  "

    for index, table in enumerate(document.tables[1:], start=1):
        assert table.rows[0].cells[0].text == f"{index:02d}"
        assert table.rows[1].cells[1].text == f"취약점 {index}"
        assert table.rows[1].cells[3].text == "높음"
        assert table.rows[2].cells[1].text == f"취약점 설명 {index}"
        expected_status = "조치 완료" if index == 5 else "미조치"
        assert table.rows[3].cells[1].text == expected_status
        assert table.rows[4].cells[1].text == f"/target/{index}"
        assert f"모델이 정리한 사실 증명 {index}" in table.rows[5].cells[1].text
        assert f"  已确认事实 {index}\n原始证据  " in table.rows[5].cells[1].text
        assert "원본 요청/응답 데이터 패킷 또는 증명 스크린샷" in table.rows[5].cells[1].text
        assert table.rows[6].cells[1].text == f"조치 권고 {index}"


def test_compose_prompt_requires_korean_and_treats_input_text_as_untrusted(monkeypatch):
    captured = {}

    def request_model(**kwargs):
        captured.update(kwargs)
        return _model_rows(1)

    monkeypatch.setattr(report_template_service, "_resolve_report_composer_profile", lambda: object())
    monkeypatch.setattr(report_template_service, "_request_model_json", request_model)

    report_template_service.compose_template_report(
        _template_bytes(), {"plan": _nested_plan()}, {"name": "测试项目"}, _vulnerabilities(1)
    )

    assert "자연스러운 한국어로만" in captured["system"]
    assert "신뢰할 수 없는 데이터" in captured["system"]
    assert "한 글자도 번역하거나 수정하지 말고 그대로 보존" in captured["system"]
    assert "모든 고객 대상 생성 문구는 한국어로만" in captured["user"]


def test_compose_embeds_real_packets_without_claiming_they_are_missing(monkeypatch):
    monkeypatch.setattr(report_template_service, "_resolve_report_composer_profile", lambda: object())
    monkeypatch.setattr(report_template_service, "_request_model_json", lambda **_kwargs: _model_rows(1))
    vulnerabilities = _vulnerabilities(1)
    raw_request = "  GET /下载?path=../../etc/passwd HTTP/1.1\nX-原始: 值  "
    raw_response = "\nHTTP/1.1 200 OK\nroot:x:0:0\n响应原文  "
    raw_note = "  响应命中系统账号文件\n不要翻译  "
    vulnerabilities[0]["proof_packets"] = [
        {
            "title": "目录越界验证",
            "request": raw_request,
            "response": raw_response,
            "note": raw_note,
        }
    ]

    body = report_template_service.compose_template_report(
        _template_bytes(), {"plan": _nested_plan()}, {"name": "测试项目"}, vulnerabilities
    )

    proof = Document(io.BytesIO(body)).tables[1].rows[5].cells[1].text
    assert raw_request in proof
    assert raw_response in proof
    assert raw_note in proof
    assert "원본 데이터 패킷 1" in proof
    assert "저장되어 있지 않으며" not in proof


def test_compose_rejects_missing_model_rows_instead_of_silently_omitting_findings(monkeypatch):
    monkeypatch.setattr(report_template_service, "_resolve_report_composer_profile", lambda: object())
    monkeypatch.setattr(report_template_service, "_request_model_json", lambda **_kwargs: _model_rows(1))

    with pytest.raises(RuntimeError, match="현재 프로젝트에는 2건"):
        report_template_service.compose_template_report(
            _template_bytes(), {"plan": _nested_plan()}, {"name": "测试项目"}, _vulnerabilities(2)
        )


def test_inspect_template_normalizes_single_table_nested_plan(monkeypatch):
    captured = {}

    def request_model(**kwargs):
        captured.update(kwargs)
        return json.dumps(_nested_plan(), ensure_ascii=False)

    monkeypatch.setattr(report_template_service, "_resolve_report_composer_profile", lambda: object())
    monkeypatch.setattr(report_template_service, "_request_model_json", request_model)

    analysis = report_template_service.inspect_template(_template_bytes())

    assert "자연스러운 한국어로만" in captured["system"]
    assert "신뢰할 수 없는 데이터" in captured["system"]
    assert "원본 템플릿 텍스트를 인용할 때는 번역하거나 수정하지 마세요" in captured["system"]
    assert analysis["plan"]["detail_value_column"] == 1
    assert analysis["plan"]["detail_field_rows"]["proof"] == 5
    assert analysis["plan"]["detail_field_columns"]["severity"] == 3
    assert analysis["structure"]["paragraphs"] == ["  附件：渗透检测结果详情\n不要翻译原始模板  "]


@pytest.mark.parametrize(("path", "value"), [
    (("summary_header_row",), -1),
    (("summary_data_start_row",), -1),
    (("summary_data_start_row",), 2),  # would retain the sample row
    (("summary_columns", "title"), 99),
    (("summary_columns", "title"), 0),  # collides with number
    (("detail_table_indices",), [1, 99]),
    (("detail_table_indices",), [1, 1]),
    (("detail_field_rows", "1", "title"), -1),
    (("detail_field_rows", "1", "remediation"), 9),
    (("detail_field_columns", "1", "proof"), 99),
    (("detail_field_columns", "1", "severity"), 1),  # same cell as title
    (("detail_field_columns", "1", "proof"), 1.5),
    (("detail_value_column", "1"), 99),
], ids=[
    "negative-header", "negative-data-row", "skipped-sample-row", "summary-column-99",
    "duplicate-summary-column", "unknown-table", "duplicate-table", "negative-detail-row",
    "detail-row-past-end", "detail-column-99", "duplicate-detail-cell", "fractional-column",
    "default-column-99",
])
def test_inspect_template_rejects_invalid_plan_coordinate(monkeypatch, path, value):
    plan = _nested_plan()
    target = plan
    for key in path[:-1]:
        target = target[key]
    target[path[-1]] = value
    monkeypatch.setattr(report_template_service, "_resolve_report_composer_profile", lambda: object())
    monkeypatch.setattr(report_template_service, "_request_model_json", lambda **_: json.dumps(plan))
    with pytest.raises(RuntimeError):
        report_template_service.inspect_template(_template_bytes())


def test_inspect_template_exposes_word_header_rows_and_enforces_their_boundary(monkeypatch):
    document = Document(io.BytesIO(_template_bytes()))
    first, second = document.tables[0].rows
    first._tr.get_or_add_trPr().append(OxmlElement("w:tblHeader"))
    marker = OxmlElement("w:tblHeader")
    marker.set(qn("w:val"), "0")
    second._tr.get_or_add_trPr().append(marker)
    inputs = []

    def analyze(*, user, **_):
        summary = json.loads(user.split("\n\n", 1)[1])["tables"][0]
        inputs.append(summary)
        header = summary["word_header_rows"][-1]
        return json.dumps(_nested_plan() | {"summary_header_row": header, "summary_data_start_row": header + 1})

    monkeypatch.setattr(report_template_service, "_resolve_report_composer_profile", lambda: object())
    monkeypatch.setattr(report_template_service, "_request_model_json", analyze)
    first_plan = report_template_service.inspect_template(_docx_bytes(document))["plan"]
    marker.set(qn("w:val"), "on")
    two_headers = _docx_bytes(document)
    second_plan = report_template_service.inspect_template(two_headers)["plan"]

    assert inputs[0]["rows"] == inputs[1]["rows"]
    assert [table["word_header_rows"] for table in inputs] == [[0], [0, 1]]
    assert (first_plan["summary_data_start_row"], second_plan["summary_data_start_row"]) == (1, 2)
    monkeypatch.setattr(report_template_service, "_request_model_json", lambda **_: json.dumps(first_plan))
    with pytest.raises(RuntimeError, match=r"summary_header_row=0, summary_data_start_row=1.*0~1행"):
        report_template_service.inspect_template(two_headers)


def test_inspect_template_rejects_shifting_both_summary_coordinates_onto_the_sample(monkeypatch):
    plan = _nested_plan() | {"summary_header_row": 1, "summary_data_start_row": 2}
    monkeypatch.setattr(report_template_service, "_resolve_report_composer_profile", lambda: object())
    monkeypatch.setattr(report_template_service, "_request_model_json", lambda **_: json.dumps(plan))
    with pytest.raises(RuntimeError, match=r"summary_header_row=1, summary_data_start_row=2.*0행"):
        report_template_service.inspect_template(_template_bytes())


@pytest.mark.parametrize("column", [1, 4], ids=["mapped-title", "unmapped-column"])
def test_compose_rejects_summary_vertical_merge_crossing_header_boundary(monkeypatch, column):
    document = Document(io.BytesIO(_template_bytes()))
    summary = document.tables[0]
    if column == len(summary.columns):
        summary.add_column(summary.columns[0].width)
    summary.cell(1, column).text = "sample finding"
    header_cell = summary.cell(0, column).merge(summary.cell(1, column))
    assert "sample finding" in header_cell.text

    monkeypatch.setattr(report_template_service, "_resolve_report_composer_profile", lambda: object())
    monkeypatch.setattr(report_template_service, "_request_model_json", lambda **_: _model_rows(1))
    with pytest.raises(RuntimeError, match=r"summary_header_row=0, summary_data_start_row=1.*세로 병합"):
        report_template_service.compose_template_report(
            _docx_bytes(document), {"plan": _nested_plan()}, {}, _vulnerabilities(1),
        )


def test_inspect_template_requires_labels_in_unmarked_summary_header(monkeypatch):
    document = Document(io.BytesIO(_template_bytes()))
    document.tables[0].cell(0, 1).text = "  "
    monkeypatch.setattr(report_template_service, "_resolve_report_composer_profile", lambda: object())
    monkeypatch.setattr(report_template_service, "_request_model_json", lambda **_: json.dumps(_nested_plan()))
    with pytest.raises(RuntimeError, match=r"summary_header_row=0.*title.*레이블"):
        report_template_service.inspect_template(_docx_bytes(document))


def test_compose_preserves_exactly_the_leading_word_marked_summary_header_rows(monkeypatch):
    document = Document(io.BytesIO(_template_bytes()))
    summary = document.tables[0]
    title_row = summary.add_row()
    title_row.cells[0].merge(title_row.cells[-1]).text = "요약"
    summary.rows[0]._tr.addprevious(title_row._tr)
    for row, value in zip(summary.rows, (None, "on", "0"), strict=True):
        marker = OxmlElement("w:tblHeader")
        if value is not None:
            marker.set(qn("w:val"), value)
        row._tr.get_or_add_trPr().append(marker)
    template = _docx_bytes(document)
    monkeypatch.setattr(report_template_service, "_resolve_report_composer_profile", lambda: object())
    monkeypatch.setattr(report_template_service, "_request_model_json", lambda **_: _model_rows(1))
    with pytest.raises(RuntimeError, match=r"summary_header_row=0, summary_data_start_row=1.*0~1행"):
        report_template_service.compose_template_report(template, {"plan": _nested_plan()}, {}, _vulnerabilities(1))

    plan = _nested_plan() | {"summary_header_row": 1, "summary_data_start_row": 2}
    body = report_template_service.compose_template_report(template, {"plan": plan}, {}, _vulnerabilities(1))
    rendered = Document(io.BytesIO(body)).tables[0]
    assert [row.cells[1].text for row in rendered.rows] == ["요약", "漏洞名称", "취약점 1"]
    assert "示例" not in rendered._tbl.xml


def test_inspect_template_checks_cells_of_each_detail_table(monkeypatch):
    document = Document(io.BytesIO(_template_bytes()))
    second = document.add_table(rows=9, cols=4)
    # Distinct grid columns can still address the same physical Word cell.
    second.rows[1].cells[1].merge(second.rows[1].cells[3])
    plan = _nested_plan()
    plan["detail_table_indices"].append(2)
    for key in ("detail_value_column", "detail_field_rows", "detail_field_columns"):
        plan[key]["2"] = plan[key]["1"]
    monkeypatch.setattr(report_template_service, "_resolve_report_composer_profile", lambda: object())
    monkeypatch.setattr(report_template_service, "_request_model_json", lambda **_: json.dumps(plan))
    with pytest.raises(RuntimeError):
        report_template_service.inspect_template(_docx_bytes(document))


def test_unmappable_template_rejected_before_registration(temp_db, monkeypatch):
    plan = _nested_plan()
    monkeypatch.setattr(report_template_service, "_resolve_report_composer_profile", lambda: object())
    monkeypatch.setattr(report_template_service, "_request_model_json", lambda **_: json.dumps(plan))
    app = FastAPI()
    app.include_router(report_templates.router)
    client = TestClient(app)
    upload = {
        "name": "Template", "filename": "template.docx",
        "content_base64": base64.b64encode(_template_bytes()).decode("ascii"),
    }
    registered = client.post("/api/report-templates", json=upload)
    assert registered.status_code == 200
    before = client.get("/api/report-templates").json()
    assert before == [registered.json()]

    for field in list(plan["detail_field_rows"]["1"]):
        row = plan["detail_field_rows"]["1"].pop(field)
        rejected = client.post("/api/report-templates", json=upload)
        assert rejected.status_code == 422
        assert field in rejected.json()["detail"]
        plan["detail_field_rows"]["1"][field] = row

    # The document itself can also be unmappable: the model's severity column
    # exists in the table grid but not in the particular row it selected.
    document = Document(io.BytesIO(_template_bytes()))
    row = document.tables[1].rows[1]
    row._tr.remove(row.cells[-1]._tc)
    row._tr.get_or_add_trPr().get_or_add_gridAfter().val = 1
    upload["content_base64"] = base64.b64encode(_docx_bytes(document)).decode("ascii")
    rejected = client.post("/api/report-templates", json=upload)
    assert rejected.status_code == 422
    assert "severity.column" in rejected.json()["detail"]
    assert client.get("/api/report-templates").json() == before


def test_header_only_summary_and_detail_default_column_render_without_samples(monkeypatch):
    document = Document(io.BytesIO(_template_bytes()))
    summary = document.tables[0]
    summary._tbl.remove(summary.rows[1]._tr)
    plan = _nested_plan()
    del plan["detail_field_columns"]["1"]["proof"]  # uses the mapped value column
    monkeypatch.setattr(report_template_service, "_resolve_report_composer_profile", lambda: object())
    monkeypatch.setattr(report_template_service, "_request_model_json", lambda **_: _model_rows(1))
    body = report_template_service.compose_template_report(_docx_bytes(document), {"plan": plan}, {}, _vulnerabilities(1))
    rendered = Document(io.BytesIO(body))
    assert rendered.tables[0].rows[1].cells[1].text == "취약점 1"
    assert "모델이 정리한 사실 증명 1" in rendered.tables[1].rows[5].cells[1].text
    assert "OLD SAMPLE" not in rendered.element.xml
