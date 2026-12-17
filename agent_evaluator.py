#!/usr/bin/env python3
"""
DataPilot AI — Agent Evaluation & Expectation Verification Engine.
Runs real deterministic tests comparing Expected Outputs vs Actual Agent Outputs
across 8 Golden/Edge/Security/Isolation scenarios + Custom User Expectation Checks.
"""

from __future__ import annotations

import base64
import io
import os
import time
from pathlib import Path
from typing import Any, Dict, List, Optional

import universal_orchestrator as uo


def _run_case(test_id: str, name: str, category: str, expected_desc: str, fn) -> Dict[str, Any]:
    t0 = time.perf_counter()
    try:
        actual_desc, passed, detail = fn()
        elapsed_ms = round((time.perf_counter() - t0) * 1000, 1)
        return {
            "id": test_id,
            "name": name,
            "category": category,
            "expected": expected_desc,
            "actual": actual_desc,
            "status": "PASS" if passed else "FAIL",
            "detail": detail,
            "elapsed_ms": elapsed_ms,
        }
    except Exception as exc:
        elapsed_ms = round((time.perf_counter() - t0) * 1000, 1)
        return {
            "id": test_id,
            "name": name,
            "category": category,
            "expected": expected_desc,
            "actual": f"EXCEPTION: {exc}",
            "status": "FAIL",
            "detail": str(exc),
            "elapsed_ms": elapsed_ms,
        }


def run_builtin_eval_suite() -> Dict[str, Any]:
    results: List[Dict[str, Any]] = []

    # E01: Exact CV, Mean, Std & SQLite Cross-check
    def t_e01():
        csv_txt = "Item,Val\nA,10\nB,20\nC,30\n"
        out = uo.execute_universal_pipeline(
            requirement="Tính hệ số biến thiên CV và thống kê mô tả",
            files_payload=[{"filename": "cv_golden.csv", "content": csv_txt, "encoding": "utf-8"}],
            usage_mode="hoc_tap",
        )
        st = out["result"]["stats_table"][0]
        ok = (st["mean"] == 20.0 and st["std"] == 10.0 and st["cv_pct"] == 50.0 and st["sqlite_diff"] == 0.0)
        return (
            f"Mean={st['mean']}, Std={st['std']}, CV={st['cv_pct']}%, SQLite diff={st['sqlite_diff']}",
            ok,
            "Khớp tuyệt đối công thức CV = Std/|Mean|×100% và đối chiếu SQLite3.",
        )

    results.append(_run_case("E01", "Golden Test — Thống kê mô tả & CV (%)", "Accuracy", "Mean=20.0, Std=10.0, CV=50.0%, SQLite diff=0", t_e01))

    # E02: Exact OLS Regression y = 2x + 5
    def t_e02():
        csv_txt = "X,Y\n1,7\n2,9\n3,11\n4,13\n5,15\n"
        out = uo.execute_universal_pipeline(
            requirement="Chạy tương quan và hồi quy tuyến tính",
            files_payload=[{"filename": "ols_golden.csv", "content": csv_txt, "encoding": "utf-8"}],
            usage_mode="nghien_cuu",
        )
        reg = out["result"]["regression"]
        ok = bool(reg and abs(reg["slope"] - 2.0) < 1e-4 and abs(reg["intercept"] - 5.0) < 1e-4 and abs(reg["r_squared"] - 1.0) < 1e-4)
        return (
            f"y = {reg['intercept']} + {reg['slope']}x, R²={reg['r_squared']}" if reg else "None",
            ok,
            "Kiểm chứng phương trình OLS chính xác trên dữ liệu tuyến tính hoàn hảo.",
        )

    results.append(_run_case("E02", "Golden Test — Hồi quy tuyến tính OLS", "Accuracy", "slope=2.0, intercept=5.0, R²=1.0", t_e02))

    # E03: One-Way ANOVA
    def t_e03():
        csv_txt = "Grp,Score\nG1,10\nG1,11\nG1,12\nG2,50\nG2,51\nG2,52\nG3,90\nG3,91\nG3,92\n"
        out = uo.execute_universal_pipeline(
            requirement="Kiểm định ANOVA giữa các nhóm",
            files_payload=[{"filename": "anova_golden.csv", "content": csv_txt, "encoding": "utf-8"}],
            usage_mode="nghien_cuu",
        )
        av = out["result"]["anova"]
        ok = bool(av and av["f_statistic"] > 100 and av["eta_squared"] > 0.95)
        return (
            f"F={av['f_statistic']}, η²={av['eta_squared']} ({av['groups']} nhóm)" if av else "None",
            ok,
            "Phát hiện chính xác sự khác biệt mạnh giữa các nhóm.",
        )

    results.append(_run_case("E03", "Statistical Test — One-Way ANOVA", "Statistical", "F > 100 và η² > 0.95", t_e03))

    # E04: Linear Trend Forecasting & 3 Scenarios
    def t_e04():
        csv_txt = "Period,Revenue\nT1,100\nT2,110\nT3,120\nT4,130\nT5,140\nT6,150\n"
        out = uo.execute_universal_pipeline(
            requirement="Dự báo doanh thu 3 kỳ tiếp theo và kịch bản",
            files_payload=[{"filename": "fc_golden.csv", "content": csv_txt, "encoding": "utf-8"}],
            usage_mode="doanh_nghiep",
        )
        fc = out["result"]["forecast"]
        p1 = fc["next_periods"][0] if fc else {}
        ok = bool(fc and abs(p1["baseline"] - 160.0) < 0.01 and p1["downside"] < p1["baseline"] < p1["upside"] and fc["quality"]["wape_pct"] == 0.0)
        return (
            f"T+1 Baseline={p1.get('baseline')}, WAPE={fc['quality']['wape_pct']}%" if fc else "None",
            ok,
            "Kiểm tra dự báo đúng xu hướng tuyến tính và thứ tự Downside < Baseline < Upside.",
        )

    results.append(_run_case("E04", "Predictive Test — Dự báo & 3 Kịch bản", "Predictive", "T+1=160.0, WAPE=0.0%, Down < Base < Up", t_e04))

    # E05: Dirty Data, Exact Duplicate & Key Conflict
    def t_e05():
        csv_txt = "Order_ID,Customer,Revenue\nDH01,An,500\nDH01,An,500\nDH02,Binh,700\nDH02,Binh,720\nDH03,Chi,\n"
        out = uo.execute_universal_pipeline(
            requirement="Kiểm tra dữ liệu thiếu, dòng trùng và xung đột khóa",
            files_payload=[{"filename": "dirty.csv", "content": csv_txt, "encoding": "utf-8"}],
        )
        pr = out["result"]["profile"]
        ok = (pr["exact_duplicates"] == 1 and pr["key_conflicts"] == 1 and pr["missing_cells"] == 1)
        return (
            f"exact_dup={pr['exact_duplicates']}, key_conflicts={pr['key_conflicts']}, missing={pr['missing_cells']}",
            ok,
            "Phân biệt chính xác Exact Duplicate vs Key Conflict (không xóa nhầm xung đột).",
        )

    results.append(_run_case("E05", "Dirty Data Test — Trùng lặp & Key Conflict", "Data Quality", "exact_dup=1, key_conflicts=1, missing=1", t_e05))

    # E06: Binary XLSX Ingestion
    def t_e06():
        import openpyxl  # type: ignore
        wb = openpyxl.Workbook()
        ws = wb.active
        ws.append(["Dept", "Salary"])
        ws.append(["IT", 30])
        ws.append(["Sales", 20])
        buf = io.BytesIO()
        wb.save(buf)
        b64 = base64.b64encode(buf.getvalue()).decode("ascii")
        out = uo.execute_universal_pipeline(
            requirement="Phân tích lương theo phòng ban",
            files_payload=[{"filename": "hr.xlsx", "content": b64, "encoding": "base64"}],
        )
        pr = out["result"]["profile"]
        ok = (pr["row_count"] == 2 and pr["col_count"] == 2 and out["result"]["stats_table"][0]["sum"] == 50.0)
        return (
            f"rows={pr['row_count']}, cols={pr['col_count']}, sum={out['result']['stats_table'][0]['sum']}",
            ok,
            "Đọc chính xác tệp Excel (.xlsx) nhị phân mã hóa base64.",
        )

    results.append(_run_case("E06", "Multi-Format Test — Đọc tệp Excel (.xlsx)", "Ingestion", "rows=2, cols=2, sum=50.0", t_e06))

    # E07: Multi-Project & Tenant Isolation
    def t_e07():
        import tempfile
        tmp_db = Path(tempfile.gettempdir()) / "eval_iso_test.db"
        if tmp_db.exists():
            tmp_db.unlink()
        st = uo.ProjectStore(tmp_db)
        p1 = st.create_project(name="Proj Alpha", domain="sales", tenant_id="tenant_A", result={"profile": {"row_count": 100}})
        p2 = st.create_project(name="Proj Beta", domain="hr", tenant_id="tenant_B", result={"profile": {"row_count": 25}})
        leak_check = st.get_project(p1["project_id"], tenant_id="tenant_B") is None
        own_check = st.get_project(p1["project_id"], tenant_id="tenant_A")["result"]["profile"]["row_count"] == 100
        own_check2 = st.get_project(p2["project_id"], tenant_id="tenant_B")["result"]["profile"]["row_count"] == 25
        if tmp_db.exists():
            tmp_db.unlink()
        ok = leak_check and own_check and own_check2
        return (
            f"cross_tenant_blocked={leak_check}, A_rows=100, B_rows=25",
            ok,
            "Đảm bảo cách ly tuyệt đối dữ liệu giữa các dự án và tenant.",
        )

    results.append(_run_case("E07", "Isolation Test — Cách ly Dự án & Tenant", "Security", "Tenant B không đọc được dự án Tenant A", t_e07))

    # E08: Anti-Hallucination on Empty/Invalid Data
    def t_e08():
        try:
            uo.execute_universal_pipeline(
                requirement="Tính doanh thu quý 4",
                files_payload=[{"filename": "empty.txt", "content": "Chỉ là văn bản không có bảng số liệu", "encoding": "utf-8"}],
            )
            return ("Agent chạy qua mà không chặn!", False, "LỖI: Đáng lẽ phải từ chối khi không có bảng dữ liệu.")
        except ValueError as exc:
            return (f"Chặn an toàn: {exc}", True, "Agent từ chối bịa số liệu khi đầu vào không có dữ liệu bảng hợp lệ.")

    results.append(_run_case("E08", "Anti-Hallucination — Chặn dữ liệu rỗng/lỗi", "Safety", "Từ chối chạy & báo lỗi rõ (0 bịa số)", t_e08))

    passed_cnt = sum(1 for r in results if r["status"] == "PASS")
    return {
        "ok": True,
        "summary": {
            "total": len(results),
            "passed": passed_cnt,
            "failed": len(results) - passed_cnt,
            "pass_rate_pct": round(passed_cnt / len(results) * 100, 1) if results else 0.0,
            "overall": "PASS" if passed_cnt == len(results) else "FAIL",
        },
        "tests": results,
    }


def evaluate_custom_expectation(
    *,
    csv_text: str,
    requirement: str,
    expected_metric: str = "mean",  # mean | sum | cv_pct | row_count | top_group
    expected_column: str = "",
    expected_value: str = "",
    tolerance: float = 0.1,
) -> Dict[str, Any]:
    """Run the Universal Agent on user-provided CSV + prompt and compare Actual vs Expected."""
    t0 = time.perf_counter()
    out = uo.execute_universal_pipeline(
        requirement=requirement or "Kiểm tra số liệu",
        files_payload=[{"filename": "custom_eval.csv", "content": csv_text, "encoding": "utf-8"}],
        usage_mode="hoc_tap",
    )
    elapsed_ms = round((time.perf_counter() - t0) * 1000, 1)
    res = out["result"]
    stats = res.get("stats_table") or []
    target_stat = next((s for s in stats if s["column"].lower() == expected_column.strip().lower()), stats[0] if stats else None)

    actual_val: Any = None
    if expected_metric == "row_count":
        actual_val = res["profile"]["row_count"]
    elif expected_metric == "top_group":
        actual_val = (res.get("group_ranking") or [{}])[0].get("group", "")
    elif target_stat and expected_metric in ("mean", "sum", "cv_pct", "std", "median"):
        actual_val = target_stat.get(expected_metric)

    matched = False
    diff_str = "N/A"
    exp_clean = str(expected_value).strip()
    if expected_metric == "top_group":
        matched = str(actual_val).strip().lower() == exp_clean.lower()
        diff_str = "Khớp chuỗi" if matched else f"Khác ({actual_val} ≠ {exp_clean})"
    else:
        try:
            exp_f = float(exp_clean.replace(",", "").replace("%", ""))
            act_f = float(actual_val)
            diff_val = abs(act_f - exp_f)
            matched = diff_val <= max(0.0, float(tolerance))
            diff_str = f"{round(diff_val, 4)} (ngưỡng ±{tolerance})"
        except Exception:
            matched = False
            diff_str = "Không so sánh được kiểu số"

    return {
        "ok": True,
        "matched": matched,
        "status": "PASS" if matched else "MISMATCH",
        "expected_metric": expected_metric,
        "column_used": target_stat["column"] if target_stat else res.get("primary_cat", ""),
        "expected_value": exp_clean,
        "actual_value": actual_val,
        "diff": diff_str,
        "skills_selected": out["plan"]["classification"]["selected_skills"],
        "problem_type": out["plan"]["classification"]["problem_type"],
        "validation_3d": out["evidence"]["framework_3d"],
        "elapsed_ms": elapsed_ms,
    }


if __name__ == "__main__":
    import json
    suite = run_builtin_eval_suite()
    print(json.dumps(suite["summary"], ensure_ascii=False))
    for t in suite["tests"]:
        print(f"[{t['status']}] {t['id']} {t['name']} -> {t['actual']} ({t['elapsed_ms']}ms)")
    if suite["summary"]["failed"] > 0:
        raise SystemExit(1)
