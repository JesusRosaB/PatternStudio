import argparse
import json
import os
import re
import time
from pathlib import Path

import requests


SYSTEM_PROMPT = """You are an expert in Apache Flink CEP. Your task is to convert natural-language requests into valid JSON event-processing patterns.

PATTERN TYPES:
1. simple: immediate condition
2. tumbling: fixed non-overlapping window
3. sliding: continuously moving window
4. session: groups events until inactivity
5. join: joins two event types by key
6. sequence: ordered event sequence

AVAILABLE OPERATORS:
>, <, ==, !=, >=, <=, between, regex, in, contains, starts_with, ends_with

AVAILABLE AGGREGATORS:
avg, sum, max, min, count, stddev, variance, p50, p90, p95, p99, rate, delta

Respond only with JSON in this format:
{
  "name": "Descriptive name",
  "description": "Short explanation",
  "severity": "info|warning|critical",
  "window_type": "simple|tumbling|sliding|session|join|sequence",
  "logic": { ...fields according to window_type... }
}
"""


def compare_scalar(expected, actual):
    if isinstance(expected, (int, float)) and isinstance(actual, (int, float)):
        return float(expected) == float(actual)
    return expected == actual


def compare_logic(expected_logic, actual_logic):
    mismatches = []
    for key, expected_value in expected_logic.items():
        actual_value = actual_logic.get(key)
        if key == "steps":
            if not isinstance(actual_value, list) or len(actual_value) != len(expected_value):
                mismatches.append(key)
                continue
            for idx, step in enumerate(expected_value):
                actual_step = actual_value[idx]
                for step_key, step_expected in step.items():
                    if not compare_scalar(step_expected, actual_step.get(step_key)):
                        mismatches.append(f"steps[{idx}].{step_key}")
        elif not compare_scalar(expected_value, actual_value):
            mismatches.append(key)
    return mismatches


def clean_json_text(text):
    text = text.strip()
    if "```json" in text:
        text = text.split("```json", 1)[1].split("```", 1)[0]
    elif "```" in text:
        text = text.split("```", 1)[1].split("```", 1)[0]
    start = text.find("{")
    end = text.rfind("}")
    if start == -1 or end == -1 or end < start:
        raise ValueError("No JSON object found in model response")
    return text[start:end + 1]


def generate_via_patternstudio(api_url, prompt, max_attempts):
    payload = None
    response = None

    for _ in range(max_attempts):
        response = requests.post(
            f"{api_url}/ai-generate",
            json={"prompt": prompt},
            timeout=120,
        )
        if response.status_code != 429:
            break

        try:
            payload = response.json()
        except Exception:
            payload = {"error": response.text}

        detail = payload.get("detail", "")
        match = re.search(r"retry in (\d+)", detail, flags=re.IGNORECASE)
        wait_seconds = int(match.group(1)) + 1 if match else 15
        time.sleep(wait_seconds)

    if response.status_code >= 400:
        try:
            payload = response.json()
        except Exception:
            payload = {"error": response.text}
        return None, payload

    payload = response.json()
    return payload["pattern"], payload


def generate_via_openrouter(prompt, model_name, max_attempts, referer=None, title=None, max_tokens=400):
    api_key = os.getenv("OPENROUTER_API_KEY")
    if not api_key:
        raise RuntimeError("OPENROUTER_API_KEY is not set")

    headers = {
        "Authorization": f"Bearer {api_key}",
        "Content-Type": "application/json",
    }
    if referer:
        headers["HTTP-Referer"] = referer
    if title:
        headers["X-OpenRouter-Title"] = title

    payload = {
        "model": model_name,
        "temperature": 0,
        "max_tokens": max_tokens,
        "messages": [
            {"role": "system", "content": SYSTEM_PROMPT},
            {"role": "user", "content": prompt},
        ],
    }

    response = None
    last_payload = None
    for attempt in range(max_attempts):
        response = requests.post(
            "https://openrouter.ai/api/v1/chat/completions",
            headers=headers,
            json=payload,
            timeout=180,
        )
        if response.status_code not in (429, 503):
            break
        retry_after = response.headers.get("Retry-After")
        wait_seconds = int(retry_after) if retry_after and retry_after.isdigit() else min(10 * (attempt + 1), 60)
        time.sleep(wait_seconds)

    if response.status_code >= 400:
        try:
            last_payload = response.json()
        except Exception:
            last_payload = {"error": response.text}
        return None, last_payload

    last_payload = response.json()
    try:
        content = last_payload["choices"][0]["message"]["content"]
        pattern = json.loads(clean_json_text(content))
        return pattern, last_payload
    except Exception as exc:
        return None, {
            "error": f"response_parse_error: {exc}",
            "raw_response": last_payload,
        }


def evaluate_case(case, backend, api_url, model_name, max_attempts, referer=None, title=None, max_tokens=400):
    if backend == "patternstudio":
        pattern, payload = generate_via_patternstudio(api_url, case["prompt"], max_attempts)
    elif backend == "openrouter":
        pattern, payload = generate_via_openrouter(
            case["prompt"],
            model_name=model_name,
            max_attempts=max_attempts,
            referer=referer,
            title=title,
            max_tokens=max_tokens,
        )
    else:
        raise ValueError(f"Unsupported backend: {backend}")

    if pattern is None:
        return None, ["api_error"], payload

    mismatches = []
    if pattern.get("window_type") != case["expected"]["window_type"]:
        mismatches.append("window_type")

    mismatches.extend(compare_logic(case["expected"]["logic"], pattern.get("logic", {})))
    return pattern, mismatches, payload


def main():
    parser = argparse.ArgumentParser(description="Evaluate NL-to-IR translation with interchangeable LLM backends.")
    parser.add_argument(
        "--dataset",
        type=Path,
        default=Path("tests/benchmarks/nl_translation_goldset.json"),
        help="JSON dataset with prompts and expected patterns.",
    )
    parser.add_argument(
        "--backend",
        choices=["patternstudio", "openrouter"],
        default="patternstudio",
        help="Generation backend used for the evaluation.",
    )
    parser.add_argument(
        "--api-url",
        default="http://localhost:8000",
        help="Base URL of the PatternStudio API when backend=patternstudio.",
    )
    parser.add_argument(
        "--model",
        default="google/gemini-2.5-flash",
        help="Model name when backend=openrouter.",
    )
    parser.add_argument(
        "--max-attempts",
        type=int,
        default=4,
        help="Maximum retries for transient API failures.",
    )
    parser.add_argument(
        "--http-referer",
        default="https://patternstudio.local",
        help="Optional OpenRouter HTTP-Referer header.",
    )
    parser.add_argument(
        "--title",
        default="PatternStudio NL-IR Evaluation",
        help="Optional OpenRouter title header.",
    )
    parser.add_argument(
        "--max-tokens",
        type=int,
        default=400,
        help="Maximum completion tokens requested from OpenRouter.",
    )
    parser.add_argument(
        "--output",
        type=Path,
        default=Path("tests/benchmarks/nl_translation_eval_results.json"),
        help="Output path for the JSON report.",
    )
    args = parser.parse_args()

    dataset = json.loads(args.dataset.read_text(encoding="utf-8"))
    report = []
    exact_matches = 0
    structural_matches = 0
    total_manual_corrections = 0
    api_error_cases = 0

    for case in dataset:
        pattern, mismatches, payload = evaluate_case(
            case,
            backend=args.backend,
            api_url=args.api_url,
            model_name=args.model,
            max_attempts=args.max_attempts,
            referer=args.http_referer,
            title=args.title,
            max_tokens=args.max_tokens,
        )
        exact = len(mismatches) == 0
        structural = "window_type" not in mismatches and "api_error" not in mismatches

        if "api_error" in mismatches:
            api_error_cases += 1
        if exact:
            exact_matches += 1
        if structural:
            structural_matches += 1

        total_manual_corrections += len(mismatches)
        report.append(
            {
                "id": case["id"],
                "prompt": case["prompt"],
                "expected": case["expected"],
                "generated": pattern,
                "raw_response": payload,
                "mismatches": mismatches,
                "exact_match": exact,
                "structural_match": structural,
            }
        )

    summary = {
        "backend": args.backend,
        "model": args.model if args.backend == "openrouter" else "patternstudio-api",
        "cases": len(dataset),
        "exact_match_rate": exact_matches / len(dataset) if dataset else 0.0,
        "structural_match_rate": structural_matches / len(dataset) if dataset else 0.0,
        "api_error_rate": api_error_cases / len(dataset) if dataset else 0.0,
        "avg_manual_corrections": total_manual_corrections / len(dataset) if dataset else 0.0,
        "details": report,
    }

    args.output.write_text(json.dumps(summary, indent=2), encoding="utf-8")
    print(
        json.dumps(
            {
                "backend": summary["backend"],
                "model": summary["model"],
                "cases": summary["cases"],
                "exact_match_rate": round(summary["exact_match_rate"], 4),
                "structural_match_rate": round(summary["structural_match_rate"], 4),
                "api_error_rate": round(summary["api_error_rate"], 4),
                "avg_manual_corrections": round(summary["avg_manual_corrections"], 4),
                "output": str(args.output),
            },
            indent=2,
        )
    )


if __name__ == "__main__":
    main()
