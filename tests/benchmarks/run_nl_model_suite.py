import argparse
import json
import subprocess
import sys
from pathlib import Path


def load_summary(path: Path):
    data = json.loads(path.read_text(encoding="utf-8"))
    return {
        "backend": data["backend"],
        "model": data["model"],
        "cases": data["cases"],
        "exact_match_rate": data["exact_match_rate"],
        "structural_match_rate": data["structural_match_rate"],
        "api_error_rate": data["api_error_rate"],
        "avg_manual_corrections": data["avg_manual_corrections"],
        "output": str(path),
    }


def main():
    parser = argparse.ArgumentParser(description="Run NL-to-IR evaluation across multiple models.")
    parser.add_argument(
        "--dataset",
        type=Path,
        default=Path("tests/benchmarks/nl_translation_goldset.json"),
        help="Gold-set JSON used for all model runs.",
    )
    parser.add_argument(
        "--models",
        nargs="+",
        required=True,
        help="List of OpenRouter model identifiers to evaluate.",
    )
    parser.add_argument(
        "--output-dir",
        type=Path,
        default=Path("tests/benchmarks/model_eval_runs"),
        help="Directory where per-model JSON reports will be written.",
    )
    parser.add_argument(
        "--summary",
        type=Path,
        default=Path("tests/benchmarks/model_eval_summary.json"),
        help="Path for the aggregate summary JSON.",
    )
    parser.add_argument(
        "--max-tokens",
        type=int,
        default=400,
        help="Maximum completion tokens requested from each model.",
    )
    args = parser.parse_args()

    args.output_dir.mkdir(parents=True, exist_ok=True)
    summaries = []

    for model in args.models:
        safe_name = model.replace("/", "__").replace(":", "__")
        output_path = args.output_dir / f"{safe_name}.json"
        cmd = [
            sys.executable,
            "tests/benchmarks/nl_translation_eval.py",
            "--backend",
            "openrouter",
            "--dataset",
            str(args.dataset),
            "--model",
            model,
            "--max-tokens",
            str(args.max_tokens),
            "--output",
            str(output_path),
        ]
        subprocess.run(cmd, check=True)
        summaries.append(load_summary(output_path))

    summaries.sort(key=lambda item: (-item["exact_match_rate"], -item["structural_match_rate"], item["avg_manual_corrections"]))
    args.summary.write_text(json.dumps(summaries, indent=2), encoding="utf-8")
    print(json.dumps(summaries, indent=2))


if __name__ == "__main__":
    main()
