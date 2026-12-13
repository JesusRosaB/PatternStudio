import argparse
import json
from pathlib import Path


OPERATORS = [">", "<", ">=", "<=", "=="]
THRESHOLDS = [0, 5, 10, 50, 100]


def build_rule(i):
    return {
        "id": f"P-STATIC-{i:04d}",
        "name": f"bench-rule-{i}",
        "description": f"Static baseline rule {i}",
        "severity": ["info", "warning", "critical"][i % 3],
        "window_type": "simple",
        "logic": {
            "field": "value",
            "operator": OPERATORS[i % len(OPERATORS)],
            "value": THRESHOLDS[i % len(THRESHOLDS)]
        },
        "enabled": True,
        "tags": ["benchmark", "static-baseline", f"batch-{i // 100}"]
    }


def main():
    parser = argparse.ArgumentParser(description="Exporta reglas simples fijas para el baseline estático.")
    parser.add_argument("--rules", type=int, required=True, help="Número de reglas a generar.")
    parser.add_argument(
        "--output",
        type=Path,
        default=Path("tests/benchmarks/static_rules.json"),
        help="Ruta del JSON de salida."
    )
    args = parser.parse_args()

    rules = [build_rule(i) for i in range(args.rules)]
    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.output.write_text(json.dumps(rules, indent=2), encoding="utf-8")
    print(f"✅ Exportadas {len(rules)} reglas a {args.output}")


if __name__ == "__main__":
    main()
