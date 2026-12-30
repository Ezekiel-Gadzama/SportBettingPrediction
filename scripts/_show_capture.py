import json

d = json.load(open("logs/hard_books_push_capture.json", encoding="utf-8"))
for name, v in d.items():
    print(f"\n=== {name} ===")
    print("  WS:", v.get("ws"))
    apis = [a for a in v.get("apis", []) if "google" not in a and "pixel" not in a and "track" not in a and "ads" not in a and "sentry" not in a and "analytics" not in a]
    print(f"  APIs ({len(apis)}):")
    for a in apis:
        print("     ", a[:200])
