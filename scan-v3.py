txt = open("/tmp/v3.txt").read().splitlines()
keys = ["4.2", "Challenge", "Limitation", "stress", "Benchmark", "Future work", "Conclusion", "Contribution", "Fresh-start", "empty database", "34%", "Bloom"]
for k in keys:
    hits = [i for i, l in enumerate(txt) if k.lower() in l.lower()]
    print(f"### {k}: lines {hits[:8]}")
    for i in hits[:2]:
        for j in range(max(0, i-1), min(len(txt), i+10)):
            print(txt[j])
        print("...")
