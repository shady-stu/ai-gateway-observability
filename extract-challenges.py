txt = open("/tmp/v2.txt").read().splitlines()
for i, line in enumerate(txt):
    if any(k in line.lower() for k in ["challenge", "limitation", "more time", "future"]):
        print(f"--- line {i} ---")
        for j in range(max(0, i-2), min(len(txt), i+18)):
            print(txt[j])
