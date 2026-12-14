p = ".env"
lines = open(p).read().splitlines()
db = "qa_empty_probe"
out = [line if not line.startswith("MONGO_DATABASE=") else "MONGO_DATABASE=" + db for line in lines]
open(p, "w").write("\n".join(out) + "\n")
print("set MONGO_DATABASE=" + db)
