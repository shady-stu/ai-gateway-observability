from pypdf import PdfReader
p = "/mnt/c/Users/shady/Downloads/AIGatewayObservabilityFinalReportv3.pdf"
r = PdfReader(p)
print("PAGES", len(r.pages))
for i, page in enumerate(r.pages, 1):
    txt = page.extract_text() or ""
    print(f"===== PAGE {i} =====")
    print(txt[:3000])
