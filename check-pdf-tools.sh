which pdftotext || true
python3 -c 'import pypdf; print("pypdf ok")' 2>/dev/null || true
python3 -c 'import fitz; print("pymupdf ok")' 2>/dev/null || true
