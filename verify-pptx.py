from pptx import Presentation
p = '/mnt/c/Users/shady/Downloads/AI Gateway Observability - refined.pptx'
prs = Presentation(p)
print('slides:', len(prs.slides))
for i, s in enumerate(prs.slides, 1):
    texts = [r.text for sh in s.shapes if sh.has_text_frame for pa in sh.text_frame.paragraphs for r in pa.runs if r.text.strip()]
    pics = sum(1 for sh in s.shapes if sh.shape_type == 13)
    print(f'--- SLIDE {i} (pictures={pics}) ---')
    print(' | '.join(texts)[:900])
