from pptx import Presentation
from pptx.util import Inches, Pt
from pptx.dml.color import RGBColor
from pptx.enum.text import PP_ALIGN

SRC = '/mnt/c/Users/shady/Downloads/AI Gateway Observability.pptx'
OUT = '/mnt/c/Users/shady/Downloads/AI Gateway Observability - refined.pptx'
IMG = '/mnt/c/Users/shady/Downloads/gateway-event-json.png'
prs = Presentation(SRC)

MUTED = RGBColor(0x9F, 0xB0, 0xC9)
BLUE = RGBColor(0x5A, 0xAE, 0xFF)
TEXT = RGBColor(0xEA, 0xF0, 0xFA)

def set_first_run(shape, text):
    """Replace a textbox content while keeping its first run's formatting."""
    tf = shape.text_frame
    runs = [r for p in tf.paragraphs for r in p.runs]
    if not runs:
        p = tf.paragraphs[0]
        runs = [p.add_run()]
    runs[0].text = text
    for r in runs[1:]:
        r.text = ''
    # drop extra empty paragraphs (keeps layout stable)
    for p in list(tf.paragraphs)[1:]:
        if not ''.join(r.text for r in p.runs).strip():
            p._element.getparent().remove(p._element)

def shape_with_id(slide, sid):
    return next(sh for sh in slide.shapes if sh.shape_id == sid)

def remove_shape(sh):
    el = sh._element
    el.getparent().remove(el)

# ---------- Slide 2: replace filler 'KEY IDEA' with project truth ----------
s2 = prs.slides[1]
set_first_run(shape_with_id(s2, 40), "Live numbers come from the Atlas collections Spark writes.")
set_first_run(shape_with_id(s2, 34), "HLL++ & CMS estimates")

# ---------- Slide 5: filler -> EVENT DATA FORMAT with JSON image ----------
s5 = prs.slides[4]
set_first_run(shape_with_id(s5, 2), "EVENT DATA FORMAT")
set_first_run(shape_with_id(s5, 3), "A Kafka record value is one JSON object per AI-gateway request")
for sid in (5, 6, 7):
    remove_shape(shape_with_id(s5, sid))

s5.shapes.add_picture(IMG, Inches(1.15), Inches(1.62), width=Inches(17.7))

tb = s5.shapes.add_textbox(Inches(1.15), Inches(10.15), Inches(17.7), Inches(0.7))
tf = tb.text_frame
tf.word_wrap = True
p = tf.paragraphs[0]
r = p.add_run()
r.text = ("Raw email exists only in the Kafka value. Spark replaces it with a SHA-256 hash, "
          "attaches estimated_cost_usd, then writes the sanitized event to raw_request_logs.")
r.font.name = 'Inter'; r.font.size = Pt(17); r.font.color.rgb = MUTED
p.alignment = PP_ALIGN.LEFT

# ---------- Slide 6: unique-client estimate is per window, never summed ----------
s6 = prs.slides[5]
set_first_run(shape_with_id(s6, 24),
              "Top endpoints via CMS; unique clients per window via HLL++, never summed.")

# ---------- Slide 8: precise benchmark wording ----------
s8 = prs.slides[7]
set_first_run(shape_with_id(s8, 5),
              "Independent JS harness — 2M events · 10,688 groups · 7 repetitions · seed 42 (algorithmic, not JVM timing)")
def set_lines(shape, lines):
    """Set one text line per existing paragraph, preserving paragraph layout."""
    tf = shape.text_frame
    pars = list(tf.paragraphs)
    for i, text in enumerate(lines):
        if i >= len(pars):
            pars.append(tf.add_paragraph())
        runs = pars[i].runs
        if not runs:
            runs = [pars[i].add_run()]
        runs[0].text = text
        for r in runs[1:]:
            r.text = ''

set_lines(shape_with_id(s8, 11), [
    "2.34% mean error in Spark pipeline (544 groups)",
    "Bounded sketch state (Spark HLL precision σ = 0.05)",
    "Never retains individual client IDs",
])

# ---------- Slide 9: remove duplicated page number ----------
s9 = prs.slides[8]
remove_shape(shape_with_id(s9, 4))

prs.save(OUT)
print('saved', OUT)
