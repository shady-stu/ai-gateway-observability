from PIL import Image, ImageDraw, ImageFont
import os
W, H = 1800, 860
BG = (11, 18, 32)        # 0B1220
PANEL = (19, 30, 51)     # 131E33
BORDER = (42, 59, 92)    # 2A3B5C
BLUE = (90, 174, 255)    # 5AAEFF
GREEN = (61, 220, 151)   # 3DDC97
PURPLE = (183, 156, 255) # B79CFF
TEXT = (234, 240, 250)   # EAF0FA
MUTED = (159, 176, 201)  # 9FB0C9

def font(size, bold=False):
    cands = [
        "/usr/share/fonts/truetype/dejavu/DejaVuSansMono-Bold.ttf" if bold else "/usr/share/fonts/truetype/dejavu/DejaVuSansMono.ttf",
        "/usr/share/fonts/truetype/dejavu/DejaVuSansMono.ttf",
    ]
    for p in cands:
        if os.path.exists(p):
            return ImageFont.truetype(p, size)
    return ImageFont.load_default()

img = Image.new("RGB", (W, H), BG)
d = ImageDraw.Draw(img)
d.rounded_rectangle((24, 24, W-24, H-24), radius=24, fill=PANEL, outline=BORDER, width=3)
d.rectangle((24, 24, W-24, 104), fill=(22, 38, 64))
d.text((64, 48), "GATEWAY EVENT  —  JSON VALUE IN KAFKA", font=font(32, True), fill=BLUE)
d.text((64, 128), "One event per AI-gateway request   ·   Kafka key = tenantId", font=font(26), fill=MUTED)
d.text((64, 172), "Fields: requestId, timestamp (epoch ms), tenantId, clientId, endpoint, model, inputTokens, outputTokens, latencyMs, statusCode, user_email", font=font(21), fill=MUTED)

rows = [
    ('{', None, False),
    ('  "requestId": ', '"550e8400-e29b-41d4-a716-446655440000"', False),
    ('  "timestamp": ', '1765720445123', True),
    ('  "tenantId": ', '"tenant-acme"', False),
    ('  "clientId": ', '"client-web"', False),
    ('  "endpoint": ', '"/v1/chat/completions"', False),
    ('  "model": ', '"gpt-4o-mini"', False),
    ('  "inputTokens": ', '1532', True),
    ('  "outputTokens": ', '284', True),
    ('  "latencyMs": ', '612', True),
    ('  "statusCode": ', '200', True),
    ('  "user_email": ', '"alex.morgan@example.test"', False),
    ('}', None, False),
]
y = 240
mono = font(31)
for key, val, numeric in rows:
    if val is None:
        d.text((80, y), key, font=mono, fill=TEXT)
    else:
        d.text((80, y), key, font=mono, fill=BLUE)
        d.text((80 + d.textlength(key, font=mono), y), val, font=mono,
               fill=PURPLE if numeric else GREEN)
    y += 44

d.line((64, 800, W-64, 800), fill=BORDER, width=2)
d.text((64, 812), "After Spark: user_email is replaced by its SHA-256 hash; estimated_cost_usd is attached (raw_request_logs).", font=font(23), fill=MUTED)

out_dir = "/mnt/c/Users/shady/Downloads"
os.makedirs(out_dir, exist_ok=True)
out = os.path.join(out_dir, "gateway-event-json.png")
img.save(out)
print("saved", out, img.size)
