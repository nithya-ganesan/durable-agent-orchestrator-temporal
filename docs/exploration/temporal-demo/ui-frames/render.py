# Run from the temporal-demo directory: python ui-frames/render.py
from PIL import Image, ImageDraw, ImageFont
import textwrap
W,H=1536,720
B="/System/Library/Fonts/Supplemental/Arial Bold.ttf"; R="/System/Library/Fonts/Supplemental/Arial.ttf"
font=ImageFont.truetype(B,26); small=ImageFont.truetype(R,18)
lines=[l.rstrip("\n").split("|",1) for l in open("ui-frames/list.txt") if l.strip()]
n=len(lines)
c=Image.new("RGB",(W,H),(17,20,28)); d=ImageDraw.Draw(c)
d.text((W//2,H//2-40),"Temporal Web UI walkthrough",font=ImageFont.truetype(B,48),fill="white",anchor="mm")
d.text((W//2,H//2+20),"Durable agent orchestrator on Temporal (dev server in Docker, Web UI on localhost:8233)",font=small,fill=(180,190,210),anchor="mm")
c.save("ui-frames/out/000.png")
for i,(p,cap) in enumerate(lines,1):
    im=Image.open(p).convert("RGB").crop((0,0,1536,579))
    canvas=Image.new("RGB",(W,H),(17,20,28)); canvas.paste(im,(0,0))
    d=ImageDraw.Draw(canvas)
    y0=579; d.rectangle((0,y0,W,y0+3),fill=(90,120,255))
    d.text((24,y0+14),f"{i}/{n}",font=small,fill=(140,150,170))
    for j,t in enumerate(textwrap.wrap(cap,width=105)[:3]):
        d.text((80,y0+12+j*34),t,font=font,fill="white")
    canvas.save(f"ui-frames/out/{i:03d}.png")
with open("ui-frames/out/concat.txt","w") as f:
    for k in range(n+1):
        f.write(f"file '{k:03d}.png'\nduration {4 if k==0 else 6}\n")
    f.write(f"file '{n:03d}.png'\n")
print(n)
