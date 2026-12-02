"""Print figures of the demo page (tram 9, avenue de Jette). Usage: demo_figures.py <base url> <out dir>."""
import sys
from playwright.sync_api import sync_playwright

base, out = sys.argv[1], sys.argv[2]
ZOOM = """() => { const q = dir().segments.filter(s => ["Broustin","Miroir"].includes(s.from) || s.to === "Broustin")
    .flatMap(s => s.path.map(p => [p[1], p[0]])); map.fitBounds(q, {padding: [25, 25], animate: false}) }"""
with sync_playwright() as p:
    b = p.chromium.launch()
    g = b.new_page(viewport={"width": 960, "height": 760}, device_scale_factor=2)

    def ready():
        g.wait_for_timeout(1500)
        g.wait_for_function("document.querySelector('#count').textContent.includes('segments')", timeout=200000)

    def slide(v):
        g.eval_on_selector("#target", "(e, v) => { e.value = v; e.dispatchEvent(new Event('input')) }", str(v))
        ready()

    def mapshot(name):
        g.wait_for_timeout(3500)
        g.screenshot(path=f"{out}/{name}.png", clip=g.locator("#map").bounding_box())

    g.goto(base + "/demo")
    g.add_style_tag(content=".leaflet-control-zoom{display:none}")
    g.wait_for_selector("select[name=line] option", state="attached")
    g.click("form button")
    ready()
    for _ in range(2):             # the first fit can land before the map has its final size
        g.wait_for_timeout(1500)
        g.evaluate("() => map.invalidateSize()")
        g.evaluate(ZOOM)
    mapshot("change")
    g.evaluate("""() => pick(dir().segments.filter(s => s.from === "Broustin" && s.to === "Miroir" && !s.stop_zone)[3])""")
    g.wait_for_timeout(500)
    d = g.locator("#detail").bounding_box()
    g.screenshot(path=f"{out}/detail.png", clip={"x": d["x"] - 8, "y": d["y"] - 8, "width": d["width"] + 16, "height": d["height"] + 4})
    print(g.inner_text("#detail"))
    g.evaluate("() => { sel = null }")
    g.click("button[data-view=a]")
    for v in (5, 20):
        slide(v)
        g.evaluate(ZOOM)
        mapshot(f"speed_{v}")
    b.close()
