"""Walkthrough video of the demo page. Usage: demo_capture.py <base url> <out dir>."""
import sys
from playwright.sync_api import sync_playwright

base, out = sys.argv[1], sys.argv[2]
with sync_playwright() as p:
    b = p.chromium.launch()
    c = b.new_context(viewport={"width": 1280, "height": 720}, record_video_dir=out, record_video_size={"width": 1280, "height": 720})
    g = c.new_page()
    errors = []
    g.on("pageerror", lambda e: errors.append(str(e)))
    pause = g.wait_for_timeout

    def ready():
        g.wait_for_function("document.querySelector('#count').textContent.includes('segments')", timeout=200000)

    def caption(text):
        g.evaluate("""t => { let d = document.querySelector('#cap'); if (!d) { d = document.body.appendChild(document.createElement('div')); d.id = 'cap';
          d.style = 'position:fixed;left:40%;bottom:18px;transform:translateX(-50%);background:#14213d;color:#fff;padding:10px 18px;font-size:20px;z-index:9999;max-width:70%'; }
          d.textContent = t }""", text)

    def zoom():
        g.evaluate("""() => { const q = dir().segments.filter(s => ["Simonis","Broustin","Miroir"].includes(s.from)).flatMap(s => s.path.map(p => [p[1], p[0]]));
            map.flyToBounds(q, {padding: [30, 30], duration: 2}) }""")

    def slide(v):
        g.eval_on_selector("#target", "(e, v) => { e.value = v; e.dispatchEvent(new Event('input')) }", str(v))
        pause(1500); ready(); pause(2500)

    g.goto(base + "/demo"); g.wait_for_selector("select[name=line] option", state="attached")
    caption("Where did trams gain or lose time? Only the public feed: one position every 20 s."); pause(3000)
    g.click("form button"); ready(); caption("Where does a tram's time go? Tram 9, autumn 2024."); pause(5000)
    caption("Stop areas, slow spots between stops, and waiting at termini."); pause(5000)
    caption("A slow spot: one click shows its time per vehicle."); g.click("#rank tr:first-child"); pause(6000)
    g.click("button[data-view=change]"); caption("Did the works fix anything? Autumn 2024 against autumn 2025."); pause(3000)
    caption("In between, STIB replaced the rails on avenue de Jette."); zoom(); pause(5000)
    g.evaluate("""() => pick(dir().segments.filter(s => s.from === "Broustin" && s.to === "Miroir" && !s.stop_zone)[3])""")
    caption("Every segment: time per vehicle, its error, before and after."); pause(5000)
    g.click("button[data-view=a]"); caption("Speed before."); pause(4000)
    g.click("button[data-view=b]"); caption("Speed after."); pause(4000)
    g.click("button[data-view=a]")
    caption("Ask for a smaller error: segments become longer."); slide(5)
    caption("Accept a larger one: the map becomes finer."); slide(20)
    slide(10); g.click("button[data-view=change]"); caption("Pick any line and any two periods."); pause(3000)
    g.select_option("select[name=line]", "55"); g.click("form button"); pause(2000); ready(); pause(4000)
    print("errors:", errors)
    path = g.video.path(); c.close(); b.close()
    ready_path = path
    print(ready_path)
