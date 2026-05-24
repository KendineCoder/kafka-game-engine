import re

# Read the original 107-line index.html
with open('ui/index.html', 'r', encoding='utf-8') as f:
    html = f.read()

# Read the injected SVG map
with open('ui/map.html', 'r', encoding='utf-8') as f:
    map_svg = f.read()

# Replace the map div with the map SVG inside <div id="map" style="position:relative; width:100%; height:800px; overflow:hidden;">
# But first, wrap map_svg in <g id="units"></g> at the end?
# The original script might have added <g id="units"></g> inside the SVG.
map_svg = map_svg.replace('</svg>', '  <g id="units"></g>\n</svg>')

# Find the map container in index.html
# <div id="map"> ... </div>
new_map_div = f'<div id="map" style="position:relative; width:100%; height:800px; overflow:hidden;">\n{map_svg}\n</div>'
html = re.sub(r'<div id="map">.*?</div>', new_map_div, html, flags=re.DOTALL)

# Fix the aside block with the correct options
fixed_aside = """            <aside>
                <section id="action-panel">
                    <h2>Orders</h2>
                    <form id="order-form">
                        <label for="unit-select">Select Unit:</label>
                        <select id="unit-select">
                            <optgroup label="Free Peoples (Light)">
                                <option value="ring-bearer">Frodo / Ring Bearer</option>
                                <option value="aragorn">Aragorn</option>
                                <option value="gandalf">Gandalf</option>
                                <option value="legolas">Legolas</option>
                                <option value="gimli">Gimli</option>
                                <option value="rohan-cavalry">Rohan Cavalry</option>
                                <option value="gondor-army">Gondor Army</option>
                            </optgroup>
                            <optgroup label="The Shadow (Dark)">
                                <option value="witch-king">The Witch-King</option>
                                <option value="nazgul-2">Nazgul 2</option>
                                <option value="nazgul-3">Nazgul 3</option>
                                <option value="saruman">Saruman</option>
                                <option value="uruk-hai-legion">Uruk-hai Legion</option>
                            </optgroup>
                        </select>
                        
                        <label for="order-type">Order Type:</label>
                        <select id="order-type">
                            <option value="MOVE_UNIT">Move Unit</option>
                            <option value="ASSIGN_ROUTE">Assign Route</option>
                            <option value="REDIRECT_UNIT">Redirect Unit</option>
                            <option value="DESTROY_RING">Destroy Ring</option>
                            <option value="MAIA_ABILITY">Maia Ability</option>
                            <option value="BLOCK_PATH">Block Path</option>
                            <option value="SEARCH_PATH">Search Path</option>
                            <option value="ATTACK_REGION">Attack Region</option>
                            <option value="REINFORCE_REGION">Reinforce Region</option>
                            <option value="FORTIFY_REGION">Fortify Region</option>
                            <option value="DEPLOY_NAZGUL">Deploy Nazgul</option>
                        </select>

                        <div id="order-payload">
                            <label for="payload-input">Target/Path IDs:</label>
                            <input type="text" id="payload-input" placeholder="Payload (JSON Array or String)">
                        </div>

                        <button type="submit" class="btn">Submit Order</button>
                    </form>
                </section>
                
                <section id="analysis-panel">
                    <h2>Analysis</h2>
                    <button id="refresh-analysis">Refresh Analysis</button>
                    <div id="analysis-results"></div>
                </section>

                <section id="event-log">
                    <h2>Event Log</h2>
                    <ul id="log-list"></ul>
                </section>
            </aside>"""

html = re.sub(r'<aside>.*?</aside>', fixed_aside, html, flags=re.DOTALL)

# Add the routes at the end of the body
routes_html = """
    <div style="margin-top: 20px; padding: 15px; background: rgba(0,0,0,0.5); border-radius: 8px; color: #ddd; font-size: 13px; line-height: 1.5; text-align: left;">
    <h3 style="color: #fff; margin-bottom: 10px;">Ring Bearer Routes</h3>
    <strong>Route 1 — Fellowship (13 turns):</strong> the-shire → bree → weathertop → rivendell → moria → lothlorien → emyn-muil → ithilien → cirith-ungol → mount-doom<br/>
    <strong>Route 2 — Northern Bypass (12 turns):</strong> the-shire → bree → rivendell → lothlorien → emyn-muil → dead-marshes → ithilien → cirith-ungol → mount-doom<br/>
    <strong>Route 3 — Dark Route (12 turns):</strong> the-shire → bree → rivendell → lothlorien → emyn-muil → dead-marshes → mordor → mount-doom<br/>
    <strong>Route 4 — Southern Corridor (13 turns):</strong> the-shire → tharbad → fords-of-isen → edoras → minas-tirith → osgiliath → minas-morgul → cirith-ungol → mount-doom
  </div>

  <script src="game.js"></script>
</body>
</html>"""

html = html.replace('    <script src="game.js"></script>\n</body>\n</html>', routes_html)

with open('ui/index.html', 'w', encoding='utf-8') as f:
    f.write(html)
