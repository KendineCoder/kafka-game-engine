import re

content = open('ui/index.html', 'r', encoding='utf-8').read()

# Fix the aside block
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
                        
                        <label for="payload-input">Target/Path IDs:</label>
                        <input type="text" id="payload-input" placeholder="e.g. isengard" />
                        
                        <button type="submit" class="btn">Submit Order</button>
                    </form>
                </section>
            </aside>
                <select id="player-side">"""

content = re.sub(r'<aside>.*?<select id="player-side">', fixed_aside, content, flags=re.DOTALL)
open('ui/index.html', 'w', encoding='utf-8').write(content)
