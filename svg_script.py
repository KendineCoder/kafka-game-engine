import re

svg_data = open('MiddleEarthMap.svg', 'r', encoding='utf-8').read()

mapping = {
    'The Shire': ('node-the-shire', 'free-peoples'),
    'Bree': ('node-bree', 'neutral'),
    'Tharbad': ('node-tharbad', 'neutral'),
    'Weathertop': ('node-weathertop', 'neutral'),
    'Rivendell': ('node-rivendell', 'free-peoples'),
    'Fangorn': ('node-fangorn', 'free-peoples'),
    'Fords of Isen': ('node-fords-of-isen', 'neutral'),
    'Rohan Plains': ('node-rohan-plains', 'free-peoples'),
    'Moria': ('node-moria', 'neutral'),
    'Helm\'s Deep': ('node-helms-deep', 'free-peoples'),
    'Isengard': ('node-isengard', 'shadow'),
    'Edoras': ('node-edoras', 'free-peoples'),
    'Lothlórien': ('node-lothlorien', 'free-peoples'),
    'Dead Marshes': ('node-dead-marshes', 'neutral'),
    'Emyn Muil': ('node-emyn-muil', 'neutral'),
    'Minas Tirith': ('node-minas-tirith', 'free-peoples'),
    'Ithilien': ('node-ithilien', 'neutral'),
    'Osgiliath': ('node-osgiliath', 'neutral'),
    'Minas Morgul': ('node-minas-morgul', 'shadow'),
    'Cirith Ungol': ('node-cirith-ungol', 'shadow'),
    'Mordor': ('node-mordor', 'shadow'),
    'Mount Doom': ('node-mount-doom', 'shadow')
}

def replace_g(match):
    inner = match.group(0)
    
    # Find text
    text_match = re.search(r'>([^<]+)</text>', inner)
    if text_match:
        name = text_match.group(1)
        if name in mapping:
            id_val, cls_val = mapping[name]
            # remove existing fill in circle only!
            inner = re.sub(r'(<circle[^>]*?)\s+fill="#[a-fA-F0-9]+"', r'\1', inner)
            # inject id and class
            inner = inner.replace('<g transform', f'<g id="{id_val}" class="map-node {cls_val}" transform')
            return inner
    
    return inner

# The groups look like: <g transform="translate(100,250)"> \n ... \n </g>
out = re.sub(r'<g transform="translate\(\d+,\d+\)">.*?</g>', replace_g, svg_data, flags=re.DOTALL)

with open('ui/map.html', 'w', encoding='utf-8') as f:
    f.write(out)
print('Done!')
