import re
from collections import defaultdict, deque

def load_graph():
    graph = defaultdict(list)
    with open('config/map.conf', 'r', encoding='utf-8') as f:
        content = f.read()
    
    # Extract edges
    # Example: { id="1", pathId="shire-to-bree", from="the-shire", to="bree", cost=1 }
    pattern = re.compile(r'from="([^"]+)",\s*to="([^"]+)"')
    for match in pattern.finditer(content):
        u, v = match.groups()
        graph[u].append(v)
        graph[v].append(u) # Assuming undirected graph
        
    return graph

def bfs_paths(graph, start, goal):
    queue = deque([[start]])
    paths = []
    
    while queue:
        path = queue.popleft()
        node = path[-1]
        
        if node == goal:
            paths.append(path)
            continue
            
        for neighbor in graph.get(node, []):
            if neighbor not in path: # Avoid cycles
                new_path = list(path)
                new_path.append(neighbor)
                queue.append(new_path)
                
    return paths

def verify():
    graph = load_graph()
    all_paths = bfs_paths(graph, 'the-shire', 'mount-doom')
    path_strings = [" -> ".join(p) for p in all_paths]
    
    routes_to_verify = [
        # Route 1: Fellowship
        ['the-shire', 'bree', 'weathertop', 'rivendell', 'moria', 'lothlorien', 'emyn-muil', 'ithilien', 'cirith-ungol', 'mount-doom'],
        # Route 2: Northern Bypass
        ['the-shire', 'bree', 'rivendell', 'lothlorien', 'emyn-muil', 'dead-marshes', 'ithilien', 'cirith-ungol', 'mount-doom'],
        # Route 3: Dark Route
        ['the-shire', 'bree', 'rivendell', 'lothlorien', 'emyn-muil', 'dead-marshes', 'mordor', 'mount-doom'],
        # Route 4: Southern Corridor
        ['the-shire', 'tharbad', 'fords-of-isen', 'edoras', 'minas-tirith', 'osgiliath', 'minas-morgul', 'cirith-ungol', 'mount-doom']
    ]
    
    print(f"Total paths from The Shire to Mount Doom found via BFS: {len(all_paths)}")
    
    for i, route in enumerate(routes_to_verify, 1):
        if route in all_paths:
            print(f"Route {i} SUCCESS: {' -> '.join(route)}")
        else:
            print(f"Route {i} FAILED: Not found in graph!")

if __name__ == "__main__":
    verify()
