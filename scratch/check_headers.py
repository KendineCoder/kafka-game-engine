import urllib.request

url = "http://localhost:8080/events?side=FREE_PEOPLES"
try:
    req = urllib.request.Request(url, headers={"Accept": "text/event-stream"})
    with urllib.request.urlopen(req, timeout=3) as response:
        print("Status:", response.status)
        print("Headers:")
        for name, value in response.getheaders():
            print(f"  {name}: {value}")
except Exception as e:
    print("Error:", e)
