import os

path = "option-a/src/main/scala/rotr/http/ApiRouter.scala"
if not os.path.exists(path):
    print("Error: path does not exist")
    exit(1)

with open(path, "r", encoding="utf-8") as f:
    content = f.read()

old_block = """            respondWithDefaultHeaders(corsHeaders) {
              complete(events)
            }"""

new_block = """            complete(events)"""

if old_block not in content:
    print("Error: old_block not found in ApiRouter.scala!")
    exit(1)

content = content.replace(old_block, new_block)

with open(path, "w", encoding="utf-8") as f:
    f.write(content)

print("SUCCESS: ApiRouter.scala successfully patched!")
