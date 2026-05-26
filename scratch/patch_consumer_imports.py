import os

path = "option-a/src/main/scala/rotr/kafka/OrderConsumer.scala"
if not os.path.exists(path):
    print("Error: path does not exist")
    exit(1)

with open(path, "r", encoding="utf-8") as f:
    content = f.read()

# Replace Await.result with scala.concurrent.Await.result
content = content.replace("Await.result(f, 3.seconds)", "scala.concurrent.Await.result(f, 3.seconds)")

with open(path, "w", encoding="utf-8") as f:
    f.write(content)

print("SUCCESS: OrderConsumer.scala successfully updated with explicit scala.concurrent.Await!")
