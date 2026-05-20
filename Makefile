.PHONY: up down test clean build

up:
	docker-compose up --build -d

down:
	docker-compose down -v

test:
	cd option-a && sbt test

build:
	cd option-a && sbt clean compile

clean:
	docker-compose down -v
	cd option-a && sbt clean
