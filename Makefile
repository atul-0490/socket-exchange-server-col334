HOST     ?= 127.0.0.1
PORT     ?= 5000
TRADER   ?= alice
INST     ?= JNST
COUNT    ?= 10000
ZIP      := socket-exchange-submission.zip

LAUNCHERS := server/run-server client/run-trader client/run-market-data

.PHONY: all prepare server trader market bonus zip clean

all: prepare

prepare:
	chmod +x $(LAUNCHERS)

server: prepare
	./server/run-server $(HOST) $(PORT)

trader: prepare
	./client/run-trader $(HOST) $(PORT) $(TRADER)

market: prepare
	./client/run-market-data $(HOST) $(PORT) $(INST)

bonus: prepare
	python3 src/generate_clients.py $(HOST) $(PORT) $(COUNT)

clean:
	rm -f $(ZIP)
	rm -rf src/__pycache__
