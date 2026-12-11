#!/usr/bin/env bash
# Lança N réplicas locais em segundo plano.
# Uso: ./lancar-replicas.sh <N> <url> <quota> [ficheiroTokens]
#   ficheiroTokens: um token por linha (gerados com /replica-token), só no 1.º registo.
# Exemplo: ./lancar-replicas.sh 3 ws://localhost:8765 8MB tokens.txt
set -e
N=$1; URL=$2; QUOTA=$3; TOKENS=$4
JAR=target/tpf-replica-1.0-SNAPSHOT.jar
for i in $(seq 1 "$N"); do
  TOKEN=""
  if [ -n "$TOKENS" ]; then TOKEN=$(sed -n "${i}p" "$TOKENS"); fi
  java -jar "$JAR" "r$i" "$URL" "$QUOTA" $TOKEN > "r$i.out" 2>&1 &
  echo "r$i lançada (pid $!)"
done
