#!/usr/bin/env bash
# Demonstração automatizada de tolerância a falhas (E5/E6/E7) para apresentação.
#
#   ./demo/demo.sh kafka            # derruba o líder (docker stop)
#   ./demo/demo.sh nats             # idem no NATS JetStream
#   ./demo/demo.sh kafka partition  # isola o líder da rede interna (E6)
#   PAUSE=1 ./demo/demo.sh nats     # espera ENTER entre as etapas (para narrar)
#
# Pré-requisitos: cluster no ar e ./go/bin/sdtool compilado (make build).
set -u
SYS=${1:-kafka}; MODE=${2:-stop}; PAUSE=${PAUSE:-0}
LOG=/tmp/demo_probe_${SYS}.log

case "$SYS" in
  kafka) CLI=cliente;      PFX=kafka; IPBASE=172.30.0.4 ;;
  nats)  CLI=cliente-nats; PFX=nats;  IPBASE=172.32.0.5 ;;
  *) echo "uso: $0 kafka|nats [stop|partition]"; exit 2 ;;
esac
SD="docker exec $CLI /app/sdtool"
B=$'\e[1m'; G=$'\e[32m'; R=$'\e[31m'; Y=$'\e[33m'; N=$'\e[0m'

step() { echo; echo "${B}${Y}▶ $*${N}"; [ "$PAUSE" = 1 ] && read -r -p "   [ENTER para continuar] "; }
ok()   { echo "  ${G}✔ PASS${N}  $*"; }
bad()  { echo "  ${R}✘ FAIL${N}  $*"; FAILED=1; }
FAILED=0

leader() {
  if [ "$SYS" = kafka ]; then
    docker exec cliente sh -c '/opt/kafka/bin/kafka-topics.sh --bootstrap-server $BS --describe --topic probe' \
      | grep -o 'Leader: [0-9]*' | head -1 | awk '{print $2}'
  else
    docker exec cliente-nats nats stream info PROBE 2>/dev/null | grep -m1 'Leader:' | awk '{print $NF}' | sed 's/nats//'
  fi
}
show_topology() {
  if [ "$SYS" = kafka ]; then
    docker exec cliente sh -c '/opt/kafka/bin/kafka-topics.sh --bootstrap-server $BS --describe --topic probe'
  else
    docker exec cliente-nats nats stream info PROBE 2>/dev/null | grep -E 'Replicas|Leader|Cluster|Name:|Lag|Current'
  fi
}

# ---- verificações iniciais
for i in 1 2 3; do
  docker ps --format '{{.Names}}' | grep -q "^${PFX}${i}$" || { echo "${R}contêiner ${PFX}${i} não está rodando${N}"; exit 2; }
done
[ -x go/bin/sdtool ] || [ -x ../go/bin/sdtool ] || echo "${Y}aviso: rode 'make build' antes${N}"

step "1/6  Preparando $SYS: recriando tópico/stream com 3 réplicas"
$SD reset --sys "$SYS" >/dev/null 2>&1; sleep 3
$SD setup --sys "$SYS" || { echo "${R}setup falhou${N}"; exit 2; }
sleep 2; show_topology

step "2/6  Iniciando produtor contínuo (200 mensagens, 1 a cada 100 ms, confirmação síncrona)"
$SD probe --sys "$SYS" --count 200 --interval 100ms > "$LOG" 2>&1 &
PROBE_PID=$!
sleep 4
L=$(leader)
[ -z "$L" ] && { echo "${R}não consegui descobrir o líder${N}"; kill $PROBE_PID 2>/dev/null; exit 2; }
echo "  Líder atual: ${B}${PFX}${L}${N}"

NET=$(docker network ls --format '{{.Name}}' | grep '_interna$' | grep "^${SYS}" | head -1)
NET=${NET:-${SYS}_interna}

if [ "$MODE" = partition ]; then
  step "3/6  PARTIÇÃO: isolando ${PFX}${L} da rede interna (continua acessível ao cliente)"
  docker network disconnect "$NET" "${PFX}${L}"
else
  step "3/6  FALHA: parando o líder ${PFX}${L} (docker stop)"
  docker stop -t 2 "${PFX}${L}" >/dev/null
fi

echo "  aguardando 10 s para observar a reação do cluster..."
sleep 10
echo "  --- últimos eventos do produtor ---"
grep -E 'ERRO|RECUPEROU|reconectado|desconectado' "$LOG" | tail -6
echo "  --- nova topologia ---"
NEWL=$(leader); show_topology
echo "  Novo líder: ${B}${PFX}${NEWL:-?}${N}"

step "4/6  RECUPERAÇÃO: religando ${PFX}${L}"
if [ "$MODE" = partition ]; then
  docker network connect --ip "${IPBASE}${L}" "$NET" "${PFX}${L}"
else
  docker start "${PFX}${L}" >/dev/null
fi

step "5/6  Aguardando o produtor terminar e o nó recuperado sincronizar"
wait $PROBE_PID 2>/dev/null
sleep 10
show_topology
grep -E 'janela de indisponibilidade|confirmadas=' "$LOG"

step "6/6  Verificando o que foi realmente gravado"
OUT=$($SD verify --sys "$SYS" --idle 5s)
echo "$OUT"
LINE=$(echo "$OUT" | grep '^RESULTADO')
get() { echo "$LINE" | sed -E "s/.*$1=([0-9]+).*/\1/"; }
LOST=$(get lost); OOO=$(get ooo); GH=$(get ghosts); DUP=$(get dups)
CONF=$(grep -oE 'confirmadas=[0-9]+' "$LOG" | tail -1 | cut -d= -f2)

echo; echo "${B}===== RESULTADO DA DEMONSTRAÇÃO ($SYS, modo $MODE) =====${N}"
[ "${LOST:-1}" = 0 ] && ok "nenhuma mensagem confirmada foi perdida" || bad "mensagens perdidas: ${LOST:-?}"
[ "${OOO:-1}" = 0 ]  && ok "ordem preservada" || bad "mensagens fora de ordem: ${OOO:-?}"
[ "${CONF:-0}" -ge 100 ] && ok "cluster voltou a aceitar escritas (${CONF} confirmadas de 200)" || bad "poucas confirmações (${CONF:-0}/200)"
[ -n "${NEWL:-}" ] && [ "$NEWL" != "$L" ] && ok "liderança migrou de ${PFX}${L} para ${PFX}${NEWL}" || bad "liderança não mudou"
echo "  (informativo) duplicadas=${DUP:-?}  fantasmas=${GH:-?}"
exit $FAILED
