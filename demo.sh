#!/bin/bash
# Everything needed for the defence. Run without arguments to see the list.
cd "$(dirname "$0")" || exit 1
export COMPOSE_PROGRESS=quiet
tool() { docker compose run --rm tools python -m "$@"; }
sql()  { docker compose exec -T "$1" psql -U orders -d orders -c "$2"; }
role() { docker compose exec -T "$1" psql -U orders -d orders -tAc \
         "select case when pg_is_in_recovery() then 'replica' else 'PRIMARY' end" 2>/dev/null || echo down; }
roles() { for n in orders-s0-a orders-s0-b orders-s1-a orders-s1-b; do echo "  $n: $(role $n)"; done; }
topics() { local b; for b in 1 2 3; do
    docker compose exec -T kafka-$b /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka-$b:9092 \
      --describe --topic orders 2>/dev/null && return; done; }
quorum() { local b; for b in 1 2 3; do
    docker compose exec -T kafka-$b /opt/kafka/bin/kafka-metadata-quorum.sh --bootstrap-server kafka-$b:9092 \
      describe --status 2>/dev/null | grep -E 'LeaderId|LeaderEpoch|CurrentVoters' && return; done; }

case "$1" in
  up)        docker compose up -d --build && echo "open http://localhost:${PORT:-8080}" ;;
  down)      docker compose down ;;
  reset)     docker compose down -v ;;
  test)      docker compose run --rm tools ;;
  check)     tool tools.check ;;
  load)      tool tools.load "${2:-1000}" "${3:-20}" "${4:-0}" ;;
  race|poison|schema|explain|duplicate) tool tools.demo "$1" ;;

  roles)     roles ;;
  failover)  # the primary of shard 0 crashes, its replica takes over
    p=orders-s0-a; r=orders-s0-b; [ "$(role $p)" = PRIMARY ] || { p=orders-s0-b; r=orders-s0-a; }
    [ "$(role $r)" = replica ] || { echo "$r is not a running replica, nothing to promote"; roles; exit 1; }
    echo "killing the primary $p"; docker compose kill $p
    echo "promoting $r"; sql $r "select pg_promote()" ; roles
    echo "bring the old one back with: ./demo.sh rejoin" ;;
  rejoin)    # the old primary returns and becomes a replica
    docker compose up -d --no-deps orders-s0-a orders-s0-b orders-s1-a orders-s1-b; sleep 8; roles ;;

  kafka)     quorum; topics ;;
  kill-broker) # "leader" = the current Raft leader, so the quorum has to elect a new one
    b=${2:-leader}; [ "$b" = leader ] && b=$(quorum | awk '/LeaderId/ {print $2}')
    echo "before:"; quorum; echo "killing kafka-$b"; docker compose kill "kafka-$b"; sleep 12; echo "after:"; quorum; topics ;;
  start-brokers) docker compose up -d --no-deps kafka-1 kafka-2 kafka-3; sleep 12; quorum; topics ;;
  lag)       docker compose exec -T kafka-2 /opt/kafka/bin/kafka-consumer-groups.sh \
               --bootstrap-server kafka-1:9092,kafka-2:9092,kafka-3:9092 --describe --all-groups 2>/dev/null \
               | awk 'NF && $1!="GROUP" {n[$1]+=$6} END {for (g in n) print "  " g ": " n[g] " messages behind"}' ;;

  replay)    # throw the read model away and rebuild it from Kafka
    docker compose stop analytics
    docker compose exec -T pg-core psql -U postgres -d analytics \
      -c "TRUNCATE event_log, order_facts, order_fact_items"
    sleep 12   # the group must become empty before its offsets can be changed
    docker compose exec -T kafka-2 /opt/kafka/bin/kafka-consumer-groups.sh \
      --bootstrap-server kafka-2:9092 --group analytics --reset-offsets --to-earliest --all-topics --execute | tail -3
    docker compose up -d --no-deps analytics; sleep 10; tool tools.check ;;

  *) cat <<'HELP'
./demo.sh up | down | reset      start, stop, stop and delete all data
          test | check | load [orders] [clients] [seconds]
  transactions   race            five customers, one last portion
                 duplicate       the same event delivered again changes nothing
  formats        schema          Avro against JSON, schema v1 against v2
  queries        explain         one query with and without an index
  events         poison          a broken message goes to the dead letter queue
                 lag | replay    consumer lag; rebuild analytics from the log
  replication    roles | failover | rejoin
  consensus      kafka | kill-broker [leader|1-3] | start-brokers
HELP
esac
