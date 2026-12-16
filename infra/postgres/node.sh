#!/bin/bash
# Entrypoint of one node of a replicated PostgreSQL pair (order shards).
#
# The role is decided at start-up, not hard-coded:
#   * the peer is already a primary  -> become its standby (clone it if needed)
#   * empty disk and BOOTSTRAP=yes   -> initialise a new primary
#   * empty disk and BOOTSTRAP=no    -> wait for the peer and clone it
#   * otherwise                      -> start with the data we have
# So a primary that crashed and was replaced comes back as a standby.
set -e
export PGDATA=${PGDATA:-/var/lib/postgresql/data} PGCONNECT_TIMEOUT=3
AS_PG=$(command -v gosu || command -v su-exec)

peer_is_primary() {
  [ "$(PGPASSWORD=$POSTGRES_PASSWORD psql -h "$PEER" -U "$POSTGRES_USER" -d "$POSTGRES_DB" \
      -tAc 'select not pg_is_in_recovery()' 2>/dev/null)" = "t" ]
}

clone_peer() {
  echo "node.sh: cloning $PEER, this node becomes a standby"
  mkdir -p "$PGDATA"
  find "$PGDATA" -mindepth 1 -delete
  chown postgres "$PGDATA" && chmod 700 "$PGDATA"
  # -R writes standby.signal and primary_conninfo, -X stream copies WAL meanwhile
  PGPASSWORD=$REPLICATION_PASSWORD $AS_PG postgres \
    pg_basebackup -h "$PEER" -U replicator -D "$PGDATA" -R -X stream --checkpoint=fast
}

if [ ! -s "$PGDATA/PG_VERSION" ]; then
  if peer_is_primary; then
    clone_peer
  elif [ "$BOOTSTRAP" != "yes" ]; then
    until peer_is_primary; do echo "node.sh: waiting for $PEER"; sleep 1; done
    clone_peer
  fi
elif [ ! -f "$PGDATA/standby.signal" ] && peer_is_primary; then
  echo "node.sh: $PEER was promoted while this node was down"
  clone_peer
fi

exec docker-entrypoint.sh postgres \
  -c wal_level=replica -c hot_standby=on -c max_wal_senders=5 -c wal_keep_size=256MB \
  -c shared_buffers=32MB -c max_connections=80 -c wal_receiver_status_interval=1s
