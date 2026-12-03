#!/bin/bash
# Training workload for the PGO build ("make pgo").
#
# usage: pgo-train.sh <redis-server> <redis-cli> <redis-benchmark>
#
# "make pgo" does profile guided optimization with GCC. It builds Redis with
# -fprofile-generate, runs this script to collect a profile, then builds again
# with -fprofile-use.
#
# The compiler optimizes for what it sees in the profile, so this workload
# decides what gets faster. Commands that are common in production are sent
# many times, less common ones fewer times. Every data type is used in every
# encoding (listpack, hashtable, skiplist, ...), so that the profile covers
# all of them.
#
# What the script does, in order:
#
#   1. Standalone server
#      - each command in the list below, with and without pipelining
#      - SET / GET with values from 16 bytes to 16KB
#      - the features a single command cannot cover: transactions, scripts,
#        stream consumer groups, pub/sub, expiry, blocking pops, client side
#        caching, ACL users, big requests
#      - a dataset with keys of every type and encoding, then SAVE and BGSAVE
#   2. Start the server again, this time with io-threads. It loads the RDB
#      saved in step 1. Run the command list and SET / GET once more, so that
#      they are also profiled with io-threads.
#   3. Attach two replicas to it: full sync (to disk and diskless) and a
#      partial resync. Run the command list once more, so that the replicas
#      apply the writes.
#   4. Eviction: a server with maxmemory, with LRU, LFU and TTL policies
#   5. Active defrag: fragment the heap, defrag while commands run
#   6. AOF: write, rewrite, load
#   7. Cluster: steps 1 and 3 on a cluster node. Then add a second node and
#      move half of the slots to it with atomic slot migration.
#
# Everything runs on loopback with small datasets and takes several minutes.
# Set PGO_TRAIN_VERBOSE=1 to print the time spent in each step.
#
# If a step fails, the script exits with an error and "make pgo" stops. The
# only step that can be skipped is active defrag, in a build without jemalloc.

SERVER=$1; CLI=$2; BENCH=$3
if ! [ -x "$SERVER" ] || ! [ -x "$CLI" ] || ! [ -x "$BENCH" ]; then
    echo "usage: $0 <redis-server> <redis-cli> <redis-benchmark>" >&2
    exit 1
fi
set -f      # no globbing: commands and patterns contain * and ?

TMP=$(mktemp -d "${TMPDIR:-/tmp}/redis-pgo.XXXXXX") || exit 1
PIDS=""
cleanup() { for p in $PIDS; do kill -9 "$p" 2>/dev/null; done; rm -rf "$TMP"; }
trap cleanup EXIT
# redis-cli and redis-benchmark are instrumented as well and share source files
# with the server (event loop, networking, allocator), so their counters end up
# in the profile too. This is on purpose: measured with and without them, the
# server is faster with them (pipelined GET/SET with io-threads on x86).
note() { echo "pgo-train: $*" >&2; }
phase() { [ -n "$PGO_TRAIN_VERBOSE" ] && note "${SECONDS}s: $*"; return 0; }
# fail <message>: print it with the tail of the server logs and exit
fail() {
    local log
    note "$*"
    set +f
    for log in "$TMP"/*/log; do
        [ -f "$log" ] && { echo "--- $log" >&2; tail -5 "$log" >&2; }
    done
    exit 1
}

TO=""; command -v timeout >/dev/null 2>&1 && TO="timeout 120"
# Ports (and cluster bus ports, +10000) are kept below the ephemeral port range,
# otherwise they can collide with the client side of a benchmark connection.
BASE=$((11000 + ($$ % 9000)))
P_M=$BASE; P_R1=$((BASE+1)); P_R2=$((BASE+2)); P_E=$((BASE+3)); P_A=$((BASE+4))
P_C1=$((BASE+5)); P_C2=$((BASE+6)); P_C3=$((BASE+7)); P_C4=$((BASE+8)); P_D=$((BASE+9))

cli() { local port=$1; shift; $TO "$CLI" -p "$port" "$@" 2>/dev/null; }

# start <name> <port> [server args...]
start() {
    local name=$1 port=$2 i=0; shift 2
    mkdir -p "$TMP/$name"
    "$SERVER" --port "$port" --bind 127.0.0.1 --dir "$TMP/$name" --logfile "$TMP/$name/log" \
        --save "" --appendonly no --repl-diskless-sync-delay 0 "$@" &
    local pid=$!
    PIDS="$PIDS $pid"; eval "PID_$name=$pid"
    until [ "$(cli "$port" ping)" = PONG ]; do
        i=$((i+1)); [ $i -gt 600 ] && return 1
        kill -0 "$pid" 2>/dev/null || return 1
        sleep 0.1
    done
    # Something else may be listening on that port: never talk to (and later
    # shut down) a server that is not ours.
    cli "$port" info server | tr -d '\r' | grep -qx "process_id:$pid" || { note "port $port is in use by another server"; return 1; }
}

# stop <name> <port>: clean shutdown, so that the profile is written
stop() {
    local pid i=0; eval "pid=\$PID_$1"
    [ -n "$pid" ] || return 0
    cli "$2" shutdown nosave >/dev/null
    while kill -0 "$pid" 2>/dev/null; do i=$((i+1)); [ $i -gt 300 ] && return 1; sleep 0.1; done
}

# bench <port> <pipeline> <requests> <benchmark args / command...>
bench() {
    local port=$1 pipe=$2 n=$3; shift 3
    $TO "$BENCH" -p "$port" -q -c 20 -P "$pipe" -n "$n" -r 20000 "$@" >/dev/null 2>&1
}

# script <port>: commands from stdin, one per line (for sequences and quoting)
script() { $TO "$CLI" -p "$1" >/dev/null 2>&1; }

# lua_bench <port> <pipeline> <requests> <script> [-r <keyspace>] <numkeys> <keys and args...>
lua_bench() {
    local port=$1 pipe=$2 n=$3 sha range=""
    sha=$(cli "$port" script load "$4"); shift 4
    [ -n "$sha" ] || return 0
    [ "$1" = -r ] && { range="-r $2"; shift 2; }
    bench "$port" "$pipe" "$n" $range evalsha "$sha" "$@"
}

# bg_cli <port> <command...>: a client that stays connected in the background
# (subscriber). Its pid is left in $BG.
bg_cli() {
    local port=$1; shift
    "$CLI" -p "$port" "$@" >/dev/null 2>&1 &
    BG=$!; PIDS="$PIDS $BG"
}
# rep <count> <line>...: print the lines <count> times
rep() { local n=$1 i=0; shift; while [ $i -lt "$n" ]; do printf '%s\n' "$@"; i=$((i+1)); done; }

# wait_for <tries> <command...>: retry every 100ms until the command succeeds
wait_for() { local n=$1 i=0; shift; until "$@"; do i=$((i+1)); [ $i -gt "$n" ] && return 1; sleep 0.1; done; }
link_up() { cli "$1" info replication | grep -q master_link_status:up; }
bgsave_done() { cli "$1" info persistence | grep -q rdb_bgsave_in_progress:0; }
defrag_done() { cli "$1" info memory | grep -q active_defrag_running:0; }
rewrite_done() { cli "$1" info persistence | grep -q aof_rewrite_in_progress:0; }
cluster_ok() { cli "$1" cluster info | grep -q cluster_state:ok; }
offset() { cli "$1" info replication | grep ^master_repl_offset | tr -d '\r' | cut -d: -f2; }
caught_up() { [ "$(offset "$2")" -ge "$(offset "$1")" ] 2>/dev/null; }
asm_state() { cli "$1" cluster migration status all | grep -A1 -x state | tail -1 | tr -d '\r'; }
asm_done() { case "$(asm_state "$1")" in completed|failed) return 0;; esac; return 1; }

V=xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx     # 48 bytes: raw string
S=xxxxxxxxxxxxxxxx                                     # 16 bytes: embstr
LONG=$V$V$V$V$V$V$V$V; LONG=$LONG$LONG$LONG            # 1152 bytes: long member
LK=long:$V$V                                           # 101 bytes: long key name prefix

# ------------------------------------------------------------------ commands
# "<tier> <command>". Tier 1: the commands that dominate real workloads.
# Tier 2: common. Tier 3: coverage. __rand_int__ is a random 12 digit number
# below 20000. Keys named s* are small collections (listpack / intset), keys
# named b* are a few big ones (hashtable / skiplist / quicklist). All of these
# are single-key commands, so the same list is used in cluster mode.
#
# Requests per command for each tier. The weight of a command in the profile
# is its request count, so tier 1 decides what the hot paths look like.
TIER1=30000; TIER2=8000; TIER3=2000
CMDS="
1 set key:__rand_int__ $V
1 get key:__rand_int__
1 get nokey:__rand_int__
1 set skey:__rand_int__ $S
1 get skey:__rand_int__
1 set ikey:__rand_int__ 1234567
1 get ikey:__rand_int__
1 setex ekey:__rand_int__ 100000 $V
1 set lock:__rand_int__ $S nx ex 100000
1 incr counter:__rand_int__
1 incrby counter:__rand_int__ 7
1 del lock:__rand_int__
1 exists key:__rand_int__
1 expire key:__rand_int__ 100000
1 ttl ekey:__rand_int__
1 hset sh:__rand_int__ f1 $V f2 $S f3 12345
1 hget sh:__rand_int__ f2
1 hmget sh:__rand_int__ f1 f3 nofield
1 hgetall sh:__rand_int__
1 hincrby sh:__rand_int__ cnt 1
1 hset bh:1 f:__rand_int__ $V
1 hget bh:1 f:__rand_int__
1 hset bh:2 f:__rand_int__ $S
1 hmget bh:2 f:__rand_int__ f:__rand_int__ f:__rand_int__
1 lpush q:__rand_int__ $V
1 rpop q:__rand_int__
1 rpush q:__rand_int__ $V
1 lpop q:__rand_int__
1 lpush bl:1 $V
1 lrange bl:1 0 9
1 sadd ss:__rand_int__ a b c
1 sismember ss:__rand_int__ b
1 smembers ss:__rand_int__
1 sadd bs:1 member:__rand_int__
1 sismember bs:1 member:__rand_int__
1 srem bs:1 member:__rand_int__
1 zadd sz:__rand_int__ 1 a 2 b 3 c
1 zrange sz:__rand_int__ 0 -1
1 zscore sz:__rand_int__ b
1 zadd bz:1 __rand_int__ member:__rand_int__
1 zincrby bz:1 1 member:__rand_int__
1 zscore bz:1 member:__rand_int__
1 zrange bz:1 0 9
1 zrevrange bz:1 0 9 withscores
1 zrangebyscore bz:1 1000 2000 limit 0 10
1 zrank bz:1 member:__rand_int__
1 xadd bst:1 * field $V
1 publish channel $V
1 ping
2 set $LK:__rand_int__ $V
2 get $LK:__rand_int__
2 hset $LK:h:__rand_int__ f1 $V
2 hget $LK:h:__rand_int__ f1
2 setnx nx:__rand_int__ $V
2 getset key:__rand_int__ $V
2 getdel nx:__rand_int__
2 getex ekey:__rand_int__ ex 100000
2 append akey:__rand_int__ xxxxxxxx
2 strlen akey:__rand_int__
2 getrange akey:__rand_int__ 0 15
2 setrange akey:__rand_int__ 4 yyyy
2 decr counter:__rand_int__
2 incrbyfloat fcounter:__rand_int__ 1.5
2 psetex ekey:__rand_int__ 100000000 $V
2 pexpire key:__rand_int__ 100000000
2 pttl ekey:__rand_int__
2 persist ekey:__rand_int__
2 type key:__rand_int__
2 unlink ekey:__rand_int__
2 touch key:__rand_int__
2 hexists sh:__rand_int__ f1
2 hlen sh:__rand_int__
2 hkeys sh:__rand_int__
2 hvals sh:__rand_int__
2 hsetnx sh:__rand_int__ f4 $S
2 hdel sh:__rand_int__ f4
2 hstrlen sh:__rand_int__ f1
2 hexists bh:1 f:__rand_int__
2 hincrby bh:1 f:__rand_int__:n 1
2 hdel bh:2 f:__rand_int__
2 hscan bh:1 0 count 10
2 hrandfield bh:1
2 hsetex sh:__rand_int__ ex 100000 fields 1 f5 $S
2 hgetex sh:__rand_int__ ex 100000 fields 1 f1
2 hgetdel sh:__rand_int__ fields 1 f5
2 hexpire sh:__rand_int__ 100000 fields 1 f2
2 httl sh:__rand_int__ fields 1 f2
2 hpersist sh:__rand_int__ fields 1 f2
2 llen bl:1
2 lset bl:1 5 $V
2 rpoplpush bl:1 bl:1
3 lpop bl:1 3
2 lindex bl:1 500
2 lrange bl:1 0 99
2 ltrim bl:1 0 19999
2 lrange q:__rand_int__ 0 -1
2 scard ss:__rand_int__
2 srandmember ss:__rand_int__
2 smismember ss:__rand_int__ a x
2 spop ss:__rand_int__
2 srem ss:__rand_int__ c
2 sscan bs:1 0 count 10
2 scard bs:1
2 srandmember bs:1 3
2 sadd is:__rand_int__ 1 2 3 4
2 sismember is:__rand_int__ 3
2 sadd bis:1 __rand_int__
2 sismember bis:1 __rand_int__
2 zcard bz:1
2 zcount bz:1 1000 5000
2 zrevrank bz:1 member:__rand_int__
2 zmscore bz:1 member:__rand_int__ member:__rand_int__
2 zrevrangebyscore bz:1 2000 1000 limit 0 10
2 zrange bz:1 1000 2000 byscore limit 0 10
2 zrem bz:1 member:__rand_int__
3 zremrangebyrank bz:1 0 0
3 zpopmin bz:1
3 zpopmax bz:1
2 zscan bz:1 0 count 10
2 zrank sz:__rand_int__ c
2 zincrby sz:__rand_int__ 1 a
2 zrem sz:__rand_int__ c
2 zrangebyscore sz:__rand_int__ 0 10
2 xadd cst:1 maxlen ~ 1000 * field $V
2 xlen bst:1
2 xrange bst:1 - + count 10
2 xrevrange bst:1 + - count 10
2 xread count 10 streams bst:1 0
2 xtrim bst:1 maxlen ~ 10000
2 pfadd hll:__rand_int__ e:__rand_int__
2 pfcount hll:__rand_int__
2 pfadd bhll:1 e:__rand_int__
2 pfcount bhll:1
2 setbit bits:__rand_int__ 4000 1
2 getbit bits:__rand_int__ 4000
2 bitcount bits:__rand_int__
2 decrby counter:__rand_int__ 3
2 increx rl:__rand_int__ byint 1 ex 100000
2 delex lock:__rand_int__ ifeq $S
2 hmset sh:__rand_int__ f1 $V f2 $S
2 saddex ts:__rand_int__ ex 100000 members 2 a b
2 sexpire ts:__rand_int__ 100000 members 1 a
2 sttl ts:__rand_int__ members 1 a
2 spersist ts:__rand_int__ members 1 a
2 sismember ts:__rand_int__ b
2 arset smallarr:__rand_int__ 0 $S $S $S 12345
2 arget smallarr:__rand_int__ 2
2 armget smallarr:__rand_int__ 0 1 3 9
2 argetrange smallarr:__rand_int__ 0 3
2 arinsert smallarr:__rand_int__ $S
2 arlen smallarr:__rand_int__
2 arset bigarr:1 __rand_int__ $V
2 arget bigarr:1 __rand_int__
2 armset bigarr:1 __rand_int__ $S __rand_int__ $S
2 armget bigarr:1 __rand_int__ __rand_int__ __rand_int__
2 arinsert bigarr:2 $V
2 arring ring:1 1000 $V
2 argetrange bigarr:1 1000 1010
2 arscan bigarr:1 0 20000 limit 10
2 arlastitems bigarr:2 10
2 arcount bigarr:1
2 ardel bigarr:1 __rand_int__
3 arop bigarr:3 0 20000 sum
3 arset bigarr:3 __rand_int__ 12345
3 argrep bigarr:1 0 2000 exact $V limit 5
3 ardelrange bigarr:2 0 0
3 arnext bigarr:2
3 arseek ring:1 5
3 hincrbyfloat sh:__rand_int__ fl 1.5
3 hpexpire sh:__rand_int__ 100000000 fields 1 f1
3 hpttl sh:__rand_int__ fields 1 f1
3 hexpiretime sh:__rand_int__ fields 1 f1
3 lpushx q:__rand_int__ $V
3 rpushx q:__rand_int__ $V
3 lmpop 1 q:__rand_int__ left count 2
3 zmpop 1 sz:__rand_int__ min
3 zrangebylex sz:__rand_int__ - +
3 xautoclaim bst:1 grp c3 0 0-0 count 10
3 digest key:__rand_int__
3 bitfield_ro bf:__rand_int__ get u8 0
3 bitrangeintarray bits:__rand_int__ 0 -1
3 pexpireat key:__rand_int__ 4102444800000
3 geodist geo:1 m:__rand_int__ m:__rand_int__
3 bitpos bits:__rand_int__ 1
3 bitfield bf:__rand_int__ incrby u8 0 1
3 geoadd geo:1 13.361389 38.115556 m:__rand_int__
3 geopos geo:1 m:__rand_int__
3 geosearch geo:1 fromlonlat 13.36 38.11 byradius 10 km count 10
3 lpos bl:1 $V rank 1 maxlen 100
3 linsert q:__rand_int__ before nosuch $V
3 lrem q:__rand_int__ 1 nosuch
3 zrandmember bz:1
3 zlexcount sz:__rand_int__ - +
3 zremrangebyscore bz:1 0 0
3 expireat key:__rand_int__ 4102444800
3 expiretime key:__rand_int__
"
# Keyless / multi-key commands: standalone only.
CMDS_STANDALONE="
1 mget key:__rand_int__ key:__rand_int__ key:__rand_int__ key:__rand_int__ key:__rand_int__
1 mset mk:__rand_int__ $V mk:__rand_int__ $V mk:__rand_int__ $V
1 del key:__rand_int__ nokey:__rand_int__
1 scan 0 count 10
2 msetex 2 mk:__rand_int__ $V mk:__rand_int__ $V ex 100000
2 scan 0 match key:* count 100
2 exists key:__rand_int__ nokey:__rand_int__ skey:__rand_int__
2 sinter ss:__rand_int__ ss:__rand_int__
2 sunion ss:__rand_int__ ss:__rand_int__
2 sdiff ss:__rand_int__ ss:__rand_int__
2 zunionstore zdst:__rand_int__ 2 sz:__rand_int__ sz:__rand_int__
2 zinterstore zdst:__rand_int__ 2 sz:__rand_int__ sz:__rand_int__
2 lmove q:__rand_int__ q:__rand_int__ right left
2 smove ss:__rand_int__ ss:__rand_int__ a
3 copy key:__rand_int__ cp:__rand_int__ replace
3 msetnx mnx:__rand_int__ $S mnx:__rand_int__ $S
3 sinterstore sdst:__rand_int__ ss:__rand_int__ ss:__rand_int__
3 sunionstore sdst:__rand_int__ ss:__rand_int__ ss:__rand_int__
3 zinter 2 sz:__rand_int__ sz:__rand_int__
3 zunion 2 sz:__rand_int__ sz:__rand_int__ withscores
3 zdiff 2 sz:__rand_int__ sz:__rand_int__
3 zintercard 2 sz:__rand_int__ sz:__rand_int__
3 zrangestore zdst:__rand_int__ bz:1 0 9
3 sort is:__rand_int__
3 sintercard 2 ss:__rand_int__ ss:__rand_int__
3 pfmerge hlldst hll:__rand_int__ hll:__rand_int__
3 bitop and bdst bits:__rand_int__ bits:__rand_int__
3 info
"
# MGET with many keys: more keys than one prefetch batch.
MK=""; i=0; while [ $i -lt 30 ]; do MK="$MK key:__rand_int__"; i=$((i+1)); done
CMDS_STANDALONE="$CMDS_STANDALONE
2 mget$MK
2 mget$MK$MK$MK key:__rand_int__ nokey:__rand_int__
"

# commands <port> <list> <scale> [max tier]: each command pipelined, tier 1
# also not pipelined
commands() {
    local port=$1 scale=$3 max=${4:-3} tier line n total=0 failed=0
    while read -r tier line; do
        [ -z "$tier" ] && continue
        [ "$tier" -gt "$max" ] && continue
        case $tier in 1) n=$TIER1;; 2) n=$TIER2;; *) n=$TIER3;; esac
        n=$((n * scale / 100)); total=$((total+1))
        # redis-benchmark stops at the first error reply (expected e.g. for
        # writes on a replica or redirections in a cluster).
        if bench "$port" 16 $n $line; then
            [ "$tier" = 1 ] && bench "$port" 1 $n $line
        else
            failed=$((failed+1)); [ -n "$PGO_TRAIN_VERBOSE" ] && note "error reply: $line"
        fi
    done <<EOF
$2
EOF
    [ $((failed * 4)) -lt $total ]      # fails if a quarter of the commands failed
}

# core <port>: what real workloads are mostly made of, without pipelining and
# with more connections: GET / SET on small and medium values, multi-key
# reads and writes, small hashes.
core() {
    local port=$1 size
    for size in 16 100 1000; do
        bench "$port" 1 100000 -c 50 -r 100000 -d $size -t set,get
    done
    bench "$port" 1 60000 -c 200 -r 100000 -d 100 -t set,get
    bench "$port" 1 40000 -c 50 -r 100000 mget key:__rand_int__ key:__rand_int__ key:__rand_int__ key:__rand_int__ key:__rand_int__
    bench "$port" 1 40000 -c 50 -r 100000 mset key:__rand_int__ $V key:__rand_int__ $V key:__rand_int__ $V
    bench "$port" 1 40000 -c 50 hset sh:__rand_int__ f1 $V f2 $S f3 12345
    bench "$port" 1 40000 -c 50 hget sh:__rand_int__ f2
    bench "$port" 1 20000 -c 50 hgetall sh:__rand_int__
    return 0
}

# ------------------------------------------------------------- string values
# strings <port>: SET / GET with values from 64 bytes to 16KB
strings() {
    local port=$1
    bench "$port" 16 100000 -r 100000 -d 64 -t set,get || return 1
    bench "$port" 16 30000 -r 30000 -d 512 -t set,get || return 1
    bench "$port" 16 20000 -r 20000 -d 1024 -t set,get || return 1
    bench "$port" 16 8000 -r 8000 -d 4096 -t set,get || return 1
    bench "$port" 4 2000 -r 2000 -d 16384 -t set,get || return 1
    bench "$port" 1 5000 -r 100000 -d 64 -t set,get || return 1

    # redis-benchmark values are a single repeated byte, the best case for RDB
    # compression. Add values that look like real data: text made of words
    # and, one in eight, random bytes. ARGV[1] seeds the value.
    lua_bench "$port" 16 30000 '
        math.randomseed(7)
        local words = {}
        for i = 1, 128 do
            local chars = {}
            for j = 1, math.random(3, 10) do chars[j] = string.char(96 + math.random(26)) end
            words[i] = table.concat(chars)
        end

        math.randomseed(tonumber(ARGV[1]))
        local sizes = {16, 64, 256, 512, 1024, 4096}
        local size = sizes[math.random(6)]
        local parts, len = {}, 0
        if math.random(8) == 1 then
            while len < size do
                len = len + 1
                parts[len] = string.char(math.random(0, 255))
            end
            return redis.call("set", KEYS[1], table.concat(parts))
        end
        while len < size do
            local word = words[math.random(128)]
            parts[#parts + 1] = word
            len = len + #word + 1
        end
        return redis.call("set", KEYS[1], table.concat(parts, " "))
    ' -r 1000000 1 txt:__rand_int__ __rand_int__
    return 0
}

# -------------------------------------------------------------------- dataset
# dataset <port>: keys of every type in every encoding, from small to large,
# part of them with a TTL. The commands above create such keys as a side
# effect; this makes sure that RDB save and load, full sync, AOF rewrite and
# slot migration see all of them in known quantities.
dataset() {
    awk -v v="$V" -v s="$S" -v long="$LONG" '
    function many(prefix, from, n,    i, out) {     # "prefix<from> ... prefix<from+n-1>"
        out = ""
        for (i = from; i < from + n; i++) out = out " " prefix i
        return out
    }
    function pairs(prefix, value, from, n,    i, out) {   # "prefix<i> value ..."
        out = ""
        for (i = from; i < from + n; i++) out = out " " prefix i " " value
        return out
    }
    function times(value, n,    i, out) {           # "value value ..."
        out = ""
        for (i = 0; i < n; i++) out = out " " value
        return out
    }
    function scores(prefix, from, n,    i, out) {   # "<i> prefix<i> ..."
        out = ""
        for (i = from; i < from + n; i++) out = out " " i " " prefix i
        return out
    }
    BEGIN {
        big = long long long long                   # 4.6KB
        huge = big big big big                      # 18KB

        # strings: int, embstr, raw; 16 bytes to 18KB
        for (i = 0; i < 5000; i++) {
            print "set d:int:" i " " i * 7919
            print "set d:emb:" i " " s
            print "set d:raw:" i " " v
        }
        for (i = 0; i < 2000; i++) print "set d:1k:" i " " long
        for (i = 0; i < 500; i++) print "set d:4k:" i " " big
        for (i = 0; i < 100; i++) print "set d:18k:" i " " huge

        # hashes: listpack, listpack with field TTL, hashtable (many fields, a
        # long value), hashtable with field TTL
        for (i = 0; i < 4000; i++) print "hset d:h:lp:" i " f1 " v " f2 " s " f3 12345 f4 " v " f5 " s
        for (i = 0; i < 2000; i++) print "hsetex d:h:lpex:" i " ex 100000 fields 2 f1 " v " f2 " s
        for (i = 0; i < 1000; i++) print "hset d:h:longval:" i " f1 " long " f2 " s
        for (i = 0; i < 20; i++) {
            for (j = 0; j < 1000; j += 50) print "hset d:h:ht:" i pairs("f", v, j, 50)
            if (i % 2) print "hpexpire d:h:ht:" i " 100000000 fields 3 f1 f2 f3"
        }

        # hashes that share a template: 500 field sets with 3, 10 or 40 fields
        # and 3 hashes each. Short values are stored in a listpack (TMPL_LP),
        # a value over 64 bytes or more than 512 fields in an array (TMPL_ARRAY).
        for (t = 0; t < 500; t++) {
            nf = (t % 3 == 0) ? 3 : (t % 3 == 1) ? 10 : 40
            print "himport prepare fs" t many("field" t ":", 0, nf)
            for (i = 0; i < 3; i++) {
                line = "himport set d:h:tmpl:" t ":" i " fs" t
                for (j = 0; j < nf; j++) line = line " " ((t % 2) ? ((j % 4) ? v : v v) : ((j % 2) ? s : i * 31 + j))
                print line
            }
            print "himport discard fs" t
            # a long value moves a hash from the listpack to the array form
            if (t % 20 == 0) print "hset d:h:tmpl:" t ":0 field" t ":0 " long
            # a field that is not in the template: the first hash gets a new
            # template, the second one attaches to it
            if (t % 20 == 10) {
                print "hset d:h:tmpl:" t ":0 other " s
                print "hset d:h:tmpl:" t ":1 other " s
            }
        }
        for (t = 0; t < 10; t++) {
            print "himport prepare wide" t many("field", 0, 600)
            for (i = 0; i < 5; i++) print "himport set d:h:wide:" t ":" i " wide" t times(s, 600)
            print "himport discard wide" t
        }

        # lists: one listpack, quicklist with many nodes, quicklist of large
        # elements (20 x 1152 bytes is over the size limit of one listpack)
        for (i = 0; i < 3000; i++) print "rpush d:l:lp:" i " " s " " v " 12345 " s " " v
        for (i = 0; i < 20; i++)
            for (j = 0; j < 2000; j += 50) print "rpush d:l:ql:" i times(v, 50)
        for (i = 0; i < 50; i++) print "rpush d:l:long:" i times(long, 20)

        # sets: intset, listpack, hashtable (strings, integers), member TTL
        for (i = 0; i < 3000; i++) print "sadd d:s:is:" i many("", i, 8)
        for (i = 0; i < 3000; i++) print "sadd d:s:lp:" i many("member", i, 6)
        for (i = 0; i < 20; i++)
            for (j = 0; j < 2000; j += 50) print "sadd d:s:ht:" i many("member:", j, 50)
        for (i = 0; i < 10; i++)
            for (j = 0; j < 1000; j += 50) print "sadd d:s:bigint:" i many("", j, 50)
        for (i = 0; i < 2000; i++) print "saddex d:s:ttl:" i " ex 100000 members 3 a b c"

        # sorted sets: listpack, skiplist, long members
        for (i = 0; i < 3000; i++) print "zadd d:z:lp:" i scores("m", i, 5)
        for (i = 0; i < 20; i++)
            for (j = 0; j < 2000; j += 50) print "zadd d:z:sl:" i scores("member:", j, 50)
        for (i = 0; i < 200; i++) print "zadd d:z:long:" i " 1 " long ":a 2 " long ":b 3 " long ":c"

        # streams: short and long, some with a consumer group and pending entries
        for (i = 0; i < 200; i++) {
            for (j = 0; j < 50; j++) print "xadd d:x:" i " * field " v " n " j
            if (i % 2) {
                print "xgroup create d:x:" i " grp 0"
                print "xreadgroup group grp consumer1 count 10 streams d:x:" i " >"
            }
        }
        for (i = 0; i < 10; i++)
            for (j = 0; j < 2000; j++) print "xadd d:x:big:" i " * field " s

        # HyperLogLog (sparse, dense), bitmaps, arrays, geo
        for (i = 0; i < 500; i++) print "pfadd d:hll:sparse:" i many("e", i, 5)
        for (i = 0; i < 20; i++)
            for (j = 0; j < 5000; j += 50) print "pfadd d:hll:dense:" i many("e", j, 50)
        for (i = 0; i < 500; i++) print "setbit d:bits:" i " " (i * 37 % 4000) " 1"
        for (i = 0; i < 5; i++) print "setbit d:bits:big:" i " 8388607 1"
        for (i = 0; i < 1000; i++) print "arset d:ar:" i " 0 " s " " s " " s " 12345"
        for (i = 0; i < 10; i++)
            for (j = 0; j < 2000; j += 50) print "arset d:ar:big:" i " " j times(v, 50)
        for (i = 0; i < 20; i++)
            for (j = 0; j < 500; j++) print "geoadd d:geo:" i " " (13 + j / 1000) " " (38 + i / 1000) " m" j

        # a TTL on one key in four of each kind
        for (i = 0; i < 3000; i += 4) {
            print "expire d:raw:" i " 100000"
            print "expire d:h:lp:" i " 100000"
            print "expire d:l:lp:" i " 100000"
            print "expire d:s:is:" i " 100000"
            print "expire d:z:lp:" i " 100000"
        }
    }' | $TO "$CLI" -p "$1" --pipe >/dev/null 2>&1
}

# ------------------------------------------------------------------- features
# What a list of single commands cannot express: sessions, scripts, several
# clients working together, big inputs. Each function takes the port.

# Hash import with a field set (session state, so one connection), then reads
# and updates of the imported hashes.
hash_import() {
    awk -v v="$V" -v s="$S" 'BEGIN {
        print "himport prepare pgofs f1 f2 f3 f4 f5"
        for (i = 0; i < 30000; i++)
            printf "himport set th:%012d pgofs %s %s 12345 %s %d\n", i % 10000, v, s, v, i
        print "himport discard pgofs"
    }' | $TO "$CLI" -p "$1" --pipe >/dev/null 2>&1
    bench "$1" 16 20000 -r 10000 hget th:__rand_int__ f2
    bench "$1" 16 10000 -r 10000 hmget th:__rand_int__ f1 f3 f5
    bench "$1" 16 10000 -r 10000 hgetall th:__rand_int__
    bench "$1" 16 10000 -r 10000 hset th:__rand_int__ f3 $S
    bench "$1" 16 5000 -r 10000 hdel th:__rand_int__ f4
}

transactions() {
    # the hash tag keeps both keys in one slot, for cluster mode
    rep 1500 "multi" "incr {tx}counter" "set {tx}key $V" "get {tx}key" "exec" | script "$1"
    rep 300 "watch {tx}key" "multi" "set {tx}key $S" "exec" | script "$1"
}

# EVALSHA, EVAL with the script body (script cache lookup), functions.
scripting() {
    local set_get='
        redis.call("set", KEYS[1], ARGV[1])
        return redis.call("get", KEYS[1])'
    lua_bench "$1" 16 10000 "$set_get" 1 lua:__rand_int__ $V
    lua_bench "$1" 1 1000 "$set_get" 1 lua:__rand_int__ $V
    lua_bench "$1" 16 10000 '
        local n = redis.call("incr", KEYS[1])
        if n == 1 then redis.call("expire", KEYS[1], 100000) end
        return n' 1 rate:__rand_int__

    rep 2000 "eval \"return redis.call('get',KEYS[1])\" 1 key:000000000042" | script "$1"
    rep 300 "eval_ro \"return redis.call('hget',KEYS[1],'f1')\" 1 sh:000000000042" | script "$1"

    cli "$1" function load replace '#!lua name=pgolib
        redis.register_function("pgoset", function(keys, args)
            redis.call("hset", keys[1], "f", args[1])
            return redis.call("hget", keys[1], "f")
        end)' >/dev/null || return 0
    bench "$1" 16 5000 fcall pgoset 1 fn:__rand_int__ $V
}

# Consumer groups (read, acknowledge, acknowledge + delete), XADD + XDEL.
# The group on bst:1 exists already.
streams() {
    lua_bench "$1" 16 2000 '
        local r = redis.call("xreadgroup", "group", "grp", "c1", "count", "10", "streams", KEYS[1], ">")
        if r then
            for _, entry in ipairs(r[1][2]) do redis.call("xack", KEYS[1], "grp", entry[1]) end
        end
        return 1' 1 bst:1
    bench "$1" 16 2000 xreadgroup group grp c2 count 5 streams bst:1 ">"
    bench "$1" 16 500 xpending bst:1 grp
    lua_bench "$1" 16 3000 '
        local id = redis.call("xadd", KEYS[1], "*", "f", ARGV[1])
        return redis.call("xdel", KEYS[1], id)' 1 dst:1 $V
    lua_bench "$1" 16 1000 '
        local r = redis.call("xreadgroup", "group", "grp", "c4", "count", "5", "streams", KEYS[1], ">")
        if r then
            for _, entry in ipairs(r[1][2]) do redis.call("xackdel", KEYS[1], "grp", "ids", 1, entry[1]) end
        end
        return 1' 1 bst:1
}

# PUBLISH with a channel and a pattern subscriber, sharded pub/sub, and a
# fan-out: 10 channels with 40 subscribers on each.
pubsub() {
    local subs chans="" i

    bg_cli "$1" subscribe channel; subs=$BG
    bg_cli "$1" psubscribe "chan*"; subs="$subs $BG"
    sleep 0.2
    bench "$1" 16 20000 publish channel $V
    bench "$1" 1 2000 publish channel $V
    kill $subs 2>/dev/null

    bg_cli "$1" ssubscribe schannel
    sleep 0.2
    bench "$1" 16 5000 spublish schannel $V
    kill $BG 2>/dev/null

    i=0; while [ $i -lt 10 ]; do chans="$chans $(printf 'fan:%012d' $i)"; i=$((i+1)); done
    subs=""
    i=0; while [ $i -lt 40 ]; do bg_cli "$1" subscribe $chans; subs="$subs $BG"; i=$((i+1)); done
    sleep 0.3
    bench "$1" 16 20000 -r 10 publish fan:__rand_int__ $V$V$V
    bench "$1" 1 3000 -r 10 publish fan:__rand_int__ $V$V$V
    kill $subs 2>/dev/null
}

# Keys, hash fields and set members that expire while the workload runs:
# lazy expiry on access and the active expiry cycle.
expiry() {
    bench "$1" 16 30000 -r 30000 set tmp:__rand_int__ $V px 150
    bench "$1" 16 30000 -r 30000 hset tmph:__rand_int__ f $V
    bench "$1" 16 30000 -r 30000 pexpire tmph:__rand_int__ 150
    sleep 0.4
    bench "$1" 16 30000 -r 30000 get tmp:__rand_int__
    bench "$1" 16 20000 -r 20000 saddex tmps:__rand_int__ px 150 members 2 a b
    sleep 0.3
}

# Blocking pops served by pushes (job queue pattern).
blocking() {
    local pid
    bench "$1" 1 5000 brpop wq 5 & pid=$!
    sleep 0.2
    bench "$1" 1 6000 lpush wq $V
    wait $pid
    bench "$1" 1 2000 bzpopmin wz 5 & pid=$!
    sleep 0.2
    bench "$1" 1 2500 zadd wz __rand_int__ member:__rand_int__
    wait $pid
}

# DUMP + RESTORE of every type.
keyspace() {
    local dump_restore='
        local payload = redis.call("dump", KEYS[1])
        if not payload then return 0 end          -- the random key does not exist
        return redis.call("restore", KEYS[2], 0, payload, "replace")'
    lua_bench "$1" 16 2000 "$dump_restore" 2 key:__rand_int__ rst:__rand_int__
    lua_bench "$1" 16 2000 "$dump_restore" 2 sh:__rand_int__ rst:__rand_int__
    lua_bench "$1" 16 2000 "$dump_restore" 2 sz:__rand_int__ rst:__rand_int__
    lua_bench "$1" 16 20 "$dump_restore" 2 bz:1 rst:bz
}

# Client side caching (default and broadcast mode, some listeners restricted
# by ACL key patterns) and a user with key and command restrictions.
clients() {
    local subs="" i

    { echo "hello 3"; echo "client tracking on"
      rep 2000 "get key:000000000042" "get skey:000000000043"; } | script "$1"

    cli "$1" acl setuser pgouser on ">pgopass" "~key:*" "~sh:*" "+@read" "+@write" "+ping" >/dev/null
    bench "$1" 16 20000 --user pgouser -a pgopass set key:__rand_int__ $V
    bench "$1" 16 20000 --user pgouser -a pgopass get key:__rand_int__
    bench "$1" 16 10000 --user pgouser -a pgopass hget sh:__rand_int__ f1
    bench "$1" 1 2000 --user pgouser -a pgopass get key:__rand_int__
    cli "$1" acl deluser pgouser >/dev/null

    cli "$1" acl setuser pgobcast on ">pgopass" "~nomatch:*" "+@all" >/dev/null
    i=0; while [ $i -lt 10 ]; do
        { echo "hello 3"; echo "client tracking on bcast prefix key:"; sleep 3; } |
            "$CLI" -p "$1" >/dev/null 2>&1 & subs="$subs $!"
        { echo "hello 3 auth pgobcast pgopass"; echo "client tracking on bcast prefix key:"; sleep 3; } |
            "$CLI" -p "$1" >/dev/null 2>&1 & subs="$subs $!"
        i=$((i+1))
    done
    PIDS="$PIDS $subs"
    sleep 0.3
    bench "$1" 1 4000 set key:__rand_int__ $S
    bench "$1" 16 20000 set key:__rand_int__ $S
    kill $subs 2>/dev/null; wait $subs 2>/dev/null
    cli "$1" acl deluser pgobcast >/dev/null
}

# Commands with hotkeys tracking enabled.
observability() {
    cli "$1" hotkeys start metrics 2 cpu net >/dev/null
    bench "$1" 16 20000 set key:__rand_int__ $V
    bench "$1" 16 20000 get key:__rand_int__
    bench "$1" 16 10000 hget sh:__rand_int__ f1
    cli "$1" hotkeys get >/dev/null
    cli "$1" hotkeys stop >/dev/null
}

# Small bitmaps, and BITCOUNT over a 4MB bitmap from a random offset: the
# popcount loops are only hot with large inputs.
bitmaps() {
    rep 200 "setbit nbits 100 1" "setbit nbits 70000 1" "getbit nbits 100" "bitcount nbits" | script "$1"
    cli "$1" setbit bigbits 33554431 1 >/dev/null
    # through a script: SETBIT rejects the zero padded number as an offset
    lua_bench "$1" 16 20000 'return redis.call("setbit", KEYS[1], tonumber(ARGV[1]), 1)' \
        -r 33554432 1 bigbits __rand_int__
    lua_bench "$1" 4 400 'return redis.call("bitcount", KEYS[1], tonumber(ARGV[1]), -1)' \
        -r 4194304 1 bigbits __rand_int__
    bench "$1" 1 50 bitcount bigbits
}

# Commands whose cost is in the size of the reply or of the input: reading a
# whole collection, SCAN with a large COUNT or a type filter, many members or
# fields in one command.
big_requests() {
    local members="" lookups="" fields="" i

    bench "$1" 1 50 hgetall bh:2
    bench "$1" 1 50 smembers bis:1
    bench "$1" 1 20 lrange bl:1 0 -1

    bench "$1" 16 2000 -r 1000000 scan __rand_int__ count 500
    bench "$1" 16 300 -r 1000000 scan __rand_int__ count 5000
    bench "$1" 16 2000 -r 1000000 scan __rand_int__ count 100 type hash
    bench "$1" 16 1000 scan 0 type hash

    i=1; while [ $i -le 100 ]; do members="$members $i mem$i"; i=$((i+1)); done
    i=1; while [ $i -le 25 ]; do lookups="$lookups mem$i miss$i"; i=$((i+1)); done
    i=1; while [ $i -le 50 ]; do fields="$fields field:$i $LONG"; i=$((i+1)); done
    bench "$1" 16 2000 -r 500 zadd zm:__rand_int__ $members
    bench "$1" 16 5000 -r 500 zmscore zm:__rand_int__ $lookups
    bench "$1" 1 500 -r 500 zmscore zm:__rand_int__ $lookups
    bench "$1" 4 400 -r 200 hsetex hx:__rand_int__ ex 100000 fields 50 $fields
}

# Sorted sets beyond the single commands above: union and intersection of
# skiplist encoded sets, copying a big range, long members, ZSCAN.
sorted_sets() {
    bench "$1" 16 3000 -r 300 zadd zu:1 __rand_int__ member:__rand_int__
    bench "$1" 16 3000 -r 300 zadd zu:2 __rand_int__ member:__rand_int__
    bench "$1" 16 1000 zunion 2 zu:1 zu:2
    bench "$1" 16 1000 zunionstore zudst 2 zu:1 zu:2
    bench "$1" 16 500 zinterstore zidst 2 zu:1 zu:2
    bench "$1" 1 50 zrangestore zrdst bz:1 0 -1

    bench "$1" 16 20000 -r 20000 zadd bzl:1 __rand_int__ $LONG:__rand_int__
    bench "$1" 16 5000 zrevrangebyscore bzl:1 20000 1 withscores limit 1 10
    bench "$1" 1 1000 zrevrangebyscore bzl:1 20000 1 withscores limit 1 10
    bench "$1" 16 5000 -r 20000 zrank bzl:1 $LONG:__rand_int__

    bench "$1" 16 5000 -r 1000 zadd z1k:1 __rand_int__ member:__rand_int__
    bench "$1" 16 5000 zscan z1k:1 0
    bench "$1" 1 1000 zscan z1k:1 0
}

# LPOS, LREM and LINSERT that scan a whole list (strings, then integers): the
# scan loop only gets enough weight with long lists.
list_scan() {
    local same="${V%x}y"
    bench "$1" 16 2000 lpos bl:1 nosuch
    bench "$1" 16 2000 lpos bl:1 $same
    bench "$1" 16 1000 lrem bl:1 1 $same
    bench "$1" 16 1000 linsert bl:1 before $same $V
    cli "$1" eval 'redis.call("del", KEYS[1]) for i = 1, 10000 do redis.call("rpush", KEYS[1], i) end' 1 il:1 >/dev/null
    bench "$1" 16 2000 lpos il:1 999999999
    bench "$1" 16 1000 lrem il:1 1 999999999
    bench "$1" 16 1000 linsert il:1 before 999999999 1
}

# SORT of a list, a set and a sorted set (numeric, ALPHA, BY nosort), and
# CLIENT LIST / INFO with many connections: these loops need many elements or
# many clients to get weight.
sort_and_list_clients() {
    local k
    cli "$1" eval 'for i = 1, 1000 do local n = i * 7919 % 100003
                       redis.call("rpush", KEYS[1], n) redis.call("sadd", KEYS[2], n) end
                   for i = 1, 128 do local n = i * 7919 % 100003
                       redis.call("sadd", KEYS[3], n) redis.call("zadd", KEYS[4], 1, n)
                       redis.call("sadd", KEYS[5], "m" .. n) end' 5 so:l so:s so:is so:z so:lp >/dev/null
    for k in so:l so:s so:is so:z; do
        bench "$1" 10 500 sort $k
        bench "$1" 10 500 sort_ro $k
        bench "$1" 10 500 sort $k alpha
    done
    bench "$1" 10 1000 sort so:lp alpha
    bench "$1" 10 1000 sort so:z by nosort
    $TO "$BENCH" -p "$1" -q -c 200 -n 2000 client list >/dev/null 2>&1
    bench "$1" 1 500 info everything
}

resp3() {
    bench "$1" 16 10000 -3 get key:__rand_int__
    bench "$1" 16 10000 -3 hgetall sh:__rand_int__
    bench "$1" 16 10000 -3 zrange bz:1 0 9 withscores
    bench "$1" 16 10000 -3 smembers ss:__rand_int__
}

# features <port>: all of the above. They use the keys that commands() created.
features() {
    local f
    for f in hash_import transactions scripting streams pubsub expiry blocking keyspace \
             clients observability bitmaps big_requests sorted_sets list_scan sort_and_list_clients resp3; do
        $f "$1"
    done
    return 0
}

# --------------------------------------------------------------- standalone
start m $P_M || fail "server did not start"
cli $P_M xgroup create bst:1 grp 0 mkstream >/dev/null
commands $P_M "$CMDS$CMDS_STANDALONE" 100 || fail "command workload failed"
core $P_M
phase "standalone commands"
strings $P_M || fail "string workload failed"
features $P_M || fail "feature workload failed"
dataset $P_M
phase "strings+features"
cli $P_M save >/dev/null || fail "SAVE failed"
cli $P_M bgsave >/dev/null; sleep 0.2
wait_for 600 bgsave_done $P_M || fail "BGSAVE did not finish"
stop m $P_M || fail "server did not stop"

# Restart: loads the RDB written above (all types and encodings). This time
# with io-threads.
start m $P_M --io-threads 4 || fail "server did not restart"
phase "save+restart"
commands $P_M "$CMDS$CMDS_STANDALONE" 100 2 || fail "command workload failed (io-threads)"
core $P_M
strings $P_M || fail "string workload failed (io-threads)"

# Full sync to two replicas (disk-backed and diskless load), a partial resync,
# then a write stream that the replicas have to apply.
start r1 $P_R1 || fail "replica did not start"
phase "io-threads commands"
start r2 $P_R2 --repl-diskless-load flushdb || fail "replica did not start"
cli $P_R1 replicaof 127.0.0.1 $P_M >/dev/null
cli $P_R2 replicaof 127.0.0.1 $P_M >/dev/null
wait_for 1200 link_up $P_R1 || fail "replica sync failed"
wait_for 1200 link_up $P_R2 || fail "replica sync failed"
commands $P_M "$CMDS$CMDS_STANDALONE" 50 2 || fail "command workload failed (replication)"
cli $P_R1 client kill type master >/dev/null; sleep 0.3
wait_for 600 link_up $P_R1
strings $P_M || fail "string workload failed (replication)"
features $P_M
commands $P_R1 "$CMDS" 50 2                      # reads (and refused writes) on a replica
cli $P_M wait 2 1000 >/dev/null
wait_for 600 caught_up $P_M $P_R1
wait_for 600 caught_up $P_M $P_R2
stop r1 $P_R1 || fail "replica did not stop"
stop r2 $P_R2 || fail "replica did not stop"
stop m $P_M || fail "server did not stop"
phase "replication"

# ------------------------------------------------- eviction
eviction_part() {
    start e $P_E --maxmemory 40mb --maxmemory-policy allkeys-lru || return 1
    awk -v v="$V" 'BEGIN { for (i = 0; i < 2000; i++) printf "set blessed:%012d %s\n", i, v }' |
        $TO "$CLI" -p $P_E --pipe >/dev/null 2>&1
    bench $P_E 16 2000 -r 2000 bless set blessed:__rand_int__ no-evict
    bench $P_E 16 60000 -r 200000 -d 1024 -t set,get
    commands $P_E "$CMDS" 30 1
    bench $P_E 16 500 -r 2000 bless get blessed:__rand_int__
    cli $P_E bless scan 0 no-evict count 100 >/dev/null
    cli $P_E config set maxmemory-policy allkeys-lfu >/dev/null
    bench $P_E 16 60000 -r 200000 -d 1024 -t set,get
    cli $P_E config set maxmemory-policy volatile-ttl >/dev/null
    bench $P_E 16 30000 -r 200000 setex ev:__rand_int__ 1000 $V
    return 0
}
eviction_part || fail "eviction workload failed"
stop e $P_E || fail "server did not stop"

phase "eviction"
# ------------------------------------------- active defrag
# Fragment the heap by deleting keys at random, then let active defrag compact
# it while commands keep coming. Not available without jemalloc.
defrag_part() {
    start d $P_D || return 1
    cli $P_D info memory | grep -q '^mem_allocator:jemalloc' ||
        { note "not built with jemalloc, active defrag skipped"; return 0; }
    commands $P_D "$CMDS" 30 2
    bench $P_D 16 400000 -r 400000 -d 200 -t set
    bench $P_D 16 200000 -r 400000 del key:__rand_int__
    cli $P_D config set active-defrag-ignore-bytes 1 active-defrag-threshold-lower 1 \
        active-defrag-cycle-min 50 active-defrag-cycle-max 90 >/dev/null
    [ "$(cli $P_D config set activedefrag yes)" = OK ] || return 1
    bench $P_D 16 100000 -r 400000 -d 200 -t set,get
    sleep 1
    wait_for 150 defrag_done $P_D
    return 0
}
defrag_part || fail "active defrag workload failed"
stop d $P_D || fail "server did not stop"

phase "defrag"
# ------------------------------------------------------ AOF
aof_part() {
    start a $P_A --appendonly yes --appendfsync everysec || return 1
    commands $P_A "$CMDS$CMDS_STANDALONE" 50 2 || return 1
    strings $P_A
    dataset $P_A
    cli $P_A bgrewriteaof >/dev/null; sleep 0.2
    wait_for 600 rewrite_done $P_A
    commands $P_A "$CMDS" 20 1
    stop a $P_A || return 1
    start a $P_A --appendonly yes --appendfsync everysec || return 1     # AOF load
    return 0
}
aof_part || fail "AOF workload failed"
stop a $P_A || fail "server did not stop"

phase "aof"
# ---------------------------------------------------- cluster
cluster_part() {
    local C="--cluster-enabled yes --cluster-node-timeout 5000" id
    # Newer versions refuse an unauthenticated cluster bus unless told otherwise.
    start c1 $P_C1 $C --cluster-bus-port-protected-mode no || start c1 $P_C1 $C ||
        { note "cluster: node did not start"; return 1; }
    cli $P_C1 config get cluster-bus-port-protected-mode | grep -qx no && C="$C --cluster-bus-port-protected-mode no"
    cli $P_C1 cluster addslotsrange 0 16383 >/dev/null
    wait_for 300 cluster_ok $P_C1 || { note "cluster: state not ok"; return 1; }
    cli $P_C1 xgroup create bst:1 grp 0 mkstream >/dev/null
    commands $P_C1 "$CMDS" 50 || { note "cluster: command workload failed"; return 1; }
    strings $P_C1
    features $P_C1                  # the multi-key parts are refused (keys in different slots)
    dataset $P_C1
    cli $P_C1 save >/dev/null
    stop c1 $P_C1 || return 1
    start c1 $P_C1 $C || { note "cluster: node did not restart"; return 1; }    # cluster-mode RDB load
    wait_for 300 cluster_ok $P_C1 || return 1

    # Two replicas of the node (disk-backed and diskless load): full sync, a
    # partial resync, the write stream, reads on a replica.
    start c3 $P_C3 $C || { note "cluster: replica did not start"; return 1; }
    start c4 $P_C4 $C --repl-diskless-load flushdb || { note "cluster: replica did not start"; return 1; }
    cli $P_C3 cluster meet 127.0.0.1 $P_C1 >/dev/null
    cli $P_C4 cluster meet 127.0.0.1 $P_C1 >/dev/null
    wait_for 300 cluster_ok $P_C3 || { note "cluster: replica did not join"; return 1; }
    wait_for 300 cluster_ok $P_C4 || { note "cluster: replica did not join"; return 1; }
    sleep 2
    id=$(cli $P_C1 cluster myid)
    cli $P_C3 cluster replicate "$id" >/dev/null
    cli $P_C4 cluster replicate "$id" >/dev/null
    wait_for 1200 link_up $P_C3 || { note "cluster: replica sync failed"; return 1; }
    wait_for 1200 link_up $P_C4 || { note "cluster: replica sync failed"; return 1; }
    phase "cluster: single node"
    commands $P_C1 "$CMDS" 25 2
    cli $P_C3 client kill type master >/dev/null; sleep 0.3
    wait_for 600 link_up $P_C3
    strings $P_C1
    wait_for 600 caught_up $P_C1 $P_C3
    wait_for 600 caught_up $P_C1 $P_C4
    { echo "readonly"
      rep 2000 "get key:000000000042" "get skey:000000000042" "exists key:000000000007" \
               "hget sh:000000000042 f1" "hgetall sh:000000000042" "smembers ss:000000000042" \
               "zrange sz:000000000042 0 -1" "zscore bz:1 member:000000000042" "zrange bz:1 0 9" \
               "lrange bl:1 0 9"; } | script $P_C3
    phase "cluster: replicas"

    # Atomic slot migration of half of the slots to a second master, while the
    # source has replicas. Then commands with half of the keys redirected and
    # a write stream through a cluster aware client.
    start c2 $P_C2 $C || { note "cluster: second node did not start"; return 1; }
    cli $P_C2 cluster meet 127.0.0.1 $P_C1 >/dev/null
    wait_for 300 cluster_ok $P_C2 || { note "cluster: second node did not join"; return 1; }
    sleep 2
    if cli $P_C2 cluster migration import 0 8191 >/dev/null; then
        bench $P_C1 16 20000 set key:__rand_int__ $V          # writes during the migration
        wait_for 1200 asm_done $P_C2
        [ "$(asm_state $P_C2)" = completed ] ||
            { note "cluster: slot migration did not complete ($(asm_state $P_C2))"; return 1; }
    else
        note "cluster: slot migration did not start"; return 1
    fi
    commands $P_C1 "$CMDS" 20 1
    bench $P_C1 16 100000 --cluster -r 200000 -d 64 -t set,get
    bench $P_C1 16 20000 --cluster -r 20000 -t incr,lpush,rpop,sadd,hset,zadd
    # One of the replicas has moved to the new master by now (replica
    # migration), so wait for one replica on each master.
    cli $P_C1 wait 1 5000 >/dev/null
    cli $P_C2 wait 1 5000 >/dev/null
    return 0
}
cluster_part || fail "cluster workload failed"
for n in "c4 $P_C4" "c3 $P_C3" "c2 $P_C2" "c1 $P_C1"; do
    stop $n || fail "server did not stop"
done

phase "cluster"
echo "pgo-train: done"
exit 0
