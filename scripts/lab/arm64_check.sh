#!/bin/sh
# The two arm64 checks of the design (V1, V6) on one lab machine, from the synced source folder:
#
#   python scripts/lab/remote.py sync node1
#   python scripts/lab/remote.py run node1 -- sh scripts/lab/arm64_check.sh [kafka] [build]
#
# kafka: the Kafka image pinned in docker-compose.ha.yml starts, takes a topic, and 1000
#        records are written and read back, each once.
# build: Dockerfile.runtime and Dockerfile.api built natively, without cache, and
#        "import confluent_kafka, pydantic_core" in both; source builds of wheels are listed.
#
# Results are KEY=VALUE lines. Containers and images carry the label patternstudio-lab=1; the
# container is removed at the end, the two images too. Nothing else is touched.
set -u
LABEL=patternstudio-lab=1
NEED_GB=${NEED_GB:-6}
KAFKA_IMAGE=$(sed -n 's/^x-kafka-image: *&kafka-image *\(apache\/kafka:[^ ]*\).*/\1/p' docker-compose.ha.yml | head -1)
BASE_IMAGE=$(sed -n 's/^FROM \(python:[^ ]*\).*/\1/p' Dockerfile.runtime | head -1)
OUT=$(cd .. && pwd)  # beside the source folder, which a sync replaces
what=${*:-kafka build}

now() { date +%s.%N; }
since() { awk -v a="$1" -v b="$(now)" 'BEGIN { printf "%.1f", b - a }'; }

root=$(docker info --format '{{.DockerRootDir}}')
free=$(df -B1G --output=avail "$root" | tail -1 | tr -d ' ')
echo "free_gb_before=$free"
if [ "$free" -lt "$NEED_GB" ]; then
    echo "result=refused: less than $NEED_GB GB free for Docker"
    exit 3
fi

kafka() {
    name=patternstudio-lab-kafka-check
    docker ps -aq --filter "name=^/$name\$" --filter "label=$LABEL" | xargs -r docker rm -f -v >/dev/null
    t0=$(now)
    docker pull -q "$KAFKA_IMAGE" >/dev/null || { echo "kafka=pull failed"; return 1; }
    echo "kafka_pull_s=$(since "$t0")"
    echo "kafka_image_platform=$(docker image inspect --format '{{.Os}}/{{.Architecture}}{{if .Variant}}/{{.Variant}}{{end}}' "$KAFKA_IMAGE")"
    t0=$(now)
    docker run -d --name "$name" --label "$LABEL" "$KAFKA_IMAGE" >/dev/null || { echo "kafka=run failed"; return 1; }
    tools=/opt/kafka/bin
    i=0
    until docker exec "$name" $tools/kafka-topics.sh --bootstrap-server localhost:9092 --list >/dev/null 2>&1; do
        i=$((i + 1))
        if [ $i -ge 90 ] || [ "$(docker inspect -f '{{.State.Running}}' "$name")" != true ]; then
            echo "kafka=not ready"; docker logs --tail 80 "$name" 2>&1; docker rm -f -v "$name" >/dev/null
            return 1
        fi
        sleep 2
    done
    echo "kafka_ready_s=$(since "$t0")"
    echo "kafka_java=$(docker exec "$name" java -version 2>&1 | head -1)"
    docker exec "$name" $tools/kafka-topics.sh --bootstrap-server localhost:9092 --create \
        --topic v1-check --partitions 3 --replication-factor 1 >/dev/null
    t0=$(now)
    seq 1 1000 | docker exec -i "$name" $tools/kafka-console-producer.sh \
        --bootstrap-server localhost:9092 --topic v1-check --producer-property acks=all
    echo "kafka_write_rc=$? kafka_write_s=$(since "$t0")"
    t0=$(now)
    docker exec "$name" $tools/kafka-console-consumer.sh --bootstrap-server localhost:9092 \
        --topic v1-check --from-beginning --max-messages 1000 --timeout-ms 60000 \
        > "$OUT/kafka-read.txt" 2> "$OUT/kafka-read.err"
    echo "kafka_read_rc=$? kafka_read_s=$(since "$t0")"
    echo "kafka_read_records=$(grep -cE '^[0-9]+$' "$OUT/kafka-read.txt")"
    echo "kafka_read_distinct=$(grep -E '^[0-9]+$' "$OUT/kafka-read.txt" | sort -un | wc -l)"
    echo "kafka_read_sum=$(awk '/^[0-9]+$/ { s += $1 } END { print s + 0 }' "$OUT/kafka-read.txt")"  # 500500
    echo "kafka_log_errors=$(docker logs "$name" 2>&1 | grep -ciE ' ERROR |SIGSEGV|SIGBUS|page size|fatal')"
    docker rm -f -v "$name" >/dev/null
}

build() {
    t0=$(now)
    docker pull -q "$BASE_IMAGE" >/dev/null || { echo "base=pull failed"; return 1; }
    echo "base_pull_s=$(since "$t0")"
    echo "base_platform=$(docker image inspect --format '{{.Os}}/{{.Architecture}}{{if .Variant}}/{{.Variant}}{{end}}' "$BASE_IMAGE")"
    for kind in runtime api; do
        image=patternstudio-lab-$kind
        log="$OUT/build-$kind.log"
        t0=$(now)
        docker build --no-cache --progress=plain --label "$LABEL" -t "$image" -f "Dockerfile.$kind" . > "$log" 2>&1
        echo "build_${kind}_rc=$? build_${kind}_s=$(since "$t0")"
        echo "build_${kind}_from_source=$(grep -o 'Building wheel for [A-Za-z0-9_.-]*' "$log" | sort -u | sed 's/Building wheel for //' | tr '\n' ' ')"
        echo "build_${kind}_wheels=$(grep -oE '(confluent_kafka|pydantic_core)-[^ ]*\.whl' "$log" | sort -u | tr '\n' ' ')"
        echo "build_${kind}_size=$(docker image inspect --format '{{.Size}}' "$image" 2>/dev/null)"
        echo "import_$kind=$(docker run --rm --label "$LABEL" --entrypoint python "$image" -c \
            'import platform, confluent_kafka, pydantic_core; print("ok", platform.machine(), "confluent-kafka", confluent_kafka.version()[0], "librdkafka", confluent_kafka.libversion()[0], "pydantic-core", pydantic_core.__version__)' 2>&1 | tail -1)"
        if [ "$(docker image inspect --format '{{index .Config.Labels "patternstudio-lab"}}' "$image" 2>/dev/null)" = 1 ]; then
            docker image rm "$image" >/dev/null 2>&1
        fi
    done
}

status=0
for step in $what; do
    case $step in
        kafka) kafka || status=1 ;;
        build) build || status=1 ;;
        *) echo "unknown step: $step"; status=2 ;;
    esac
done
echo "free_gb_after=$(df -B1G --output=avail "$root" | tail -1 | tr -d ' ')"
exit $status
