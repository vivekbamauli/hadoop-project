#!/usr/bin/env bash
set -euo pipefail

PROJECT_DIR="$HOME/hadoop/medallion_pipeline"
DOCKER_DIR="$PROJECT_DIR/docker"
DATE=$(date +%Y-%m-%d)
RUN_ID="run_$(date +%Y%m%d_%H%M%S)"
MODE="${1:---full}"

GREEN='\033[0;32m'; BLUE='\033[0;34m'; RED='\033[0;31m'
YELLOW='\033[1;33m'; CYAN='\033[0;36m'; BOLD='\033[1m'; NC='\033[0m'

log()     { echo -e "${GREEN}[$(date +%H:%M:%S)] OK  $1${NC}"; }
info()    { echo -e "${BLUE}[$(date +%H:%M:%S)] ... $1${NC}"; }
error()   { echo -e "${RED}[$(date +%H:%M:%S)] ERR $1${NC}"; }
section() { echo -e "\n${BOLD}${CYAN}==== $1 ====${NC}\n"; }

SPARK_SUBMIT="/home/airflow/.local/lib/python3.12/site-packages/pyspark/bin/spark-submit"
SPARK_ARGS="--master local[2] --driver-memory 512m --packages org.mongodb.spark:mongo-spark-connector_2.12:10.3.0 --py-files /opt/medallion_pipeline/spark/utils.zip"

print_banner() {
    echo -e "\n${BOLD}${CYAN}  MEDALLION DATA PIPELINE${NC}"
    echo -e "${BOLD}  MongoDB -> Bronze -> Silver -> Gold${NC}"
    echo -e "${BOLD}  Mode: ${YELLOW}${MODE}${NC} | Date: ${YELLOW}${DATE}${NC} | Run: ${YELLOW}${RUN_ID}${NC}\n"
}

start_containers() {
    section "STEP 1 - Starting Docker Containers"
    cd "$DOCKER_DIR"
    RUNNING=$(docker ps --format '{{.Names}}' | grep -c "medallion" || true)
    if [ "$RUNNING" -ge 8 ]; then
        log "All containers already running ($RUNNING containers)"
    else
        info "Starting containers..."
        docker compose up -d
        info "Waiting 30s..."
        sleep 30
    fi
    for c in medallion-namenode medallion-spark-master medallion-spark-worker \
              medallion-airflow-scheduler medallion-airflow-web \
              medallion-postgres medallion-mongodb; do
        S=$(docker inspect --format='{{.State.Status}}' "$c" 2>/dev/null || echo "missing")
        if [ "$S" = "running" ]; then log "$c running"
        else error "$c is $S"; fi
    done
}

setup_hdfs() {
    section "STEP 2 - HDFS Folder Structure"
    for layer in bronze silver; do
        for col in posts companies grades routes inspections trips zips; do
            docker exec medallion-namenode \
                hdfs dfs -mkdir -p "/data-lake/${layer}/${col}" 2>/dev/null || true
        done
    done
    for t in customer_sales_summary top_products order_analytics; do
        docker exec medallion-namenode \
            hdfs dfs -mkdir -p "/data-lake/gold/${t}" 2>/dev/null || true
    done
    docker exec medallion-namenode hdfs dfs -chmod -R 777 /data-lake 2>/dev/null || true
    log "HDFS structure ready"
    docker exec medallion-namenode hdfs dfs -ls /data-lake/
}

setup_postgres() {
    section "STEP 3 - PostgreSQL Metadata"
    TC=$(docker exec medallion-postgres \
        psql -U pipeline_user -d pipeline_metadata -tAc \
        "SELECT COUNT(*) FROM information_schema.tables
         WHERE table_schema='public'
         AND table_name IN ('collections_metadata','pipeline_audit');" \
        2>/dev/null | tr -d '[:space:]' || echo "0")
    if [ "$TC" = "2" ]; then
        log "Metadata tables exist"
    else
        docker cp "$PROJECT_DIR/sql/metadata/01_create_metadata_tables.sql" \
            medallion-postgres:/tmp/01_metadata.sql
        docker exec medallion-postgres \
            psql -U pipeline_user -d pipeline_metadata \
            -f /tmp/01_metadata.sql > /dev/null
        log "Metadata tables created"
    fi
    docker exec medallion-postgres \
        psql -U pipeline_user -d pipeline_metadata -c \
        "SELECT collection_name, scd_type,
                TO_CHAR(last_loaded_timestamp,'YYYY-MM-DD HH24:MI') AS last_loaded
         FROM collections_metadata ORDER BY collection_name;" 2>/dev/null || true
}

setup_mongodb() {
    section "STEP 4 - MongoDB Data"
    MONGO_IP=$(docker inspect medallion-mongodb \
        --format '{{range .NetworkSettings.Networks}}{{.IPAddress}}{{end}}' 2>/dev/null)
    CC=$(docker exec medallion-mongodb mongosh \
        -u admin -p admin123 --authenticationDatabase admin --quiet \
        --eval "db.getSiblingDB('enterprise_db').customers.countDocuments()" \
        2>/dev/null | tail -1 | tr -d '[:space:]' || echo "0")
    if [ "${CC:-0}" -gt 0 ] 2>/dev/null; then
        log "MongoDB has data - customers: $CC"
    else
        info "Generating sample data..."
        docker cp "$PROJECT_DIR/data/generate_sample_data.py" \
            medallion-airflow-scheduler:/tmp/generate_sample_data.py 2>/dev/null || true
        docker exec --user airflow medallion-airflow-scheduler \
            python3 /tmp/generate_sample_data.py \
            --uri "mongodb://admin:admin123@medallion-mongodb:27017/?authSource=admin" \
            --records 300
        log "Sample data generated"
    fi
}

sync_code() {
    section "STEP 5 - Syncing Code"
    cd "$PROJECT_DIR/spark"
    zip -r utils.zip utils/ jobs/ -q
    log "utils.zip rebuilt"
    for c in medallion-airflow-scheduler medallion-airflow-web; do
        for f in             "$PROJECT_DIR/spark/jobs/bronze_ingestion.py:/opt/medallion_pipeline/spark/jobs/bronze_ingestion.py"             "$PROJECT_DIR/spark/jobs/silver_processing.py:/opt/medallion_pipeline/spark/jobs/silver_processing.py"             "$PROJECT_DIR/spark/jobs/gold_aggregations.py:/opt/medallion_pipeline/spark/jobs/gold_aggregations.py"             "$PROJECT_DIR/spark/utils.zip:/opt/medallion_pipeline/spark/utils.zip"             "$PROJECT_DIR/config/pipeline_config.yaml:/opt/medallion_pipeline/config/pipeline_config.yaml"; do
            SRC="${f%%:*}"
            DST="${f##*:}"
            dd if="$SRC" 2>/dev/null | docker exec -i "$c" dd of="$DST" 2>/dev/null
        done
        log "Synced to $c"
    done
    log "All code synced"
}

run_spark() {
    local SCRIPT="$1"
    local ARGS="$2"
    docker exec medallion-airflow-scheduler bash -c \
        "$SPARK_SUBMIT $SPARK_ARGS /opt/medallion_pipeline/spark/jobs/$SCRIPT $ARGS \
         2>&1 | grep 'Result:' | tail -1"
}

run_bronze() {
    section "STEP 6 - Bronze Layer"
    local SUCCESS=0 FAILED=0
    for col in posts companies grades routes inspections trips zips; do
        info "Bronze: $col ..."
        RUN_UUID=$(python3 -c 'import uuid; print(uuid.uuid4())')
        R=$(docker exec medallion-airflow-scheduler bash -c "
            $SPARK_SUBMIT $SPARK_ARGS \
            /opt/medallion_pipeline/spark/jobs/bronze_ingestion.py \
            --collection $col \
            --run-id $RUN_UUID \
            --dag-id run_pipeline --task-id bronze_$col \
            2>&1 | grep 'Result:' | tail -1" 2>/dev/null || echo "")
        if echo "$R" | grep -q "'status': 'SUCCESS'"; then
            LOADED=$(echo "$R" | grep -o "'records_loaded': [0-9]*" | grep -o '[0-9]*')
            log "Bronze $col SUCCESS ($LOADED records)"
            SUCCESS=$((SUCCESS+1))
        else
            error "Bronze $col FAILED"
            FAILED=$((FAILED+1))
        fi
    done
    log "Bronze: $SUCCESS SUCCESS | $FAILED FAILED"
}

run_silver() {
    section "STEP 7 - Silver Layer"
    local SUCCESS=0 FAILED=0
    for col in posts companies grades routes inspections trips zips; do
        info "Silver: $col ..."
        RUN_UUID=$(python3 -c 'import uuid; print(uuid.uuid4())')
        R=$(docker exec medallion-airflow-scheduler bash -c "
            $SPARK_SUBMIT $SPARK_ARGS \
            /opt/medallion_pipeline/spark/jobs/silver_processing.py \
            --collection $col \
            --run-id $RUN_UUID \
            --dag-id run_pipeline --task-id silver_$col \
            --load-date $DATE \
            2>&1 | grep 'Result:' | tail -1" 2>/dev/null || echo "")
        if echo "$R" | grep -q "'status': 'SUCCESS'"; then
            LOADED=$(echo "$R" | grep -o "'records_loaded': [0-9]*" | grep -o '[0-9]*')
            log "Silver $col SUCCESS ($LOADED records)"
            SUCCESS=$((SUCCESS+1))
        else
            error "Silver $col FAILED"
            FAILED=$((FAILED+1))
        fi
    done
    log "Silver: $SUCCESS SUCCESS | $FAILED FAILED"
}

run_gold() {
    section "STEP 8 - Gold Layer"
    info "Building gold tables..."
    RUN_UUID=$(python3 -c 'import uuid; print(uuid.uuid4())')
    R=$(docker exec medallion-airflow-scheduler bash -c "
        $SPARK_SUBMIT $SPARK_ARGS \
        /opt/medallion_pipeline/spark/jobs/gold_aggregations.py \
        --run-id $RUN_UUID \
        --dag-id run_pipeline --task-id gold \
        --report-date $DATE \
        2>&1 | grep -E 'Written gold|FAILED|ERROR'" 2>/dev/null || echo "")
    if echo "$R" | grep -q "Written gold"; then
        log "Gold SUCCESS"
        echo "$R" | grep "Written gold" | while read line; do
            echo "  $line"
        done
    else
        error "Gold FAILED: $R"
    fi
}

print_summary() {
    section "PIPELINE COMPLETE"
    echo -e "${BOLD}HDFS Parquet counts:${NC}"
    for layer in bronze silver gold; do
        COUNT=$(docker exec medallion-namenode \
            hdfs dfs -ls -R "/data-lake/${layer}/" 2>/dev/null | \
            grep -c parquet || echo 0)
        printf "  %-8s %s files\n" "$layer:" "$COUNT"
    done
    echo ""
    echo -e "${BOLD}Audit Log (last 15):${NC}"
    docker exec medallion-postgres \
        psql -U pipeline_user -d pipeline_metadata -c \
        "SELECT collection_name, layer, status, records_loaded,
                ROUND(duration_seconds::numeric,1) AS secs,
                TO_CHAR(pipeline_start_time,'MM-DD HH24:MI') AS started
         FROM pipeline_audit
         ORDER BY pipeline_start_time DESC LIMIT 15;" 2>/dev/null || true
    echo ""
    echo -e "${BOLD}Watermarks:${NC}"
    docker exec medallion-postgres \
        psql -U pipeline_user -d pipeline_metadata -c \
        "SELECT collection_name,
                TO_CHAR(last_loaded_timestamp,'YYYY-MM-DD HH24:MI:SS') AS last_loaded
         FROM collections_metadata ORDER BY collection_name;" 2>/dev/null || true
    echo ""
    IP=$(curl -s http://169.254.169.254/latest/meta-data/public-ipv4 2>/dev/null || echo "localhost")
    echo -e "${BOLD}UIs:${NC}"
    echo -e "  Airflow -> ${CYAN}http://${IP}:8080${NC}  (admin/admin123)"
    echo -e "  Spark   -> ${CYAN}http://${IP}:8090${NC}"
    echo -e "  HDFS    -> ${CYAN}http://${IP}:9870${NC}"
    echo -e "\n${GREEN}${BOLD}Done! Run ID: ${RUN_ID}${NC}\n"
}

check_status() {
    section "Status Check"
    docker ps --format 'table {{.Names}}\t{{.Status}}' | grep medallion || true
    echo ""
    for layer in bronze silver gold; do
        echo -n "  $layer: "
        docker exec medallion-namenode \
            hdfs dfs -ls "/data-lake/${layer}/" 2>/dev/null | grep -c "^d" || echo 0
    done
    echo ""
    docker exec medallion-postgres \
        psql -U pipeline_user -d pipeline_metadata -c \
        "SELECT collection_name, layer, status, records_loaded,
                TO_CHAR(pipeline_start_time,'MM-DD HH24:MI') AS started
         FROM pipeline_audit ORDER BY pipeline_start_time DESC LIMIT 10;" 2>/dev/null || true
}

stop_all() {
    section "Stopping Containers"
    cd "$DOCKER_DIR" && docker compose down
    log "All containers stopped"
}

reset_all() {
    section "RESET"
    echo -e "${YELLOW}This will DELETE all HDFS data and reset watermarks!${NC}"
    read -p "Are you sure? (yes/no): " CONFIRM
    if [ "$CONFIRM" != "yes" ]; then echo "Cancelled"; exit 0; fi
    cd "$DOCKER_DIR"
    docker compose down -v
    docker compose up -d
    sleep 30
    setup_hdfs
    docker exec medallion-postgres \
        psql -U pipeline_user -d pipeline_metadata -c \
        "UPDATE collections_metadata SET last_loaded_timestamp='1970-01-01 00:00:00';" 2>/dev/null || true
    log "Reset complete"
}

main() {
    print_banner
    case "$MODE" in
        --status) check_status ;;
        --stop)   stop_all ;;
        --reset)  reset_all ;;
        --bronze) start_containers; sync_code; run_bronze; print_summary ;;
        --silver) start_containers; sync_code; run_silver; print_summary ;;
        --gold)   start_containers; sync_code; run_gold;   print_summary ;;
        --setup|--full|*)
            start_containers
            setup_hdfs
            setup_postgres
            setup_mongodb
            sync_code
            run_bronze
            run_silver
            run_gold
            print_summary
            ;;
    esac
}

main
