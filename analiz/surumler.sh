#!/bin/bash
# Adım 15 (Z0) — mimari şemadaki her bileşenin sürümü ve garanti tablosundaki ayarlar, çalışan sistemden okunur
# (elle yazılmaz). kit/ içinde, Git Bash:  bash ../analiz/surumler.sh   → kanit/surumler.txt
set -u
export MSYS_NO_PATHCONV=1
cd "$(dirname "$0")/../kit"
O=../kanit/surumler.txt
X="docker compose exec -T"
{
echo "# surumler.sh çıktısı — $(date -u +%Y-%m-%dT%H:%M:%SZ)"
echo; echo "## İmajlar (docker compose)"
docker compose ps --format "{{.Service}}  {{.Image}}"
echo; echo "## Kafka"
$X kafka /opt/kafka/bin/kafka-topics.sh --version 2>&1 | grep -v JAVA_TOOL
$X kafka /opt/kafka/bin/kafka-configs.sh --bootstrap-server localhost:9092 --entity-type brokers --entity-name 1 --describe --all 2>&1 \
  | grep -E "^ *(default.replication.factor|min.insync.replicas|num.partitions|unclean.leader.election.enable|log.retention.hours|offsets.topic.replication.factor|listener.security.protocol.map|process.roles)=" \
  | sed -E 's/ sensitive=.*//'
$X kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --describe --topic sensorler 2>&1 | grep -v JAVA_TOOL
echo; echo "## SeaweedFS"
$X s3 weed version 2>&1 | head -2
docker compose config 2>/dev/null | grep -A3 "chrislusf" | head -4
docker compose config 2>/dev/null | grep -oE "\-(defaultReplication|master\.defaultReplication|volume\.max|master\.volumeSizeLimitMB)[^ ]*" || true
echo "(defaultReplication bayrağı verilmemişse varsayılan '000' = tek kopya)"
echo; echo "## Spark"
$X spark /opt/spark/bin/spark-submit --version 2>&1 | grep -E "version [0-9]|Scala version|Using Scala"
grep -vE "^\s*(#|$)" spark-defaults.conf
echo; echo "## MongoDB"
$X mongo mongosh --quiet --eval 'print("surum " + db.version()); print("FCV " + JSON.stringify(db.adminCommand({getParameter:1, featureCompatibilityVersion:1}).featureCompatibilityVersion)); try { rs.status() } catch (e) { print("replika: " + e.message) }' 2>&1
echo; echo "## araclar konteyneri (uretici, uyari_tuketici, servis_yukle, pano_topla)"
$X araclar python -c 'import sys, confluent_kafka, pymongo, duckdb, pandas, pyarrow; print("python", sys.version.split()[0]); print("confluent_kafka", confluent_kafka.version()[0], "/ librdkafka", confluent_kafka.libversion()[0]); print("pymongo", pymongo.version); print("duckdb", duckdb.__version__); print("pandas", pandas.__version__); print("pyarrow", pyarrow.__version__)'
echo; echo "## Donanım (Docker'a ayrılan / ana makine)"
docker info --format "docker: {{.ServerVersion}} · {{.NCPU}} çekirdek · {{.MemTotal}} B bellek"
powershell.exe -NoProfile -Command '"ana makine bellek: " + (Get-CimInstance Win32_ComputerSystem).TotalPhysicalMemory + " B"' 2>/dev/null | tr -d '\r'
echo; echo "## Ana makine (pano_ciz, grafikler)"
python -c 'import sys, matplotlib, pandas; print("python", sys.version.split()[0]); print("matplotlib", matplotlib.__version__); print("pandas", pandas.__version__)'
} > $O 2>&1
cat $O
