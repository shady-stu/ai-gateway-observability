docker inspect --format '{{json .State}}' spark-worker
echo ---
docker inspect --format '{{json .State}}' gateway-producer
echo ---
docker logs --tail 8 spark-worker
